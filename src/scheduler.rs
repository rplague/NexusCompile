//! Shared FIFO task queue and the scheduler that assigns local or remote work.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::sleep;

use crate::compile::plan::UnitJob;
use crate::compile::{JobError, JobResult};
use crate::compile_protocol::{ErrorCode, LeaseId, UnitHash};
use crate::remote::{Coordinator, LocalAdmission};

/// Where a queued task came from.
pub enum JobOrigin {
    Local,
    Remote { unit: UnitHash, lease_id: LeaseId },
}

/// How the scheduler returns a result.
pub enum JobReply {
    Local(oneshot::Sender<Result<JobResult, JobError>>),
    Remote,
}

/// One task waiting in the shared FIFO queue.
pub struct QueuedJob {
    pub job: UnitJob,
    pub origin: JobOrigin,
    pub reply: JobReply,
    pub rustc: Option<String>,
}

/// One ordered queue shared by local and remote task ingress.
pub struct JobQueue {
    jobs: Mutex<VecDeque<QueuedJob>>,
    notify: Notify,
}

impl Default for JobQueue {
    fn default() -> Self {
        Self {
            jobs: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
        }
    }
}

impl JobQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_back(&self, task: QueuedJob) {
        self.lock().push_back(task);
        self.notify.notify_one();
    }

    pub fn pop_front(&self) -> Option<QueuedJob> {
        self.lock().pop_front()
    }

    pub fn notify_one(&self) {
        self.notify.notify_one();
    }

    pub async fn notified(&self) {
        self.notify.notified().await;
    }

    pub fn contains(&self, unit: UnitHash, lease_id: LeaseId) -> bool {
        self.lock().iter().any(|task| {
            matches!(
                &task.origin,
                JobOrigin::Remote {
                    unit: queued_task,
                    lease_id: queued_lease,
                } if *queued_task == unit && *queued_lease == lease_id
            )
        })
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, VecDeque<QueuedJob>> {
        self.jobs.lock().unwrap_or_else(|error| error.into_inner())
    }
}

/// Single scheduler loop for the shared task queue.
pub struct JobScheduler {
    queue: Arc<JobQueue>,
    coordinator: Arc<Coordinator>,
}

impl JobScheduler {
    pub fn new(queue: Arc<JobQueue>, coordinator: Arc<Coordinator>) -> Self {
        Self { queue, coordinator }
    }

    pub async fn run(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let mut jobs = JoinSet::new();

        loop {
            if let Some(task) = self.queue.pop_front() {
                if !self.clone().dispatch(task, &mut jobs) {
                    // 本地和远端都没有空闲：任务已放回队尾，等 100ms 再进循环。
                    sleep(Duration::from_millis(100)).await;
                }
                continue;
            }

            tokio::select! {
                _ = self.queue.notified() => {}
                Some(_) = jobs.join_next(), if !jobs.is_empty() => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
            }
        }

        while let Some(task) = self.queue.pop_front() {
            self.fail_queued_on_shutdown(task);
        }
        jobs.shutdown().await;
    }

    /// 返回 `true` 表示已派出或已给出最终答复；`false` 表示已放回队列。
    fn dispatch(self: Arc<Self>, task: QueuedJob, jobs: &mut JoinSet<()>) -> bool {
        if matches!(&task.origin, JobOrigin::Local) {
            self.dispatch_local(task, jobs)
        } else {
            self.dispatch_remote(task, jobs);
            true
        }
    }

    fn dispatch_local(self: Arc<Self>, task: QueuedJob, jobs: &mut JoinSet<()>) -> bool {
        let QueuedJob { job, reply, .. } = task;
        let JobReply::Local(reply) = reply else {
            return true;
        };

        let Some(rustc) = self.coordinator.local_rustc(&job) else {
            // 本机没有这个工具链：直接交给 wrapper 走真 rustc。
            let _ = reply.send(Err(JobError::new(
                "toolchain_missing",
                "requested toolchain is not available locally",
            )));
            return true;
        };

        if let LocalAdmission::Reserved(lease) = self.coordinator.admit_local(&job) {
            let coordinator = self.coordinator.clone();
            jobs.spawn(async move {
                let result = coordinator.run_local_with_lease(job, rustc, lease).await;
                let _ = reply.send(result);
            });
            return true;
        }

        let providers = self.coordinator.remote_candidates(&job);
        if providers.is_empty() {
            // 本地池满、远端也没有：放回队尾，等 100ms。
            self.queue.push_back(QueuedJob {
                job,
                origin: JobOrigin::Local,
                reply: JobReply::Local(reply),
                rustc: None,
            });
            return false;
        }

        let coordinator = self.coordinator.clone();
        let queue = self.queue.clone();
        jobs.spawn(async move {
            match coordinator.try_remote(&job, providers).await {
                Some(Ok(result)) => {
                    let _ = reply.send(Ok(result));
                }
                Some(Err(_)) | None => {
                    // 发送后被拒：放回队尾并等待。
                    sleep(Duration::from_millis(100)).await;
                    queue.push_back(QueuedJob {
                        job,
                        origin: JobOrigin::Local,
                        reply: JobReply::Local(reply),
                        rustc: None,
                    });
                }
            }
        });
        true
    }

    fn dispatch_remote(self: Arc<Self>, task: QueuedJob, jobs: &mut JoinSet<()>) {
        let QueuedJob {
            job,
            origin: JobOrigin::Remote { unit, lease_id },
            rustc,
            ..
        } = task
        else {
            return;
        };

        if !self.coordinator.unit_is_queued(unit, lease_id) {
            self.coordinator.fail_queued_unit(
                unit,
                ErrorCode::InvalidState,
                "remote task is not queued",
            );
            return;
        }

        let Some(rustc) = rustc.or_else(|| self.coordinator.local_rustc(&job)) else {
            self.coordinator.fail_queued_unit(
                unit,
                ErrorCode::Rejected,
                "toolchain unavailable",
            );
            return;
        };

        let coordinator = self.coordinator.clone();
        jobs.spawn(async move {
            match coordinator
                .start_remote_local(job, unit, lease_id, rustc)
                .await
            {
                Ok(handle) => {
                    let _ = handle.await;
                }
                Err(_) => {
                    coordinator.fail_queued_unit(
                        unit,
                        ErrorCode::Busy,
                        "local capacity unavailable",
                    );
                }
            }
        });
    }

    fn fail_queued_on_shutdown(&self, task: QueuedJob) {
        match task.origin {
            JobOrigin::Local => {
                if let JobReply::Local(reply) = task.reply {
                    let _ = reply.send(Err(JobError::new("shutdown", "task scheduler stopped")));
                }
            }
            JobOrigin::Remote { unit, .. } => {
                self.coordinator.fail_queued_unit(
                    unit,
                    ErrorCode::Internal,
                    "scheduler shutdown",
                );
            }
        }
    }
}
