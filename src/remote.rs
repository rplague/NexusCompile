//! Consumer-side remote unit coordinator.

use crate::compile::plan::{Plan, Source, UnitJob, decode_plan};
use crate::compile::unit_cache::UnitCache;
use crate::compile::executor;
use crate::compile::hash::hex_hash;
use crate::compile::{JobError, JobResult, JobSource};
use crate::compile_protocol::{
    AppRequest, AppResponse, ArtifactRef, ErrorCode, Hash32, LeaseId, PeerId, UnitState, UnitHash,
};
use crate::config::ServiceConfig;
use crate::control::{self, ControlHandle};
use crate::log::{LogLevel, LogStruct};
use crate::pool::{Consumer, Provider};
use crate::toolchain::resolve_toolchain;
use crate::workspace::Workspace;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::time::{sleep, timeout};

const CACHE_FETCH_TIMEOUT: Duration = Duration::from_secs(2);

/// Bytes requested per `ArtifactFetch`.
const ARTIFACT_CHUNK: u64 = 4 * 1024 * 1024;
/// Deadline for a single `ArtifactFetch`.
const ARTIFACT_TIMEOUT: Duration = Duration::from_secs(60);
/// Deadline for fetching all missing dependency units of one job.
const IMPORT_TOTAL: Duration = Duration::from_secs(300);

/// 本地容量准入的结果。`Busy` 表示「现在没有 slot」，调用方应回队等待而不是失败。
pub(crate) enum LocalAdmission {
    Reserved(LeaseId),
    Busy,
}

pub struct Coordinator {
    provider: Arc<Provider>,
    consumer: Arc<Consumer>,
    cache: Arc<UnitCache>,
    workspace: Arc<Workspace>,
    control: ControlHandle,
    config: ServiceConfig,
}

impl Coordinator {
    pub fn new(
        provider: Arc<Provider>,
        consumer: Arc<Consumer>,
        cache: Arc<UnitCache>,
        workspace: Arc<Workspace>,
        control: ControlHandle,
        config: ServiceConfig,
    ) -> Self {
        Self {
            provider,
            consumer,
            cache,
            workspace,
            control,
            config,
        }
    }

    /// Fetch one unit from a peer that has it recorded as a source.
    pub(crate) async fn fetch_unit(&self, unit: UnitHash) -> Option<Vec<ArtifactRef>> {
        let providers = self.consumer.unit_sources_of(&unit);
        if providers.is_empty() {
            return None;
        }

        let transfer = RemoteTransfer::new(
            self.control.clone(),
            self.cache.clone(),
            self.config.service_name.clone(),
        );

        for provider in providers {
            match transfer.fetch_unit(&provider, unit).await {
                Ok(artifacts) => return Some(artifacts),
                Err(error) => {
                    self.consumer.forget_unit_source(&unit, &provider);
                    LogStruct::new(
                        LogLevel::Debug,
                        "缓存",
                        format!("unit import miss provider={provider}: {error}"),
                    )
                    .emit();
                }
            }
        }

        None
    }

    /// 订阅视图里当前可用的远端 provider。
    pub(crate) fn remote_candidates(&self, job: &UnitJob) -> Vec<PeerId> {
        let views = self.consumer.providers();
        let providers: Vec<PeerId> = views
            .iter()
            .filter(|view| {
                view.accepting
                    && view.free_slots > 0
                    && (view.capabilities.is_empty()
                        || view.capabilities.iter().any(|capability| {
                            capability.id == job.requirements.toolchain.id
                                && capability.target == job.requirements.toolchain.target
                        }))
            })
            .map(|view| view.provider.clone())
            .collect();

        if providers.is_empty() && !views.is_empty() {
            let detail: Vec<String> = views
                .iter()
                .map(|view| {
                    let caps: Vec<String> = view
                        .capabilities
                        .iter()
                        .map(|capability| format!("{}@{}", capability.id, capability.target))
                        .collect();
                    format!(
                        "{} accepting={} free={} queue={} caps={:?}",
                        view.provider, view.accepting, view.free_slots, view.queue_len, caps
                    )
                })
                .collect();
            LogStruct::new(
                LogLevel::Debug,
                "远端候选",
                format!(
                    "required={}@{} views=[{}]",
                    job.requirements.toolchain.id,
                    job.requirements.toolchain.target,
                    detail.join("; ")
                ),
            )
            .emit();
        }

        providers
    }

    /// 在调度线程内同步完成「判断 + 扣减」。
    pub(crate) fn admit_local(&self, job: &UnitJob) -> LocalAdmission {
        let unit = job.unit;
        let consumer = self.provider.provider_id();
        match self.provider.reserve(
            consumer,
            unit,
            job.requirements.slots,
            job.plan_hash,
            job.requirements.toolchain.id.clone(),
            job.requirements.toolchain.target.clone(),
        ) {
            AppResponse::Granted { lease_id, .. } => LocalAdmission::Reserved(lease_id),
            AppResponse::Hit { .. } => {
                // 本地缓存已在 process_task 查过且未命中，这个 Done 条目不可用；
                // 丢掉它，下一轮重新编译，避免一直拿到同一个缓存答复。
                self.provider.discard_unit(unit);
                LocalAdmission::Busy
            }
            _ => LocalAdmission::Busy,
        }
    }

    pub(crate) async fn run_local_with_lease(
        &self,
        job: UnitJob,
        rustc: String,
        lease: LeaseId,
    ) -> Result<JobResult, JobError> {
        let unit = job.unit;
        if !matches!(
            self.provider.unit_ready(unit, lease),
            crate::compile_protocol::AppResponse::Ack
        ) {
            let _ = self.provider.fail_unit(
                unit,
                crate::compile_protocol::ErrorCode::Internal,
                "local unit was not ready",
            );
            self.provider.discard_unit(unit);
            return Err(JobError::new("reserve_error", "local unit was not ready"));
        }

        if let Err(error) = self.fetch_missing_deps(&job).await {
            self.provider.fail_unit(
                unit,
                crate::compile_protocol::ErrorCode::Internal,
                error.message.clone(),
            );
            self.provider.discard_unit(unit);
            return Err(error);
        }

        let cache = self.cache.clone();
        let workspace = self.workspace.clone();
        let result = tokio::task::spawn_blocking(move || {
            executor::execute_job(&job, &rustc, &cache, &workspace, JobSource::Local)
        })
        .await
        .map_err(|error| JobError::new("join_error", error.to_string()))?;

        match &result {
            Ok(job_result) if job_result.exit_code == 0 => {
                self.provider
                    .complete_unit(unit, job_result.artifacts.clone());
                self.provider.result_ack(lease);
            }
            Ok(job_result) => {
                self.provider.fail_unit(
                    unit,
                    crate::compile_protocol::ErrorCode::Compile,
                    format!("rustc exited with {}", job_result.exit_code),
                );
                self.provider.discard_unit(unit);
            }
            Err(error) => {
                self.provider.fail_unit(
                    unit,
                    crate::compile_protocol::ErrorCode::Internal,
                    error.message.clone(),
                );
                self.provider.discard_unit(unit);
            }
        }

        result
    }

    pub(crate) fn local_rustc(&self, job: &UnitJob) -> Option<String> {
        resolve_toolchain(&self.config, &job.requirements.toolchain)
            .ok()
            .map(|resolved| resolved.rustc)
    }

    pub(crate) fn unit_is_queued(&self, unit: UnitHash, lease_id: LeaseId) -> bool {
        self.provider.unit_entry(&unit).is_some_and(|entry| {
            entry.lease_id == lease_id && matches!(entry.state, UnitState::Queued)
        })
    }

    pub(crate) async fn start_remote_local(
        &self,
        job: UnitJob,
        unit: UnitHash,
        lease_id: LeaseId,
        rustc: String,
    ) -> Result<tokio::task::JoinHandle<()>, JobError> {
        if !matches!(
            self.provider.unit_ready(unit, lease_id),
            crate::compile_protocol::AppResponse::Ack
        ) {
            return Err(JobError::new("reserve_error", "remote unit was not ready"));
        }
        let plan = decode_plan(&job.plan_bytes)
            .map_err(|error| JobError::new("plan_error", error))?;
        let requester = self
            .provider
            .unit_entry(&unit)
            .map(|entry| entry.consumer)
            .ok_or_else(|| JobError::new("unit_missing", "unit entry vanished"))?;
        if let Err(error) = self.fetch_missing_units(&plan, &requester).await {
            self.provider
                .fail_unit(unit, ErrorCode::Internal, error.message.clone());
            self.workspace.remove_work_dir(&unit);
            return Err(error);
        }
        Ok(crate::pool::spawn_unit_job(
            self.provider.clone(),
            self.cache.clone(),
            self.workspace.clone(),
            job,
            rustc,
        ))
    }

    /// Fetch one unit from the recorded sources, then from the requester.
    async fn fetch_unit_from(&self, unit: UnitHash, requester: &PeerId) -> bool {
        let mut candidates: Vec<PeerId> = self
            .consumer
            .unit_sources_of(&unit)
            .into_iter()
            .filter(|peer| peer != requester)
            .collect();
        candidates.push(requester.clone());

        let transfer = RemoteTransfer::new(
            self.control.clone(),
            self.cache.clone(),
            self.config.service_name.clone(),
        );

        for provider in candidates {
            match transfer.fetch_unit(&provider, unit).await {
                Ok(_) => {
                    self.consumer.record_unit_source(unit, &provider);
                    return true;
                }
                Err(error) => {
                    if provider != *requester {
                        self.consumer.forget_unit_source(&unit, &provider);
                    }
                    LogStruct::new(
                        LogLevel::Debug,
                        "unit import",
                        format!(
                            "hash={} provider={provider} result=miss {error}",
                            &hex_hash(&unit.0)[..8]
                        ),
                    )
                    .emit();
                }
            }
        }
        false
    }

    /// Fetch dependency units a locally executed job is missing.
    ///
    /// The local path uses the same rule as the provider path: look in the local
    /// store, then in the recorded sources, then fail with `unit_missing`.
    async fn fetch_missing_deps(&self, job: &UnitJob) -> Result<(), JobError> {
        let plan =
            decode_plan(&job.plan_bytes).map_err(|error| JobError::new("plan_error", error))?;
        let mut seen = std::collections::HashSet::new();
        for (input, source) in plan.unit.inputs.iter().zip(&plan.sources) {
            let Source::Artifact { unit } = source else {
                continue;
            };
            if self.cache.has_unit(unit) || !seen.insert(*unit) {
                continue;
            }
            if self.fetch_unit(*unit).await.is_some() {
                continue;
            }
            return Err(JobError::new(
                "unit_missing",
                format!("unit {} for {}", hex_hash(&unit.0), input.path),
            ));
        }
        Ok(())
    }

    /// Fetch every dependency unit this node does not hold yet.
    ///
    /// Dependencies are addressed by producing unit, so one import brings all
    /// artifacts of that unit along with it.
    async fn fetch_missing_units(
        &self,
        plan: &Plan,
        requester: &PeerId,
    ) -> Result<(), JobError> {
        let mut seen = std::collections::HashSet::new();
        let mut missing = Vec::new();
        for source in &plan.sources {
            if let Source::Artifact { unit } = source
                && !self.cache.has_unit(unit)
                && seen.insert(*unit)
            {
                missing.push(*unit);
            }
        }
        if missing.is_empty() {
            LogStruct::new(
                LogLevel::Debug,
                "unit import",
                format!("units={} imported=0", plan.sources.len()),
            )
            .emit();
            return Ok(());
        }

        let deadline = Instant::now() + IMPORT_TOTAL;
        let mut imported = 0usize;
        for unit in &missing {
            if Instant::now() >= deadline {
                return Err(JobError::new(
                    "unit_missing",
                    format!("import deadline reached for {}", hex_hash(&unit.0)),
                ));
            }
            if self.fetch_unit_from(*unit, requester).await {
                imported += 1;
                continue;
            }
            return Err(JobError::new(
                "unit_missing",
                format!("unit {} could not be fetched", hex_hash(&unit.0)),
            ));
        }

        LogStruct::new(
            LogLevel::Debug,
            "unit import",
            format!("units={} imported={imported}", plan.sources.len()),
        )
        .emit();
        Ok(())
    }

    pub(crate) fn fail_queued_unit(
        &self,
        unit: UnitHash,
        code: crate::compile_protocol::ErrorCode,
        message: impl Into<String>,
    ) {
        let message = message.into();
        self.provider.fail_unit(unit, code, message);
        self.workspace.remove_work_dir(&unit);
    }

    fn retry_provider(
        &self,
        provider: &crate::compile_protocol::PeerId,
        unit_text: &str,
        reason: &str,
    ) {
        LogStruct::new(
            LogLevel::Debug,
            "远端重试",
            format!("provider={provider} unit={unit_text} reason={reason}"),
        )
        .emit();
    }

    pub(crate) async fn try_remote(
        &self,
        job: &UnitJob,
        providers: Vec<PeerId>,
    ) -> Option<Result<JobResult, JobError>> {
        let unit_text = hex_hash(&job.unit.0);
        let transfer = RemoteTransfer::new(
            self.control.clone(),
            self.cache.clone(),
            self.config.service_name.clone(),
        );
        let consumer = self.provider.provider_id();

        for provider in providers {
            LogStruct::new(
                LogLevel::Debug,
                "远端编译",
                format!(
                    "尝试 provider={provider}, unit={}",
                    &hex_hash(&job.unit.0)[..8]
                ),
            )
            .emit();
            let unit = job.unit;
            let lease = match control::send(
                &self.control,
                &self.config.service_name,
                &provider,
                AppRequest::Reserve {
                    consumer: consumer.clone(),
                    unit,
                    slots: 1,
                    plan_hash: job.plan_hash,
                    toolchain_id: job.requirements.toolchain.id.clone(),
                    target: job.requirements.toolchain.target.clone(),
                },
            )
            .await
            {
                Ok(AppResponse::Granted { lease_id, .. }) => {
                    lease_id
                }
                Ok(AppResponse::Busy { .. }) => {
                    self.retry_provider(&provider, &unit_text, "reserve_busy");
                    continue;
                }
                Ok(AppResponse::Rejected { code, message }) => {
                    self.retry_provider(
                        &provider,
                        &unit_text,
                        &format!("reserve_rejected code={code:?} message={message}"),
                    );
                    continue;
                }
                Ok(other) => {
                    self.retry_provider(
                        &provider,
                        &unit_text,
                        &format!("reserve_unexpected response={other:?}"),
                    );
                    continue;
                }
                Err(error) => {
                    self.retry_provider(
                        &provider,
                        &unit_text,
                        &format!("reserve_error message={error}"),
                    );
                    continue;
                }
            };

            if let Err(error) = transfer
                .put_plan(&provider, unit, job.plan_hash, &job.plan_bytes)
                .await
            {
                let _ = control::send(
                    &self.control,
                    &self.config.service_name,
                    &provider,
                    AppRequest::Cancel { unit },
                )
                .await;
                self.retry_provider(&provider, &unit_text, &format!("put_error message={error}"));
                return Some(Err(JobError::new("put_error", error)));
            }
            match control::send(
                &self.control,
                &self.config.service_name,
                &provider,
                AppRequest::UnitReady {
                    unit,
                    lease_id: lease,
                },
            )
            .await
            {
                Ok(AppResponse::Ack) => {}
                Ok(other) => {
                    self.retry_provider(
                        &provider,
                        &unit_text,
                        &format!("unit_ready_rejected response={other:?}"),
                    );
                    continue;
                }
                Err(error) => {
                    self.retry_provider(
                        &provider,
                        &unit_text,
                        &format!("unit_ready_error message={}", error.message),
                    );
                    continue;
                }
            }

            match transfer.wait_for_unit(&provider, unit, lease).await {
                RemoteOutcome::Success(artifacts) => {
                    self.consumer.record_unit_source(job.unit, &provider);
                    LogStruct::new(
                        LogLevel::Debug,
                        "远端编译完成",
                        format!("provider={provider}"),
                    )
                    .emit();
                    return Some(Ok(JobResult {
                        unit: job.unit,
                        exit_code: 0,
                        cache_hit: false,
                        stdout: Vec::new(),
                        stderr: Vec::new(),
                        duration_ms: 0,
                        artifacts,
                    }));
                }
                RemoteOutcome::CompileError(stdout, stderr) => {
                    LogStruct::new(
                        LogLevel::Error,
                        "远端编译失败",
                        format!(
                            "source=remote provider={provider} unit={} stdout_bytes={} stderr_bytes={}",
                            hex_hash(&job.unit.0),
                            stdout.len(),
                            stderr.len()
                        ),
                    )
                    .emit();
                    return Some(Ok(JobResult {
                        unit: job.unit,
                        exit_code: 1,
                        cache_hit: false,
                        stdout,
                        stderr,
                        duration_ms: 0,
                        artifacts: Vec::new(),
                    }));
                }
                RemoteOutcome::Retry => {
                    let _ = control::send(
                        &self.control,
                        &self.config.service_name,
                        &provider,
                        AppRequest::Cancel { unit },
                    )
                    .await;
                    self.retry_provider(&provider, &unit_text, "remote_retry");
                    continue;
                }
            }
        }
        LogStruct::new(LogLevel::Debug, "远端编译", "全部 provider 失败").emit();
        None
    }
}

pub(super) enum RemoteOutcome {
    Success(Vec<ArtifactRef>),
    CompileError(Vec<u8>, Vec<u8>),
    Retry,
}

const CHUNK_SIZE: usize = 1024 * 1024;
const UNIT_TIMEOUT: Duration = Duration::from_secs(30 * 60);

struct RemoteTransfer {
    control: ControlHandle,
    cache: Arc<UnitCache>,
    service_name: String,
}

impl RemoteTransfer {
    fn new(control: ControlHandle, cache: Arc<UnitCache>, service_name: String) -> Self {
        Self {
            control,
            cache,
            service_name,
        }
    }

    async fn send(&self, provider: &PeerId, request: AppRequest) -> Result<AppResponse, String> {
        control::send(&self.control, &self.service_name, provider, request)
            .await
            .map_err(|e| e.message)
    }

    async fn fetch_unit(
        &self,
        provider: &PeerId,
        unit: UnitHash,
    ) -> Result<Vec<ArtifactRef>, String> {
        let response = timeout(
            CACHE_FETCH_TIMEOUT,
            self.send(provider, AppRequest::UnitFetch { unit }),
        )
        .await
        .map_err(|_| "unit fetch timeout".to_string())??;

        match response {
            AppResponse::Hit {
                unit: cached_unit,
                artifacts,
                lease_id,
            } if cached_unit == unit => {
                let result = self.fetch_artifacts(provider, unit, artifacts).await;
                let _ = self
                    .send(provider, AppRequest::Ack { lease_id })
                    .await;
                result
            }
            other => Err(format!("unit fetch miss: {other:?}")),
        }
    }

    async fn put_plan(
        &self,
        provider: &PeerId,
        unit: UnitHash,
        plan_hash: Hash32,
        plan: &[u8],
    ) -> Result<(), String> {
        let mut offset = 0;
        while offset < plan.len() {
            let end = (offset + CHUNK_SIZE).min(plan.len());
            let response = self
                .send(
                    provider,
                    AppRequest::PlanPut {
                        unit,
                        plan_hash,
                        offset: offset as u64,
                        data: plan[offset..end].to_vec(),
                    },
                )
                .await?;
            if response != AppResponse::Ack {
                return Err("provider rejected unit data".into());
            }
            offset = end;
        }
        Ok(())
    }

    async fn wait_for_unit(
        &self,
        provider: &PeerId,
        unit: UnitHash,
        lease: LeaseId,
    ) -> RemoteOutcome {
        let poll = async {
            loop {
                let response = self.send(provider, AppRequest::UnitStatus { unit }).await;
                match response {
                    Ok(AppResponse::UnitStatus { state }) => match state {
                        UnitState::Done { artifacts, .. } => {
                            let artifacts =
                                match self.fetch_artifacts(provider, unit, artifacts).await {
                                    Ok(artifacts) => artifacts,
                                    Err(_) => return RemoteOutcome::Retry,
                                };
                            let _ = self
                                .send(provider, AppRequest::Ack { lease_id: lease })
                                .await;
                            return RemoteOutcome::Success(artifacts);
                        }
                        UnitState::Failed {
                            code,
                            message,
                            stdout,
                            stderr,
                        } => {
                            if code == ErrorCode::Compile {
                                return RemoteOutcome::CompileError(
                                    stdout,
                                    if stderr.is_empty() {
                                        message.into_bytes()
                                    } else {
                                        stderr
                                    },
                                );
                            }
                            return RemoteOutcome::Retry;
                        }
                        UnitState::Cancelled => return RemoteOutcome::Retry,
                        UnitState::Queued | UnitState::Running => {}
                    },
                    Ok(_) | Err(_) => return RemoteOutcome::Retry,
                }
                sleep(Duration::from_secs(1)).await;
            }
        };

        match timeout(UNIT_TIMEOUT, poll).await {
            Ok(outcome) => outcome,
            Err(_) => RemoteOutcome::Retry,
        }
    }

    async fn fetch_artifacts(
        &self,
        provider: &PeerId,
        unit: UnitHash,
        artifacts: Vec<ArtifactRef>,
    ) -> Result<Vec<ArtifactRef>, String> {
        for artifact in &artifacts {
            let bytes = self
                .fetch_artifact(provider, unit, &artifact.path, artifact.size)
                .await?;
            if bytes.len() as u64 != artifact.size {
                return Err("artifact size mismatch".into());
            }
            let stored = self
                .cache
                .store()
                .store_bytes(&unit, &artifact.path, &bytes)
                .map_err(|e| e.to_string())?;
            if stored.checksum != artifact.checksum {
                return Err("artifact checksum mismatch".into());
            }
        }
        self.cache
            .store_unit(unit, artifacts.clone())
            .map_err(|e| e.to_string())?;
        Ok(artifacts)
    }

    async fn fetch_artifact(
        &self,
        provider: &PeerId,
        unit: UnitHash,
        path: &str,
        size: u64,
    ) -> Result<Vec<u8>, String> {
        let mut data = Vec::with_capacity(size.min(usize::MAX as u64) as usize);
        let mut offset = 0u64;
        while offset < size {
            let len = ((size - offset).min(ARTIFACT_CHUNK)) as u32;
            let response = timeout(
                ARTIFACT_TIMEOUT,
                self.send(
                    provider,
                    AppRequest::ArtifactFetch {
                        unit,
                        path: path.to_string(),
                        offset,
                        len,
                    },
                ),
            )
            .await
            .map_err(|_| "artifact fetch timeout".to_string())??;
            match response {
                AppResponse::ArtifactChunk {
                    data: chunk,
                    offset: chunk_offset,
                    ..
                } if chunk_offset == offset && !chunk.is_empty() => {
                    data.extend_from_slice(&chunk);
                    offset += chunk.len() as u64;
                }
                _ => return Err("provider returned no artifact data".into()),
            }
        }
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::plan::{Plan, Source};
    use crate::compile::hash::hash_bytes;
    use crate::compile::unit::Unit;
    use crate::compile_protocol::Envelope;
    use crate::control::{ControlPlane, new_control_handle, set};
    use crate::backend_protocol::{BackendError, WhoamiInfo};
    use crate::test_support::TempDir;
    use async_trait::async_trait;
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::sync::Mutex;

    struct UnitControl {
        units: HashMap<UnitHash, Vec<ArtifactRef>>,
        artifacts: Mutex<HashMap<(UnitHash, String), Vec<u8>>>,
        fail_peers: HashSet<String>,
        requests: Mutex<Vec<(String, AppRequest)>>,
    }

    impl UnitControl {
        fn new(units: Vec<(UnitHash, Vec<(&str, Vec<u8>)>)>) -> Arc<Self> {
            Self::with_failures(units, Vec::new())
        }

        fn with_failures(
            units: Vec<(UnitHash, Vec<(&str, Vec<u8>)>)>,
            fail_peers: Vec<&str>,
        ) -> Arc<Self> {
            let mut table = HashMap::new();
            let mut artifacts = HashMap::new();
            for (unit, files) in units {
                let mut refs = Vec::new();
                for (path, data) in files {
                    refs.push(ArtifactRef {
                        path: path.to_string(),
                        size: data.len() as u64,
                        mode: 0o644,
                        checksum: hash_bytes(&data),
                    });
                    artifacts.insert((unit, path.to_string()), data);
                }
                table.insert(unit, refs);
            }
            Arc::new(Self {
                units: table,
                artifacts: Mutex::new(artifacts),
                fail_peers: fail_peers.into_iter().map(str::to_string).collect(),
                requests: Mutex::new(Vec::new()),
            })
        }

        fn corrupt(&self, unit: UnitHash, path: &str, data: Vec<u8>) {
            self.artifacts
                .lock()
                .unwrap()
                .insert((unit, path.to_string()), data);
        }

        fn request_count(&self) -> usize {
            self.requests.lock().unwrap().len()
        }

        fn peers(&self) -> Vec<String> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|(peer, _)| peer.clone())
                .collect()
        }
    }

    #[async_trait]
    impl ControlPlane for UnitControl {
        async fn service_request_to(
            &self,
            _service: &str,
            peer: &str,
            payload: Vec<u8>,
        ) -> Result<Vec<u8>, BackendError> {
            let envelope: Envelope<AppRequest> = ciborium::de::from_reader(payload.as_slice())
                .map_err(|error| BackendError::new("decode_error", error.to_string()))?;
            let request = envelope.body;
            self.requests
                .lock()
                .unwrap()
                .push((peer.to_string(), request.clone()));

            let reply = if self.fail_peers.contains(peer) {
                AppResponse::error(crate::compile_protocol::ErrorCode::NotFound, "miss")
            } else {
                match request {
                    AppRequest::UnitFetch { unit } => match self.units.get(&unit) {
                        Some(artifacts) => AppResponse::Hit {
                            unit,
                            artifacts: artifacts.clone(),
                            lease_id: LeaseId::new(),
                        },
                        None => AppResponse::error(
                            crate::compile_protocol::ErrorCode::NotFound,
                            "cache miss",
                        ),
                    },
                    AppRequest::ArtifactFetch {
                        unit,
                        path,
                        offset,
                        len,
                    } => {
                        let artifacts = self.artifacts.lock().unwrap();
                        let empty = Vec::new();
                        let data = artifacts.get(&(unit, path.clone())).unwrap_or(&empty);
                        let start = (offset as usize).min(data.len());
                        let end = (start + len as usize).min(data.len());
                        AppResponse::ArtifactChunk {
                            unit,
                            path,
                            offset,
                            data: data[start..end].to_vec(),
                        }
                    }
                    _ => AppResponse::Ack,
                }
            };
            let mut bytes = Vec::new();
            ciborium::ser::into_writer(&Envelope::new(reply), &mut bytes)
                .map_err(|error| BackendError::new("encode_error", error.to_string()))?;
            Ok(bytes)
        }

        async fn whoami(&self) -> Result<WhoamiInfo, BackendError> {
            Err(BackendError::new("unsupported", "whoami"))
        }

        async fn discover_providers(&self, _service: &str) -> Result<Vec<String>, BackendError> {
            Ok(Vec::new())
        }
    }

    fn fixture_manifest() -> Unit {
        Unit {
            toolchain_id: "test".into(),
            target: String::new(),
            profile: String::new(),
            cwd: "<MANIFEST>".into(),
            crate_name: "demo".into(),
            crate_type: "lib".into(),
            edition: Some("2021".into()),
            args: Vec::new(),
            env: BTreeMap::new(),
            inputs: Vec::new(),
            incremental: false,
        }
    }

    fn requester() -> PeerId {
        PeerId::new("requester")
    }

    fn unit(value: u8) -> UnitHash {
        UnitHash(Hash32([value; 32]))
    }

    fn plan_with(units: &[UnitHash]) -> Plan {
        let mut unit = fixture_manifest();
        unit.inputs = units
            .iter()
            .enumerate()
            .map(|(index, _)| crate::compile::unit::Input {
                path: format!("extern/libdep{index}.rlib"),
                mode: 0o644,
            })
            .collect();
        Plan {
            unit,
            sources: units
                .iter()
                .map(|unit| Source::Artifact { unit: *unit })
                .collect(),
        }
    }

    fn coordinator(
        root: &TempDir,
        control: Arc<UnitControl>,
    ) -> (Coordinator, Arc<UnitCache>, Arc<Consumer>) {
        let cache = Arc::new(UnitCache::open(root.join("cache"), 64 * 1024 * 1024).unwrap());
        let consumer = Arc::new(Consumer::new());
        let handle = new_control_handle();
        let plane: Arc<dyn ControlPlane> = control;
        set(&handle, Some(plane));
        let coordinator = Coordinator::new(
            Arc::new(Provider::new(PeerId::new("local"), 1)),
            consumer.clone(),
            cache.clone(),
            Arc::new(Workspace::new(root.join("ws"))),
            handle,
            ServiceConfig::default(),
        );
        (coordinator, cache, consumer)
    }

    fn seed_local(cache: &UnitCache, unit: UnitHash, data: &[u8]) {
        let stored = cache.store().store_bytes(&unit, "libdep.rlib", data).unwrap();
        cache
            .store_unit(
                unit,
                vec![ArtifactRef {
                    path: "libdep.rlib".into(),
                    size: stored.size,
                    mode: 0o644,
                    checksum: stored.checksum,
                }],
            )
            .unwrap();
    }

    #[tokio::test]
    async fn fetch_skips_units_present_locally() {
        let root = TempDir::new("import-skip");
        let control = UnitControl::new(vec![(unit(1), vec![("libdep.rlib", b"x".to_vec())])]);
        let (coordinator, cache, _consumer) = coordinator(&root, control.clone());
        seed_local(&cache, unit(1), b"already here");

        coordinator
            .fetch_missing_units(&plan_with(&[unit(1)]), &requester())
            .await
            .unwrap();

        assert_eq!(control.request_count(), 0, "a local hit must not fetch");
    }

    #[tokio::test]
    async fn imported_unit_is_retained() {
        let root = TempDir::new("import-retain");
        let control = UnitControl::new(vec![(unit(2), vec![("libdep.rlib", b"shared".to_vec())])]);
        let (coordinator, cache, _consumer) = coordinator(&root, control.clone());

        coordinator
            .fetch_missing_units(&plan_with(&[unit(2)]), &requester())
            .await
            .unwrap();
        let fetched = control.request_count();
        assert!(fetched > 0, "first unit must import the dependency");
        assert!(cache.lookup(&unit(2)).is_some());

        coordinator
            .fetch_missing_units(&plan_with(&[unit(2)]), &requester())
            .await
            .unwrap();
        assert_eq!(
            control.request_count(),
            fetched,
            "a later unit must hit the retained dependency locally"
        );
    }

    #[tokio::test]
    async fn fetch_rejects_checksum_mismatch() {
        let root = TempDir::new("import-checksum");
        let control = UnitControl::new(vec![(unit(3), vec![("libdep.rlib", b"real bytes".to_vec())])]);
        control.corrupt(unit(3), "libdep.rlib", b"fake bytes".to_vec());
        let (coordinator, _cache, _consumer) = coordinator(&root, control);

        let error = coordinator
            .fetch_missing_units(&plan_with(&[unit(3)]), &requester())
            .await
            .unwrap_err();
        assert_eq!(error.code, "unit_missing", "error: {error}");
    }

    #[tokio::test]
    async fn fetch_uses_recorded_source_first() {
        let root = TempDir::new("import-source");
        let control = UnitControl::new(vec![(unit(4), vec![("libdep.rlib", b"from table".to_vec())])]);
        let (coordinator, _cache, consumer) = coordinator(&root, control.clone());
        consumer.record_unit_source(unit(4), &PeerId::new("table"));

        coordinator
            .fetch_missing_units(&plan_with(&[unit(4)]), &requester())
            .await
            .unwrap();

        assert_eq!(control.peers().first().map(String::as_str), Some("table"));
    }

    #[tokio::test]
    async fn failed_source_is_forgotten() {
        let root = TempDir::new("import-forget");
        let control = UnitControl::with_failures(
            vec![(unit(5), vec![("libdep.rlib", b"data".to_vec())])],
            vec!["table"],
        );
        let (coordinator, _cache, consumer) = coordinator(&root, control.clone());
        consumer.record_unit_source(unit(5), &PeerId::new("table"));

        assert!(coordinator.fetch_unit(unit(5)).await.is_none());
        assert!(consumer.unit_sources_of(&unit(5)).is_empty());
    }

    fn job_with_deps(deps: &[UnitHash]) -> UnitJob {
        let plan = plan_with(deps);
        let plan_bytes = crate::compile::plan::encode_plan(&plan).unwrap();
        UnitJob {
            unit: unit(9),
            plan_hash: hash_bytes(&plan_bytes),
            plan_size: plan_bytes.len() as u64,
            plan_bytes,
            work_dir: std::path::PathBuf::new(),
            requirements: crate::compile::JobRequirements {
                unit: unit(9),
                plan_hash: hash_bytes(b"plan"),
                toolchain: crate::compile::ToolchainRequirement {
                    id: String::new(),
                    target: String::new(),
                },
                slots: 1,
            },
        }
    }

    #[tokio::test]
    async fn missing_deps_are_fetched_from_sources() {
        let root = TempDir::new("local-import");
        let control = UnitControl::new(vec![(
            unit(7),
            vec![("libdep.rlib", b"dependency".to_vec())],
        )]);
        let (coordinator, cache, consumer) = coordinator(&root, control.clone());
        consumer.record_unit_source(unit(7), &PeerId::new("table"));

        coordinator
            .fetch_missing_deps(&job_with_deps(&[unit(7)]))
            .await
            .unwrap();

        assert!(cache.has_unit(&unit(7)));
    }

    #[tokio::test]
    async fn missing_deps_fail_with_unit_missing() {
        let root = TempDir::new("local-import-missing");
        let control = UnitControl::new(Vec::new());
        let (coordinator, _cache, _consumer) = coordinator(&root, control);

        let error = coordinator
            .fetch_missing_deps(&job_with_deps(&[unit(8)]))
            .await
            .unwrap_err();
        assert_eq!(error.code, "unit_missing");
    }

    #[tokio::test]
    async fn missing_unit_reports_error() {
        let root = TempDir::new("import-missing");
        let control = UnitControl::new(Vec::new());
        let (coordinator, _cache, _consumer) = coordinator(&root, control);

        let error = coordinator
            .fetch_missing_units(&plan_with(&[unit(6)]), &requester())
            .await
            .unwrap_err();
        assert_eq!(error.code, "unit_missing");
        assert!(error.message.contains(&hex_hash(&unit(6).0)[..8]));
    }
}
