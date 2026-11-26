//! Inbound sidecar service dispatch (protocol v2 business entry point).

use std::fs;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::compile::plan::UnitJob;
use crate::compile::hash::hex_hash;
use crate::compile_protocol::{
    APP_PROTOCOL_VERSION, AppRequest, AppResponse, Envelope, ErrorCode, PeerId, UnitState,
};
use crate::control::ControlPlane;
use crate::log::{LogLevel, LogStruct, log_unit_error};
use crate::backend_protocol::{BackendError, WhoamiInfo};
use crate::scheduler::{QueuedJob, JobOrigin, JobReply};
use crate::state::AppState;
use crate::plan_store::PlanStore;
use crate::toolchain::resolve_toolchain;

/// Boxed future so async business logic can be spawned from the connection loop.
pub type ServiceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<u8>, BackendError>> + Send + 'a>>;

/// Service dispatcher. The connection layer only depends on this abstraction,
/// which makes it trivial to inject an echo/mock dispatcher in tests.
pub trait Dispatch: Clone + Send + Sync + 'static {
    fn handle<'a>(
        &'a self,
        service: &'a str,
        payload: &'a [u8],
        control: &'a dyn ControlPlane,
    ) -> ServiceFuture<'a>;

    fn on_connected(&self, _control: Arc<dyn ControlPlane>) {}

    fn on_whoami(&self, _info: &WhoamiInfo) {}

    fn on_disconnected(&self, _control: &Arc<dyn ControlPlane>) {}
}

/// Handle one inbound sidecar service request.
pub async fn handle_service_request(
    service: &str,
    payload: &[u8],
    app: &AppState,
) -> Result<Vec<u8>, BackendError> {
    LogStruct::new(
        LogLevel::Debug,
        "服务请求",
        format!("service={}, payload_len={}", service, payload.len()),
    )
    .emit();

    let app = app.clone();
    let payload = payload.to_vec();
    tokio::task::spawn_blocking(move || handle_app_payload(&payload, &app))
        .await
        .map_err(|error| BackendError::new("internal", format!("service task failed: {error}")))?
}

/// Decode, dispatch, and encode one application request.
pub(crate) fn handle_app_payload(payload: &[u8], app: &AppState) -> Result<Vec<u8>, BackendError> {
    let envelope: Envelope<AppRequest> = ciborium::de::from_reader(payload)
        .map_err(|e| BackendError::new("invalid_request", e.to_string()))?;

    let response = if envelope.v != APP_PROTOCOL_VERSION {
        AppResponse::error(
            ErrorCode::UnsupportedVersion,
            format!("unsupported version {}", envelope.v),
        )
    } else {
        dispatch(envelope.body, app)
    };

    let mut result = Vec::new();
    ciborium::ser::into_writer(&Envelope::new(response), &mut result)
        .map_err(|e| BackendError::new("encode_error", e.to_string()))?;
    Ok(result)
}

fn dispatch(request: AppRequest, app: &AppState) -> AppResponse {
    match request {
        AppRequest::Subscribe { consumer, .. } => app.provider.subscribe(consumer),
        AppRequest::Unsubscribe { consumer } => app.provider.unsubscribe(&consumer),
        AppRequest::CapacityUpdate {
            provider,
            seq,
            free_slots,
            queue_len,
            accepting,
        } => app
            .consumer
            .apply_capacity(provider, seq, free_slots, queue_len, accepting),
        AppRequest::Reserve {
            consumer,
            unit,
            slots,
            plan_hash,
            toolchain_id,
            target,
        } => {
            app.provider
                .reserve(consumer, unit, slots, plan_hash, toolchain_id, target)
        }
        AppRequest::TaskReady { unit, lease_id } => {
            let Some(entry) = app.provider.unit_entry(&unit) else {
                log_unit_error(
                    "remote-provider",
                    &hex_hash(&unit.0),
                    "task_ready_unknown",
                    "unknown task",
                );
                return AppResponse::error(ErrorCode::NotFound, "unknown task");
            };
            if entry.lease_id != lease_id {
                log_unit_error(
                    "remote-provider",
                    &hex_hash(&unit.0),
                    "task_ready_lease_mismatch",
                    "lease does not match task",
                );
                return AppResponse::error(ErrorCode::NotFound, "lease does not match task");
            }
            if !matches!(entry.state, UnitState::Queued) {
                log_unit_error(
                    "remote-provider",
                    &hex_hash(&unit.0),
                    "task_ready_state",
                    "task is not queued",
                );
                return AppResponse::error(ErrorCode::InvalidState, "task is not queued");
            }
            if app.task_queue.contains(unit, lease_id) {
                return AppResponse::Ack;
            }
            let plan_store = PlanStore::new(&app.workspace);
            let plan_path = plan_store.plan_path(&unit);
            let plan_len = match fs::metadata(&plan_path) {
                Ok(metadata) => metadata.len(),
                Err(error) => {
                    return reject_task(
                        app,
                        unit,
                        ErrorCode::Internal,
                        format!("read unit plan: {error}"),
                    );
                }
            };
            let job = match UnitJob::from_plan_file(
                &plan_path,
                unit,
                entry.plan_hash,
                plan_len,
                app.workspace.work_dir(&unit).join("work"),
                entry.toolchain_id.clone(),
                entry.target.clone(),
            ) {
                Ok(job) => job,
                Err(error) => {
                    return reject_task(app, unit, ErrorCode::Rejected, error.message);
                }
            };
            let config = app.config_snapshot();
            let resolved = match resolve_toolchain(&config, &job.requirements.toolchain) {
                Ok(resolved) => resolved,
                Err(error) => {
                    return reject_task(
                        app,
                        unit,
                        ErrorCode::Rejected,
                        format!("toolchain check failed: {error}"),
                    );
                }
            };

            app.task_queue.push_back(QueuedJob {
                job,
                origin: JobOrigin::Remote { unit, lease_id },
                reply: JobReply::Remote,
                rustc: Some(resolved.rustc),
            });
            AppResponse::Ack
        }
        AppRequest::FetchUnit { unit } => {
            let Some(artifacts) = app.cache.lookup(&unit) else {
                return AppResponse::error(ErrorCode::NotFound, "cache miss");
            };
            AppResponse::Cached {
                unit,
                artifacts,
                lease_id: app.provider.create_lease(unit),
            }
        }
        AppRequest::Status { unit } => app.provider.status(unit),
        AppRequest::Cancel { unit } => {
            let response = app.provider.cancel(unit);
            PlanStore::new(&app.workspace).remove_plan_dir(&unit);
            response
        }
        AppRequest::ResultAck { lease_id } => {
            let Some(unit) = app.provider.result_ack(lease_id) else {
                return AppResponse::error(ErrorCode::NotFound, "unknown lease");
            };
            PlanStore::new(&app.workspace).remove_plan_dir(&unit);
            AppResponse::Ack
        }
        AppRequest::PlanPut {
            unit,
            plan_hash,
            offset,
            data,
        } => {
            let Some(entry) = app.provider.unit_entry(&unit) else {
                log_unit_error(
                    "remote-provider",
                    &hex_hash(&unit.0),
                    "plan_put_unknown",
                    "unknown task",
                );
                return AppResponse::error(ErrorCode::NotFound, "unknown task");
            };
            if entry.plan_hash != plan_hash {
                log_unit_error(
                    "remote-provider",
                    &hex_hash(&unit.0),
                    "plan_put_hash_mismatch",
                    "plan hash mismatch",
                );
                return AppResponse::rejected("plan hash mismatch");
            }

            match PlanStore::new(&app.workspace).put_chunk(unit, offset, &data) {
                Ok(()) => AppResponse::Ack,
                Err(error) => AppResponse::error(ErrorCode::Internal, error.to_string()),
            }
        }
        AppRequest::ArtifactGet {
            unit,
            path,
            offset,
            len,
        } => match app.cache.store().read_chunk(&unit, &path, offset, len as usize) {
            Ok(data) => AppResponse::Chunk {
                unit,
                path,
                offset,
                data,
            },
            Err(error) => AppResponse::error(ErrorCode::NotFound, error.to_string()),
        },
    }
}

impl Dispatch for AppState {
    fn handle<'a>(
        &'a self,
        service: &'a str,
        payload: &'a [u8],
        _control: &'a dyn ControlPlane,
    ) -> ServiceFuture<'a> {
        Box::pin(async move { handle_service_request(service, payload, self).await })
    }

    fn on_connected(&self, control: Arc<dyn ControlPlane>) {
        self.set_control(Some(control));
    }

    fn on_whoami(&self, info: &WhoamiInfo) {
        self.set_provider_id(PeerId::new(info.peer_id.clone()));
    }

    fn on_disconnected(&self, control: &Arc<dyn ControlPlane>) {
        crate::control::clear_if(&self.control, control);
    }
}

fn reject_task(
    app: &AppState,
    unit: crate::compile_protocol::UnitHash,
    code: ErrorCode,
    message: String,
) -> AppResponse {
    log_unit_error(
        "remote-provider",
        &hex_hash(&unit.0),
        "task_ready_rejected",
        &message,
    );
    let _ = app.provider.fail_unit(unit, code, message.clone());
    app.provider.discard_unit(unit);
    PlanStore::new(&app.workspace).remove_plan_dir(&unit);
    AppResponse::Rejected { code, message }
}

impl AppResponse {
    fn rejected(message: impl Into<String>) -> Self {
        Self::Rejected {
            code: ErrorCode::Rejected,
            message: message.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile_protocol::{Hash32, ArtifactRef, PeerId, UnitHash};
    use crate::config::ConfigHandle;
    use crate::control::new_control_handle;
    use crate::pool::{Consumer, Provider};
    use crate::scheduler::JobQueue;
    use crate::test_support::TempDir;
    use std::path::Path;

    fn context(dir: &Path) -> AppState {
        AppState::new(
            Arc::new(Provider::placeholder()),
            Arc::new(Consumer::new()),
            Arc::new(crate::compile::unit_cache::UnitCache::open(dir, 1024 * 1024).unwrap()),
            Arc::new(crate::workspace::Workspace::new(dir)),
            ConfigHandle::new(crate::config::ServiceConfig::default()),
            new_control_handle(),
            Arc::new(JobQueue::new()),
        )
    }

    fn encode_request(request: AppRequest) -> Vec<u8> {
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&Envelope::new(request), &mut bytes).unwrap();
        bytes
    }

    fn decode_response(bytes: &[u8]) -> Envelope<AppResponse> {
        ciborium::de::from_reader(bytes).unwrap()
    }

    #[test]
    fn rejects_malformed_and_unsupported_requests() {
        let dir = TempDir::new("service");
        let context = context(&dir);

        let error = handle_app_payload(&[0xff], &context).unwrap_err();
        assert_eq!(error.code, "invalid_request", "case: malformed cbor");

        let mut bytes = Vec::new();
        ciborium::ser::into_writer(
            &Envelope {
                v: APP_PROTOCOL_VERSION + 1,
                body: AppRequest::Unsubscribe {
                    consumer: PeerId::new("consumer"),
                },
            },
            &mut bytes,
        )
        .unwrap();

        let response = decode_response(&handle_app_payload(&bytes, &context).unwrap());
        assert!(matches!(
            response.body,
            AppResponse::Error {
                code: ErrorCode::UnsupportedVersion,
                ..
            }
        ));
    }

    #[test]
    fn reserve_is_capacity_only() {
        let dir = TempDir::new("service");
        let context = context(&dir);

        let request = encode_request(AppRequest::Reserve {
            consumer: PeerId::new("consumer"),
            unit: UnitHash(Hash32([14; 32])),
            slots: 1,
            plan_hash: Hash32([15; 32]),
            toolchain_id: "not-the-local-toolchain".into(),
            target: "definitely-not-a-target".into(),
        });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        assert!(
            matches!(response.body, AppResponse::Granted { .. }),
            "reserve must not validate the task"
        );
    }

    #[test]
    fn task_ready_enqueues_unsupported_bundle_without_decoding() {
        let dir = TempDir::new("service-task-ready");
        let context = context(&dir);
        let project = dir.join("project");
        let out = project.join("out");
        fs::create_dir_all(project.join("src")).unwrap();
        fs::create_dir_all(&out).unwrap();
        fs::write(project.join("src/lib.rs"), "pub fn demo() {}\n").unwrap();

        let args = vec![
            "--crate-name".into(),
            "demo".into(),
            "--crate-type".into(),
            "bin".into(),
            "--out-dir".into(),
            out.display().to_string(),
            "--emit=dep-info,metadata,link".into(),
            project.join("src/lib.rs").display().to_string(),
        ];
        let env = std::collections::HashMap::from([
            ("CARGO_MANIFEST_DIR".into(), project.display().to_string()),
            ("OUT_DIR".into(), out.display().to_string()),
            ("CARGO_INCREMENTAL".into(), "0".into()),
        ]);
        let manifest =
            crate::compile::manifest::collect_manifest(&project, Path::new("rustc"), &args, &env)
                .unwrap();
        let plan = crate::compile::plan::build_plan(&project, &args, &env, &manifest).unwrap();
        let plan_bytes = crate::compile::plan::encode_plan(&plan).unwrap();
        let unit = UnitHash(manifest.digest().unwrap());
        let plan_hash = crate::compile::hash::hash_bytes(&plan_bytes);
        let staging_dir = context.workspace.work_dir(&unit);
        fs::create_dir_all(&staging_dir).unwrap();
        fs::write(staging_dir.join("plan"), &plan_bytes).unwrap();

        let request = encode_request(AppRequest::Reserve {
            consumer: PeerId::new("consumer"),
            unit,
            slots: 1,
            plan_hash: plan_hash,
            toolchain_id: manifest.toolchain_id.clone(),
            target: manifest.target.clone(),
        });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        let lease_id = match response.body {
            AppResponse::Granted { lease_id, .. } => lease_id,
            other => panic!("expected granted, got {other:?}"),
        };

        let request = encode_request(AppRequest::TaskReady { unit, lease_id });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        // 校验推迟到分配 slot 之后：这里只接收，不解码。
        assert_eq!(response.body, AppResponse::Ack);
        assert_eq!(context.task_queue.len(), 1);
        assert!(staging_dir.exists());
    }

    #[test]
    fn task_ready_enqueues_and_stays_queued() {
        let dir = TempDir::new("service-task-ready-queue");
        let context = context(&dir);
        let project = dir.join("project-queue");
        let out = project.join("out");
        fs::create_dir_all(project.join("src")).unwrap();
        fs::create_dir_all(&out).unwrap();
        fs::write(project.join("src/lib.rs"), "pub fn demo() {}\n").unwrap();

        let args = vec![
            "--crate-name".into(),
            "demo".into(),
            "--crate-type".into(),
            "lib".into(),
            "--out-dir".into(),
            out.display().to_string(),
            "--emit=dep-info,metadata,link".into(),
            project.join("src/lib.rs").display().to_string(),
        ];
        let env = std::collections::HashMap::from([
            ("CARGO_MANIFEST_DIR".into(), project.display().to_string()),
            ("OUT_DIR".into(), out.display().to_string()),
            ("CARGO_INCREMENTAL".into(), "0".into()),
        ]);
        let manifest =
            crate::compile::manifest::collect_manifest(&project, Path::new("rustc"), &args, &env)
                .unwrap();
        let plan = crate::compile::plan::build_plan(&project, &args, &env, &manifest).unwrap();
        let plan_bytes = crate::compile::plan::encode_plan(&plan).unwrap();
        let unit = UnitHash(manifest.digest().unwrap());
        let plan_hash = crate::compile::hash::hash_bytes(&plan_bytes);
        let staging_dir = context.workspace.work_dir(&unit);
        fs::create_dir_all(&staging_dir).unwrap();
        fs::write(staging_dir.join("plan"), &plan_bytes).unwrap();

        let request = encode_request(AppRequest::Reserve {
            consumer: PeerId::new("consumer"),
            unit,
            slots: 1,
            plan_hash: plan_hash,
            toolchain_id: manifest.toolchain_id.clone(),
            target: manifest.target.clone(),
        });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        let lease_id = match response.body {
            AppResponse::Granted { lease_id, .. } => lease_id,
            other => panic!("expected granted, got {other:?}"),
        };

        let request = encode_request(AppRequest::TaskReady { unit, lease_id });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        assert_eq!(response.body, AppResponse::Ack);
        assert_eq!(context.task_queue.len(), 1);
        assert_eq!(
            context.provider.unit_entry(&unit).unwrap().state,
            UnitState::Queued
        );
    }

    #[test]
    fn fetch_cached_does_not_create_task() {
        let dir = TempDir::new("service-fetch-cached");
        let context = context(&dir);
        let unit = UnitHash(Hash32([10; 32]));
        let output = seed_output(&context, unit, b"cached");
        let free_slots = context.provider.free_slots();

        let request = encode_request(AppRequest::FetchUnit { unit });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        let lease_id = match response.body {
            AppResponse::Cached {
                unit: cached_task,
                artifacts,
                lease_id,
            } => {
                assert_eq!(cached_task, unit);
                assert_eq!(artifacts, vec![output]);
                lease_id
            }
            other => panic!("expected cached, got {other:?}"),
        };
        assert!(context.provider.unit_entry(&unit).is_none());
        assert_eq!(context.provider.free_slots(), free_slots);

        let request = encode_request(AppRequest::ResultAck { lease_id });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        assert_eq!(response.body, AppResponse::Ack);
        assert!(context.cache.lookup(&unit).is_some());
    }

    #[test]
    fn fetch_unit_miss_returns_not_found() {
        let dir = TempDir::new("service-fetch-cached-miss");
        let context = context(&dir);
        let request = encode_request(AppRequest::FetchUnit {
            unit: UnitHash(Hash32([11; 32])),
        });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        assert!(matches!(
            response.body,
            AppResponse::Error {
                code: ErrorCode::NotFound,
                ..
            }
        ));
    }

    #[test]
    fn plan_put_and_artifact_get_round_trip() {
        let dir = TempDir::new("service");
        let context = context(&dir);
        let unit = UnitHash(Hash32([1; 32]));
        let plan = b"plan bytes";
        let plan_hash = crate::compile::hash::hash_bytes(plan);
        assert!(matches!(
            context.provider.reserve(
                PeerId::new("consumer"),
                unit,
                1,
                plan_hash,
                String::new(),
                String::new()
            ),
            AppResponse::Granted { .. }
        ));

        let request = encode_request(AppRequest::PlanPut {
            unit,
            plan_hash,
            offset: 0,
            data: plan.to_vec(),
        });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        assert_eq!(response.body, AppResponse::Ack);

        let stored = context
            .cache
            .store()
            .store_bytes(&unit, "libdemo.rlib", b"artifact")
            .unwrap();
        context
            .cache
            .record_artifact(
                unit,
                ArtifactRef {
                    path: "libdemo.rlib".into(),
                    size: stored.size,
                    mode: 0o644,
                    checksum: stored.checksum,
                },
            )
            .unwrap();

        let request = encode_request(AppRequest::ArtifactGet {
            unit,
            path: "libdemo.rlib".into(),
            offset: 0,
            len: 64,
        });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        match response.body {
            AppResponse::Chunk { data, path, .. } => {
                assert_eq!(data, b"artifact");
                assert_eq!(path, "libdemo.rlib");
            }
            other => panic!("expected chunk, got {other:?}"),
        }
    }

    fn seed_output(context: &AppState, unit: UnitHash, bytes: &[u8]) -> ArtifactRef {
        let stored = context
            .cache
            .store()
            .store_bytes(&unit, "libdemo.rlib", bytes)
            .unwrap();
        let output = ArtifactRef {
            path: "libdemo.rlib".into(),
            size: stored.size,
            mode: 0o644,
            checksum: stored.checksum,
        };
        assert!(
            context
                .cache
                .store_unit(unit, vec![output.clone()])
                .unwrap()
        );
        output
    }

    #[test]
    fn reserve_ignores_cache_and_status_reports_task_only() {
        let dir = TempDir::new("service");
        let context = context(&dir);

        // 缓存里有结果，Reserve 也只回答算力。
        let cached_task = UnitHash(Hash32([4; 32]));
        let _ = seed_output(&context, cached_task, b"cached");
        let request = encode_request(AppRequest::Reserve {
            consumer: PeerId::new("consumer"),
            unit: cached_task,
            slots: 1,
            plan_hash: Hash32([5; 32]),
            toolchain_id: String::new(),
            target: String::new(),
        });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        assert!(
            matches!(response.body, AppResponse::Granted { .. }),
            "reserve must not return cached results"
        );
        context.provider.discard_unit(cached_task);

        // 任务完成并 Ack 之后，Status 不再拿缓存兜底。
        let ack_task = UnitHash(Hash32([6; 32]));
        let ack_output = seed_output(&context, ack_task, b"done");
        let lease_id = match context.provider.reserve(
            PeerId::new("consumer"),
            ack_task,
            1,
            Hash32([7; 32]),
            String::new(),
            String::new(),
        ) {
            AppResponse::Granted { lease_id, .. } => lease_id,
            other => panic!("expected granted, got {other:?}"),
        };
        assert_eq!(
            context
                .provider
                .complete_unit(ack_task, vec![ack_output.clone()]),
            AppResponse::Ack
        );

        let request = encode_request(AppRequest::ResultAck { lease_id });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        assert_eq!(response.body, AppResponse::Ack);
        assert!(context.provider.unit_entry(&ack_task).is_none());

        let request = encode_request(AppRequest::Status { unit: ack_task });
        let response = decode_response(&handle_app_payload(&request, &context).unwrap());
        assert!(matches!(
            response.body,
            AppResponse::Error {
                code: ErrorCode::NotFound,
                ..
            }
        ));
    }
}
