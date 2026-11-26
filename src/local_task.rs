//! Local task transport for manifest/bundle based compilation.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{UnixListener, UnixStream};
use tokio::runtime::Handle;

use crate::compile::plan::TaskJob;
use crate::compile::hash::hex_hash;
use crate::compile::unit_cache::UnitCache;
use crate::compile::{TaskError, TaskResult};
use crate::compile_protocol::{ArtifactRef, Hash32, UnitHash};
use crate::local_task_protocol;
use crate::local_task_protocol::{
    LOCAL_TASK_PROTOCOL_VERSION, LocalTaskRequest, LocalTaskRequestBody, LocalTaskResponse,
    LocalTaskResponseBody,
};
use crate::log::{LogLevel, LogStruct, log_task_error};
use crate::remote::Coordinator;
use crate::scheduler::{QueuedTask, TaskOrigin, TaskReply, TaskQueue};
use crate::util::path::safe_relative;
use crate::workspace::Workspace;

const SOCKET_READ_TIMEOUT: Duration = Duration::from_secs(3600);
const SOCKET_MODE: u32 = 0o660;

pub fn bind(path: &Path) -> io::Result<UnixListener> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_socket() => {
            fs::remove_file(path)?;
        }
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} exists and is not a socket", path.display()),
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    let listener = UnixListener::bind(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(SOCKET_MODE))?;
    Ok(listener)
}

fn prepare_stream(stream: UnixStream) -> io::Result<std::os::unix::net::UnixStream> {
    let stream = stream.into_std()?;
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(SOCKET_READ_TIMEOUT))?;
    stream.set_write_timeout(Some(SOCKET_READ_TIMEOUT))?;
    Ok(stream)
}

pub async fn run(
    listener: UnixListener,
    coordinator: Arc<Coordinator>,
    task_queue: Arc<TaskQueue>,
    cache: Arc<UnitCache>,
    workspace: Arc<Workspace>,
    handle: Handle,
) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let coordinator = coordinator.clone();
                let task_queue = task_queue.clone();
                let cache = cache.clone();
                let workspace = workspace.clone();
                let handle = handle.clone();
                tokio::task::spawn_blocking(move || {
                    if let Err(error) =
                        handle_stream(stream, coordinator, task_queue, cache, workspace, handle)
                    {
                        LogStruct::new(LogLevel::Warning, "本地任务请求失败", error.to_string())
                            .emit();
                    }
                });
            }
            Err(error) => {
                LogStruct::new(
                    LogLevel::Warning,
                    "本地任务 socket 接受失败",
                    error.to_string(),
                )
                .emit();
                break;
            }
        }
    }
}

struct Session {
    unit: UnitHash,
    task_dir: PathBuf,
    plan_path: PathBuf,
    plan_hash: Hash32,
    plan_len: u64,
    toolchain_id: String,
    target: String,
    plan: File,
    received: u64,
}

fn handle_stream(
    stream: UnixStream,
    coordinator: Arc<Coordinator>,
    task_queue: Arc<TaskQueue>,
    cache: Arc<UnitCache>,
    workspace: Arc<Workspace>,
    handle: Handle,
) -> io::Result<()> {
    let mut stream = prepare_stream(stream)?;
    let mut session: Option<Session> = None;

    loop {
        let request: LocalTaskRequest = local_task_protocol::read_message(&mut stream)?;
        if request.v != LOCAL_TASK_PROTOCOL_VERSION {
            local_task_protocol::write_message(
                &mut stream,
                &LocalTaskResponse::error("unsupported_version", "unsupported task protocol"),
            )?;
            return Ok(());
        }

        match request.body {
            LocalTaskRequestBody::UnitLookup { unit } => {
                let artifacts = cache
                    .lookup(&unit)
                    .or_else(|| handle.block_on(coordinator.import_unit(unit)));
                let body = match artifacts {
                    Some(artifacts) => LocalTaskResponseBody::Hit { artifacts },
                    None => LocalTaskResponseBody::Miss,
                };
                local_task_protocol::write_message(&mut stream, &LocalTaskResponse::new(body))?;
            }
            LocalTaskRequestBody::Start {
                unit,
                plan_hash,
                plan_len,
                toolchain_id,
                target,
            } => {
                if session.is_some() {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "task already started"),
                    )?;
                    return Ok(());
                }
                let task_dir = workspace
                    .staging_dir(&unit)
                    .map_err(|error| io::Error::other(error.to_string()))?;
                let plan_path = task_dir.join("plan");
                let plan = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .read(true)
                    .open(&plan_path)?;
                session = Some(Session {
                    unit,
                    task_dir,
                    plan_path,
                    plan_hash,
                    plan_len,
                    toolchain_id,
                    target,
                    plan,
                    received: 0,
                });
                local_task_protocol::write_message(
                    &mut stream,
                    &LocalTaskResponse::new(LocalTaskResponseBody::Ack),
                )?;
            }
            LocalTaskRequestBody::Chunk {
                unit,
                offset,
                data,
            } => {
                let Some(current) = session.as_mut() else {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "task not started"),
                    )?;
                    return Ok(());
                };
                if current.unit != unit {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "task id mismatch"),
                    )?;
                    return Ok(());
                }
                if offset != current.received {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "non-contiguous bundle chunk"),
                    )?;
                    return Ok(());
                }
                let next = current.received.saturating_add(data.len() as u64);
                if next > current.plan_len {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "bundle chunk overflow"),
                    )?;
                    return Ok(());
                }
                current.plan.seek(SeekFrom::Start(offset))?;
                current.plan.write_all(&data)?;
                current.received = next;
                local_task_protocol::write_message(
                    &mut stream,
                    &LocalTaskResponse::new(LocalTaskResponseBody::Ack),
                )?;
            }
            LocalTaskRequestBody::Ready { unit } => {
                let Some(current) = session.take() else {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "task not started"),
                    )?;
                    return Ok(());
                };
                if current.unit != unit {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "task id mismatch"),
                    )?;
                    return Ok(());
                }
                if current.received != current.plan_len {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "incomplete bundle"),
                    )?;
                    return Ok(());
                }
                let response = process_task(&task_queue, &handle, &current);
                if let LocalTaskResponseBody::Error { code, message } = &response.body {
                    log_task_error("local-task", &hex_hash(&current.unit.0), code, message);
                }
                local_task_protocol::write_message(&mut stream, &response)?;
                if matches!(response.body, LocalTaskResponseBody::Done { .. }) {
                    // Keep the task directory until the wrapper acknowledges.
                    session = Some(Session {
                        unit: current.unit,
                        task_dir: current.task_dir,
                        plan_path: current.plan_path,
                        plan_hash: current.plan_hash,
                        plan_len: current.plan_len,
                        toolchain_id: current.toolchain_id,
                        target: current.target,
                        plan: current.plan,
                        received: current.received,
                    });
                } else {
                    let _ = fs::remove_dir_all(&current.task_dir);
                    return Ok(());
                }
            }
            LocalTaskRequestBody::Artifact {
                unit,
                path,
                offset,
                len,
            } => {
                if let Some(current) = session.as_ref()
                    && current.unit != unit
                {
                    local_task_protocol::write_message(
                        &mut stream,
                        &LocalTaskResponse::error("invalid_state", "task id mismatch"),
                    )?;
                    return Ok(());
                }
                match cache.store().read_chunk(&unit, &path, offset, len as usize) {
                    Ok(data) => {
                        local_task_protocol::write_message(
                            &mut stream,
                            &LocalTaskResponse::new(LocalTaskResponseBody::Chunk {
                                unit,
                                path,
                                offset,
                                data,
                            }),
                        )?;
                    }
                    Err(error) => {
                        local_task_protocol::write_message(
                            &mut stream,
                            &LocalTaskResponse::error("output_error", error.to_string()),
                        )?;
                        return Ok(());
                    }
                }
            }
            LocalTaskRequestBody::UnitUpload {
                unit,
                path,
                offset,
                done,
                mode,
                data,
            } => {
                let body = match upload_artifact(
                    &cache, &workspace, unit, &path, offset, done, mode, &data,
                ) {
                    Ok(()) => LocalTaskResponse::new(LocalTaskResponseBody::Ack),
                    Err(message) => LocalTaskResponse::error("upload_error", message),
                };
                local_task_protocol::write_message(&mut stream, &body)?;
            }
            LocalTaskRequestBody::Ack { unit } => {
                if let Some(current) = session.take() {
                    if current.unit != unit {
                        local_task_protocol::write_message(
                            &mut stream,
                            &LocalTaskResponse::error("invalid_state", "task id mismatch"),
                        )?;
                        return Ok(());
                    }
                    let _ = fs::remove_dir_all(&current.task_dir);
                }
                local_task_protocol::write_message(
                    &mut stream,
                    &LocalTaskResponse::new(LocalTaskResponseBody::Ack),
                )?;
                return Ok(());
            }
        }
    }
}

/// Cap for one uploaded artifact.
const UPLOAD_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// Assemble one uploaded artifact and register it under its producing unit.
fn upload_artifact(
    cache: &UnitCache,
    workspace: &Workspace,
    unit: UnitHash,
    path: &str,
    offset: u64,
    done: bool,
    mode: u32,
    data: &[u8],
) -> Result<(), String> {
    if safe_relative(path).is_none() {
        return Err("unsafe artifact path".to_string());
    }
    let end = offset
        .checked_add(data.len() as u64)
        .ok_or_else(|| "uploaded artifact is too large".to_string())?;
    if end > UPLOAD_MAX_BYTES {
        return Err("uploaded artifact is too large".to_string());
    }

    let dir = workspace.root().join("upload").join(hex_hash(&unit.0));
    fs::create_dir_all(&dir).map_err(|error| error.to_string())?;
    let staged = dir.join(hex_hash(&crate::compile::hash::hash_bytes(path.as_bytes())));
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(offset == 0)
        .write(true)
        .open(&staged)
        .map_err(|error| error.to_string())?;
    file.seek(SeekFrom::Start(offset))
        .and_then(|_| file.write_all(data))
        .map_err(|error| error.to_string())?;
    if !done {
        return Ok(());
    }
    drop(file);

    let stored = cache
        .store()
        .put_file(&unit, path, &staged)
        .map_err(|error| error.to_string())?;
    let _ = fs::remove_file(&staged);
    cache
        .record_artifact(
            unit,
            ArtifactRef {
                path: path.to_string(),
                size: stored.size,
                mode,
                checksum: stored.checksum,
            },
        )
        .map_err(|error| error.to_string())
}

fn process_task(
    task_queue: &Arc<TaskQueue>,
    handle: &Handle,
    session: &Session,
) -> LocalTaskResponse {
    let job = match TaskJob::from_plan_file(
        &session.plan_path,
        session.unit,
        session.plan_hash,
        session.plan_len,
        session.task_dir.join("work"),
        session.toolchain_id.clone(),
        session.target.clone(),
    ) {
        Ok(job) => job,
        Err(error) => return LocalTaskResponse::error(error.code, error.message),
    };

    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    task_queue.push_back(QueuedTask {
        job,
        origin: TaskOrigin::Local,
        reply: TaskReply::Local(reply_tx),
        rustc: None,
    });

    match handle.block_on(reply_rx) {
        Ok(result) => task_result_to_local_response(result),
        Err(_) => LocalTaskResponse::error("internal", "task scheduler stopped"),
    }
}

fn task_result_to_local_response(result: Result<TaskResult, TaskError>) -> LocalTaskResponse {
    match result {
        Ok(result) if result.exit_code != 0 => {
            LocalTaskResponse::new(LocalTaskResponseBody::Failed {
                exit_code: result.exit_code,
                stdout: result.stdout,
                stderr: result.stderr,
            })
        }
        Ok(result) => LocalTaskResponse::new(LocalTaskResponseBody::Done {
            artifacts: result.artifacts,
        }),
        Err(error) => LocalTaskResponse::error(error.code, error.message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::hash::hash_bytes;
    use crate::test_support::TempDir;

    fn context(root: &TempDir) -> (UnitCache, Workspace) {
        (
            UnitCache::open(root.join("cache"), 64 * 1024 * 1024).unwrap(),
            Workspace::new(root.join("ws")),
        )
    }

    #[test]
    fn upload_registers_artifact_under_its_unit() {
        let root = TempDir::new("upload-store");
        let (cache, workspace) = context(&root);
        let unit = UnitHash(Hash32([7; 32]));
        let data = b"proc macro artifact";

        upload_artifact(&cache, &workspace, unit, "libprobe.so", 0, true, 0o755, data).unwrap();

        assert!(cache.store().has(&unit, "libprobe.so"));
        let artifacts = cache.lookup(&unit).unwrap();
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].mode, 0o755);
        assert_eq!(artifacts[0].checksum, hash_bytes(data));
    }

    #[test]
    fn upload_is_assembled_from_chunks() {
        let root = TempDir::new("upload-chunks");
        let (cache, workspace) = context(&root);
        let unit = UnitHash(Hash32([8; 32]));

        upload_artifact(&cache, &workspace, unit, "libdemo.rlib", 0, false, 0o644, b"abc")
            .unwrap();
        upload_artifact(&cache, &workspace, unit, "libdemo.rlib", 3, true, 0o644, b"def")
            .unwrap();

        let artifacts = cache.lookup(&unit).unwrap();
        assert_eq!(artifacts[0].size, 6);
        assert_eq!(
            cache.store().read_chunk(&unit, "libdemo.rlib", 0, 6).unwrap(),
            b"abcdef"
        );
    }

    #[test]
    fn upload_rejects_unsafe_path() {
        let root = TempDir::new("upload-unsafe");
        let (cache, workspace) = context(&root);

        let error = upload_artifact(
            &cache,
            &workspace,
            UnitHash(Hash32([9; 32])),
            "../escape",
            0,
            true,
            0o644,
            b"data",
        )
        .unwrap_err();

        assert!(error.contains("unsafe"), "error: {error}");
    }
}
