//! Local unit transport: plan upload, unit execution, artifact transfer.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{UnixListener, UnixStream};
use tokio::runtime::Handle;

use crate::compile::plan::UnitJob;
use crate::compile::hash::hex_hash;
use crate::compile::unit_cache::UnitCache;
use crate::compile::{JobError, JobResult};
use crate::compile_protocol::{ArtifactRef, Hash32, UnitHash};
use crate::unit_socket_protocol;
use crate::unit_socket_protocol::{
    UNIT_SOCKET_PROTOCOL_VERSION, SocketRequest, SocketRequestBody, SocketResponse,
    SocketResponseBody,
};
use crate::log::{LogLevel, LogStruct, log_unit_error};
use crate::remote::Coordinator;
use crate::scheduler::{QueuedJob, JobOrigin, JobReply, JobQueue};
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
    job_queue: Arc<JobQueue>,
    cache: Arc<UnitCache>,
    workspace: Arc<Workspace>,
    handle: Handle,
) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let coordinator = coordinator.clone();
                let job_queue = job_queue.clone();
                let cache = cache.clone();
                let workspace = workspace.clone();
                let handle = handle.clone();
                tokio::task::spawn_blocking(move || {
                    if let Err(error) =
                        handle_stream(stream, coordinator, job_queue, cache, workspace, handle)
                    {
                        LogStruct::new(LogLevel::Warning, "本地请求失败", error.to_string())
                            .emit();
                    }
                });
            }
            Err(error) => {
                LogStruct::new(
                    LogLevel::Warning,
                    "本地 socket 接受失败",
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
    staging_dir: PathBuf,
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
    job_queue: Arc<JobQueue>,
    cache: Arc<UnitCache>,
    workspace: Arc<Workspace>,
    handle: Handle,
) -> io::Result<()> {
    let mut stream = prepare_stream(stream)?;
    let mut session: Option<Session> = None;

    loop {
        let request: SocketRequest = match unit_socket_protocol::read_message_opt(&mut stream)? {
            Some(request) => request,
            // The wrapper closes the socket once its last exchange is done;
            // EOF at a frame boundary ends the session, it is not a failure.
            None => return Ok(()),
        };
        if request.v != UNIT_SOCKET_PROTOCOL_VERSION {
            unit_socket_protocol::write_message(
                &mut stream,
                &SocketResponse::error("unsupported_version", "unsupported unit socket protocol"),
            )?;
            return Ok(());
        }

        match request.body {
            SocketRequestBody::UnitLookup { unit } => {
                let artifacts = cache
                    .lookup(&unit)
                    .or_else(|| handle.block_on(coordinator.fetch_unit(unit)));
                let body = match artifacts {
                    Some(artifacts) => SocketResponseBody::Hit { artifacts },
                    None => SocketResponseBody::Miss,
                };
                unit_socket_protocol::write_message(&mut stream, &SocketResponse::new(body))?;
            }
            SocketRequestBody::PlanStart {
                unit,
                plan_hash,
                plan_len,
                toolchain_id,
                target,
            } => {
                if session.is_some() {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "plan upload already started"),
                    )?;
                    return Ok(());
                }
                let staging_dir = workspace
                    .staging_dir(&unit)
                    .map_err(|error| io::Error::other(error.to_string()))?;
                let plan_path = staging_dir.join("plan");
                let plan = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .read(true)
                    .open(&plan_path)?;
                session = Some(Session {
                    unit,
                    staging_dir,
                    plan_path,
                    plan_hash,
                    plan_len,
                    toolchain_id,
                    target,
                    plan,
                    received: 0,
                });
                unit_socket_protocol::write_message(
                    &mut stream,
                    &SocketResponse::new(SocketResponseBody::Ack),
                )?;
            }
            SocketRequestBody::PlanChunk {
                unit,
                offset,
                data,
            } => {
                let Some(current) = session.as_mut() else {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "plan upload not started"),
                    )?;
                    return Ok(());
                };
                if current.unit != unit {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "unit mismatch"),
                    )?;
                    return Ok(());
                }
                if offset != current.received {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "non-contiguous plan chunk"),
                    )?;
                    return Ok(());
                }
                let next = current.received.saturating_add(data.len() as u64);
                if next > current.plan_len {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "plan chunk overflow"),
                    )?;
                    return Ok(());
                }
                current.plan.seek(SeekFrom::Start(offset))?;
                current.plan.write_all(&data)?;
                current.received = next;
                unit_socket_protocol::write_message(
                    &mut stream,
                    &SocketResponse::new(SocketResponseBody::Ack),
                )?;
            }
            SocketRequestBody::UnitReady { unit } => {
                let Some(current) = session.take() else {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "plan upload not started"),
                    )?;
                    return Ok(());
                };
                if current.unit != unit {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "unit mismatch"),
                    )?;
                    return Ok(());
                }
                if current.received != current.plan_len {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "incomplete plan"),
                    )?;
                    return Ok(());
                }
                let response = process_job(&job_queue, &handle, &current);
                if let SocketResponseBody::Error { code, message } = &response.body {
                    log_unit_error("local", &hex_hash(&current.unit.0), code, message);
                }
                unit_socket_protocol::write_message(&mut stream, &response)?;
                if matches!(response.body, SocketResponseBody::Done { .. }) {
                    // Keep the staging directory until the wrapper acknowledges.
                    session = Some(Session {
                        unit: current.unit,
                        staging_dir: current.staging_dir,
                        plan_path: current.plan_path,
                        plan_hash: current.plan_hash,
                        plan_len: current.plan_len,
                        toolchain_id: current.toolchain_id,
                        target: current.target,
                        plan: current.plan,
                        received: current.received,
                    });
                } else {
                    let _ = fs::remove_dir_all(&current.staging_dir);
                    return Ok(());
                }
            }
            SocketRequestBody::ArtifactFetch {
                unit,
                path,
                offset,
                len,
            } => {
                if let Some(current) = session.as_ref()
                    && current.unit != unit
                {
                    unit_socket_protocol::write_message(
                        &mut stream,
                        &SocketResponse::error("invalid_state", "unit mismatch"),
                    )?;
                    return Ok(());
                }
                match cache.store().read_chunk(&unit, &path, offset, len as usize) {
                    Ok(data) => {
                        unit_socket_protocol::write_message(
                            &mut stream,
                            &SocketResponse::new(SocketResponseBody::ArtifactChunk {
                                unit,
                                path,
                                offset,
                                data,
                            }),
                        )?;
                    }
                    Err(error) => {
                        unit_socket_protocol::write_message(
                            &mut stream,
                            &SocketResponse::error("artifact_error", error.to_string()),
                        )?;
                        return Ok(());
                    }
                }
            }
            SocketRequestBody::ArtifactPut {
                unit,
                path,
                offset,
                done,
                mode,
                data,
            } => {
                let body = match put_artifact(
                    &cache, &workspace, unit, &path, offset, done, mode, &data,
                ) {
                    Ok(()) => SocketResponse::new(SocketResponseBody::Ack),
                    Err(message) => SocketResponse::error("put_error", message),
                };
                unit_socket_protocol::write_message(&mut stream, &body)?;
            }
            SocketRequestBody::Ack { unit } => {
                if let Some(current) = session.take() {
                    if current.unit != unit {
                        unit_socket_protocol::write_message(
                            &mut stream,
                            &SocketResponse::error("invalid_state", "unit mismatch"),
                        )?;
                        return Ok(());
                    }
                    let _ = fs::remove_dir_all(&current.staging_dir);
                }
                unit_socket_protocol::write_message(
                    &mut stream,
                    &SocketResponse::new(SocketResponseBody::Ack),
                )?;
                return Ok(());
            }
        }
    }
}

/// Cap for one uploaded artifact.
const UPLOAD_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// Assemble one uploaded artifact and register it under its producing unit.
fn put_artifact(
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
        .store_file(&unit, path, &staged)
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

fn process_job(
    job_queue: &Arc<JobQueue>,
    handle: &Handle,
    session: &Session,
) -> SocketResponse {
    let job = match UnitJob::from_plan_file(
        &session.plan_path,
        session.unit,
        session.plan_hash,
        session.plan_len,
        session.staging_dir.join("work"),
        session.toolchain_id.clone(),
        session.target.clone(),
    ) {
        Ok(job) => job,
        Err(error) => return SocketResponse::error(error.code, error.message),
    };

    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    job_queue.push_back(QueuedJob {
        job,
        origin: JobOrigin::Local,
        reply: JobReply::Local(reply_tx),
        rustc: None,
    });

    match handle.block_on(reply_rx) {
        Ok(result) => job_result_to_response(result),
        Err(_) => SocketResponse::error("internal", "job scheduler stopped"),
    }
}

fn job_result_to_response(result: Result<JobResult, JobError>) -> SocketResponse {
    match result {
        Ok(result) if result.exit_code != 0 => {
            SocketResponse::new(SocketResponseBody::Failed {
                exit_code: result.exit_code,
                stdout: result.stdout,
                stderr: result.stderr,
            })
        }
        Ok(result) => SocketResponse::new(SocketResponseBody::Done {
            artifacts: result.artifacts,
        }),
        Err(error) => SocketResponse::error(error.code, error.message),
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
    fn artifact_put_registers_artifact_under_its_unit() {
        let root = TempDir::new("upload-store");
        let (cache, workspace) = context(&root);
        let unit = UnitHash(Hash32([7; 32]));
        let data = b"proc macro artifact";

        put_artifact(&cache, &workspace, unit, "libprobe.so", 0, true, 0o755, data).unwrap();

        assert!(cache.store().has(&unit, "libprobe.so"));
        let artifacts = cache.lookup(&unit).unwrap();
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].mode, 0o755);
        assert_eq!(artifacts[0].checksum, hash_bytes(data));
    }

    #[test]
    fn artifact_put_is_assembled_from_chunks() {
        let root = TempDir::new("upload-chunks");
        let (cache, workspace) = context(&root);
        let unit = UnitHash(Hash32([8; 32]));

        put_artifact(&cache, &workspace, unit, "libdemo.rlib", 0, false, 0o644, b"abc")
            .unwrap();
        put_artifact(&cache, &workspace, unit, "libdemo.rlib", 3, true, 0o644, b"def")
            .unwrap();

        let artifacts = cache.lookup(&unit).unwrap();
        assert_eq!(artifacts[0].size, 6);
        assert_eq!(
            cache.store().read_chunk(&unit, "libdemo.rlib", 0, 6).unwrap(),
            b"abcdef"
        );
    }

    #[test]
    fn artifact_put_rejects_unsafe_path() {
        let root = TempDir::new("upload-unsafe");
        let (cache, workspace) = context(&root);

        let error = put_artifact(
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
