//! `nexus-rustc` wrapper: unit socket client and rustc fallback.

use std::collections::HashMap;
use std::env;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use nexuscompile::compile::plan::{InputRoots, build_plan, encode_plan};
use nexuscompile::compile::dep_info;
use nexuscompile::compile::hash::hash_bytes;
use nexuscompile::compile::unit::{Unit, collect_unit, unit_target};
use nexuscompile::compile::{ReviewError, review_invocation};
use nexuscompile::compile_protocol::{ArtifactRef, Hash32, UnitHash};
use nexuscompile::unit_socket_protocol::{
    UNIT_SOCKET_PROTOCOL_VERSION, SocketRequest, SocketRequestBody, SocketResponse,
    SocketResponseBody, PLAN_CHUNK_SIZE,
};
use nexuscompile::unit_socket_protocol::{read_message, write_message};
use nexuscompile::paths;
use nexuscompile::util::args;
use nexuscompile::util::path::{resolve_path, safe_join};

const SOCKET_TIMEOUT_SECS: u64 = 3600;
const DEBUG_ENV: &str = "NEXUSCOMPILE_WRAPPER_DEBUG";

static STAGING_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
pub enum WrapperError {
    Manifest(String),
    MissingOutDir,
    Io(io::Error),
    Protocol(String),
    Plan(String),
    UnsafePath(PathBuf),
    HashMismatch,
}

impl std::fmt::Display for WrapperError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Manifest(message) => write!(f, "manifest: {message}"),
            Self::MissingOutDir => f.write_str("missing --out-dir"),
            Self::Io(error) => write!(f, "io: {error}"),
            Self::Protocol(message) => write!(f, "protocol: {message}"),
            Self::Plan(message) => write!(f, "plan: {message}"),
            Self::UnsafePath(path) => write!(f, "unsafe output path: {}", path.display()),
            Self::HashMismatch => f.write_str("output hash mismatch"),
        }
    }
}

impl std::error::Error for WrapperError {}

impl From<io::Error> for WrapperError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

#[derive(Debug)]
pub struct RustcOutcome {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl RustcOutcome {
    fn success() -> Self {
        Self {
            exit_code: 0,
            stdout: Vec::new(),
            stderr: Vec::new(),
        }
    }
}

struct Invocation {
    rustc: std::ffi::OsString,
    args: Vec<String>,
    env: HashMap<String, String>,
}

impl Invocation {
    fn from_env() -> Self {
        let mut raw_args = env::args_os().skip(1);
        let rustc = raw_args.next().unwrap_or_else(|| "rustc".into());
        let args = raw_args
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        let mut env: HashMap<String, String> = env::vars().collect();
        // Cargo's jobserver fds are not inherited by the backend. The digest
        // ignores CARGO_MAKEFLAGS, and the fallback path keeps the real
        // process environment unchanged.
        env.remove("CARGO_MAKEFLAGS");
        Self { rustc, args, env }
    }
}

fn main() {
    run();
}

/// Run the wrapper. Always exits or replaces the process with rustc.
pub fn run() -> ! {
    let invocation = Invocation::from_env();
    let incremental = invocation.env.get("CARGO_INCREMENTAL").map(String::as_str);

    // Only types the uploader caches are worth a lookup: lib, rlib, proc-macro.
    let manifest = if artifact_target(&invocation.args).is_some() {
        current_manifest(&invocation)
    } else {
        None
    };
    let mut unit = None;
    if let Some(manifest) = &manifest
        && let Ok(hash) = manifest.hash()
    {
        unit = Some(UnitHash(hash));
        if let Some(outcome) = cached_outcome(&invocation, manifest) {
            replay(outcome);
        }
    }

    if let Err(error) = review_invocation(&invocation.args, incremental) {
        log_fallback(&invocation.args, &format!("unsupported: {}", error.message));
        debug_review(&error);
    } else {
        match try_remote(&invocation, manifest) {
            Ok(outcome) => replay(outcome),
            Err(error) => {
                log_fallback(&invocation.args, &error.to_string());
                debug(&error);
            }
        }
    }
    run_rustc(&invocation, unit);
}

/// Recompute the manifest once. `None` means the cache cannot be consulted.
fn current_manifest(invocation: &Invocation) -> Option<Unit> {
    let cwd = env::current_dir().ok()?;
    collect_unit(
        &cwd,
        Path::new(&invocation.rustc),
        &invocation.args,
        &invocation.env,
    )
    .ok()
}

/// Serve this invocation from the unit cache when the unit is already finished.
///
/// This deliberately does not consult `review_invocation`: artifacts uploaded
/// by the fallback path (proc macros) are only reachable from here.
fn cached_outcome(invocation: &Invocation, manifest: &Unit) -> Option<RustcOutcome> {
    let cwd = env::current_dir().ok()?;
    let out_dir = args::value(&invocation.args, "--out-dir")
        .map(|value| resolve_path(&cwd, &value))?;
    let unit = UnitHash(manifest.hash().ok()?);
    let mut client = UnitSocketClient::connect(
        &paths::unit_socket_path(),
        Duration::from_secs(SOCKET_TIMEOUT_SECS),
    )
    .ok()?;
    let SocketResponseBody::Hit { artifacts } = client.lookup(unit).ok()? else {
        return None;
    };
    deliver_artifacts(&mut client, unit, &artifacts, &out_dir, invocation, manifest).ok()?;
    Some(RustcOutcome::success())
}

/// Record why this invocation fell back to the real rustc.
fn log_fallback(args: &[String], reason: &str) {
    let Some(path) = env::var_os("NEXUSCOMPILE_SCAN_LOG") else {
        return;
    };
    let crate_name = args::value(args, "--crate-name").unwrap_or_default();
    let line = format!("fallback crate={crate_name} reason={reason}\n");
    if let Ok(mut file) = fs::OpenOptions::new().create(true).append(true).open(path) {
        let _ = file.write_all(line.as_bytes());
    }
}

fn try_remote(
    invocation: &Invocation,
    manifest: Option<Unit>,
) -> Result<RustcOutcome, WrapperError> {
    let cwd = env::current_dir()?;
    let mut client = UnitSocketClient::connect(
        &paths::unit_socket_path(),
        Duration::from_secs(SOCKET_TIMEOUT_SECS),
    )?;
    wait_for_extern_siblings(&cwd, &invocation.args);
    let manifest = match manifest {
        Some(manifest) => manifest,
        None => collect_unit(
            &cwd,
            Path::new(&invocation.rustc),
            &invocation.args,
            &invocation.env,
        )
        .map_err(|error| WrapperError::Manifest(error.to_string()))?,
    };
    let unit = UnitHash(
        manifest
            .hash()
            .map_err(|error| WrapperError::Manifest(error.to_string()))?,
    );
    let out_dir = args::value(&invocation.args, "--out-dir")
        .map(|value| resolve_path(&cwd, &value))
        .ok_or(WrapperError::MissingOutDir)?;

    match client.lookup(unit)? {
        SocketResponseBody::Hit { artifacts } => {
            deliver_artifacts(&mut client, unit, &artifacts, &out_dir, invocation, &manifest)?;
            Ok(RustcOutcome::success())
        }
        SocketResponseBody::Miss => {
            let plan = build_plan(&cwd, &invocation.args, &invocation.env, &manifest)
                .map_err(WrapperError::Plan)?;
            let plan_bytes = encode_plan(&plan).map_err(WrapperError::Plan)?;
            let plan_hash = hash_bytes(&plan_bytes);
            client.start(
                unit,
                plan_hash,
                plan_bytes.len() as u64,
                manifest.toolchain_id.clone(),
                unit_target(&invocation.args, &invocation.env),
            )?;
            client.put_plan(unit, &plan_bytes)?;

            match client.ready(unit)? {
                SocketResponseBody::Done { artifacts } => {
                    deliver_artifacts(
                        &mut client,
                        unit,
                        &artifacts,
                        &out_dir,
                        invocation,
                        &manifest,
                    )?;
                    Ok(RustcOutcome::success())
                }
                SocketResponseBody::Failed {
                    exit_code,
                    stdout,
                    stderr,
                } => Ok(RustcOutcome {
                    exit_code,
                    stdout,
                    stderr,
                }),
                other => Err(WrapperError::Protocol(format!(
                    "unexpected ready response: {other:?}"
                ))),
            }
        }
        other => Err(WrapperError::Protocol(format!(
            "unexpected probe response: {other:?}"
        ))),
    }
}

const EXTERN_WAIT: Duration = Duration::from_millis(500);
const EXTERN_POLL: Duration = Duration::from_millis(10);

/// Pairs of `(primary, sibling)` artifacts referenced by `--extern` flags.
fn extern_sibling_pairs(cwd: &Path, args: &[String]) -> Vec<(PathBuf, PathBuf)> {
    let mut pairs = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let value = if args[index] == "--extern" {
            index += 1;
            args.get(index).map(String::as_str)
        } else {
            args[index].strip_prefix("--extern=")
        };
        if let Some(value) = value
            && let Some((_, path)) = value.split_once('=')
        {
            let path = resolve_path(cwd, path);
            let sibling = match path.extension().and_then(|ext| ext.to_str()) {
                Some("rmeta") => Some(path.with_extension("rlib")),
                Some("rlib") => Some(path.with_extension("rmeta")),
                _ => None,
            };
            if let Some(sibling) = sibling {
                pairs.push((path, sibling));
            }
        }
        index += 1;
    }
    pairs
}

/// Give a dependency a short grace period to finish writing its sibling
/// artifact, so a unit is never uploaded with half of a crate's outputs.
fn wait_for_extern_siblings(cwd: &Path, args: &[String]) {
    let pending: Vec<PathBuf> = extern_sibling_pairs(cwd, args)
        .into_iter()
        .filter(|(primary, sibling)| primary.is_file() && !sibling.exists())
        .map(|(_, sibling)| sibling)
        .collect();
    if pending.is_empty() {
        return;
    }
    let deadline = Instant::now() + EXTERN_WAIT;
    while Instant::now() < deadline {
        if pending.iter().all(|sibling| sibling.exists()) {
            return;
        }
        thread::sleep(EXTERN_POLL);
    }
}

struct UnitSocketClient<S> {
    stream: S,
}

impl UnitSocketClient<UnixStream> {
    fn connect(path: &Path, timeout: Duration) -> Result<Self, WrapperError> {
        let stream = UnixStream::connect(path)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        Ok(Self { stream })
    }
}

impl<S: Read + Write> UnitSocketClient<S> {
    fn request(
        &mut self,
        body: SocketRequestBody,
    ) -> Result<SocketResponseBody, WrapperError> {
        write_message(&mut self.stream, &SocketRequest::new(body))?;
        let response: SocketResponse = read_message(&mut self.stream)?;
        if response.v != UNIT_SOCKET_PROTOCOL_VERSION {
            return Err(WrapperError::Protocol(format!(
                "protocol version {}",
                response.v
            )));
        }
        match response.body {
            SocketResponseBody::Error { code, message } => {
                Err(WrapperError::Protocol(format!("{code}: {message}")))
            }
            body => Ok(body),
        }
    }

    fn lookup(&mut self, unit: UnitHash) -> Result<SocketResponseBody, WrapperError> {
        self.request(SocketRequestBody::UnitLookup { unit })
    }

    fn start(
        &mut self,
        unit: UnitHash,
        plan_hash: Hash32,
        plan_len: u64,
        toolchain_id: String,
        target: String,
    ) -> Result<(), WrapperError> {
        self.expect_ack(SocketRequestBody::PlanStart {
            unit,
            plan_hash,
            plan_len,
            toolchain_id,
            target,
        })
    }

    fn put_plan(&mut self, unit: UnitHash, plan: &[u8]) -> Result<(), WrapperError> {
        let mut offset = 0;
        while offset < plan.len() {
            let end = (offset + PLAN_CHUNK_SIZE).min(plan.len());
            self.expect_ack(SocketRequestBody::PlanChunk {
                unit,
                offset: offset as u64,
                data: plan[offset..end].to_vec(),
            })?;
            offset = end;
        }
        Ok(())
    }

    fn ready(&mut self, unit: UnitHash) -> Result<SocketResponseBody, WrapperError> {
        self.request(SocketRequestBody::UnitReady { unit })
    }

    fn ack(&mut self, unit: UnitHash) -> Result<(), WrapperError> {
        self.expect_ack(SocketRequestBody::Ack { unit })
    }

    fn expect_ack(&mut self, body: SocketRequestBody) -> Result<(), WrapperError> {
        match self.request(body)? {
            SocketResponseBody::Ack => Ok(()),
            other => Err(WrapperError::Protocol(format!(
                "expected ack, got {other:?}"
            ))),
        }
    }

    fn fetch_artifacts(
        &mut self,
        unit: UnitHash,
        artifacts: &[ArtifactRef],
        out_dir: &Path,
    ) -> Result<(), WrapperError> {
        let mut stager = ArtifactStager::new(out_dir, unit)?;
        for artifact in artifacts {
            // dep-info is rebuilt locally from this machine's paths.
            if artifact.path.ends_with(".d") {
                continue;
            }
            let data = self.fetch_artifact(unit, artifact)?;
            stager.stage(artifact, data)?;
        }
        stager.commit(unit)
    }

    fn fetch_artifact(
        &mut self,
        unit: UnitHash,
        artifact: &ArtifactRef,
    ) -> Result<Vec<u8>, WrapperError> {
        let mut data = Vec::with_capacity(artifact.size.min(usize::MAX as u64) as usize);
        let mut offset = 0u64;
        while offset < artifact.size {
            let len = ((artifact.size - offset).min(PLAN_CHUNK_SIZE as u64)) as u32;
            match self.request(SocketRequestBody::ArtifactFetch {
                unit,
                path: artifact.path.clone(),
                offset,
                len,
            })? {
                SocketResponseBody::ArtifactChunk {
                    data: chunk,
                    offset: chunk_offset,
                    ..
                } if chunk_offset == offset && !chunk.is_empty() => {
                    data.extend_from_slice(&chunk);
                    offset += chunk.len() as u64;
                }
                other => {
                    return Err(WrapperError::Protocol(format!(
                        "unexpected output response: {other:?}"
                    )));
                }
            }
        }
        if data.len() as u64 != artifact.size {
            return Err(WrapperError::Protocol("artifact size mismatch".into()));
        }
        if hash_bytes(&data) != artifact.checksum {
            return Err(WrapperError::HashMismatch);
        }
        Ok(data)
    }
}

/// Hand cached artifacts to `out_dir`, then rebuild the dep-info locally.
fn deliver_artifacts(
    client: &mut UnitSocketClient<UnixStream>,
    unit: UnitHash,
    artifacts: &[ArtifactRef],
    out_dir: &Path,
    invocation: &Invocation,
    manifest: &Unit,
) -> Result<(), WrapperError> {
    client.fetch_artifacts(unit, artifacts, out_dir)?;
    let _ = client.ack(unit);
    if let Err(error) = write_dep_info(invocation, manifest, out_dir) {
        eprintln!("nexus-rustc: dep-info: {error}");
    }
    Ok(())
}

/// Write `<out-dir>/<crate><suffix>.d` with this machine's paths.
fn write_dep_info(
    invocation: &Invocation,
    manifest: &Unit,
    out_dir: &Path,
) -> Result<(), String> {
    let emit = args::value(&invocation.args, "--emit").unwrap_or_default();
    if !emit.split(',').any(|kind| kind.trim() == "dep-info") {
        return Ok(());
    }
    let crate_name = args::value(&invocation.args, "--crate-name")
        .ok_or_else(|| "missing --crate-name".to_string())?;
    let suffix = extra_filename(&invocation.args).unwrap_or_default();
    let proc_macro = args::value(&invocation.args, "--crate-type")
        .map(|value| value.split(',').any(|kind| kind.trim() == "proc-macro"))
        .unwrap_or(false);
    let cwd = env::current_dir().map_err(|error| error.to_string())?;
    let roots = InputRoots::discover(&cwd, &invocation.args, &invocation.env)?;
    let bytes = dep_info::render(&roots, manifest, &crate_name, &suffix, out_dir, proc_macro)?;
    fs::write(out_dir.join(format!("{crate_name}{suffix}.d")), bytes)
        .map_err(|error| error.to_string())
}

struct ArtifactStager {
    out_dir: PathBuf,
    temp_dir: PathBuf,
    files: Vec<(PathBuf, PathBuf)>,
}

impl ArtifactStager {
    fn new(out_dir: &Path, unit: UnitHash) -> Result<Self, WrapperError> {
        let counter = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temp_dir = out_dir.join(format!(
            ".nexuscompile-{}-{}-{counter}",
            std::process::id(),
            unit.0.0[0]
        ));
        fs::create_dir_all(&temp_dir)?;
        Ok(Self {
            out_dir: out_dir.to_path_buf(),
            temp_dir,
            files: Vec::new(),
        })
    }

    fn stage(&mut self, artifact: &ArtifactRef, data: Vec<u8>) -> Result<(), WrapperError> {
        let target = safe_join(&self.out_dir, &artifact.path)
            .ok_or_else(|| WrapperError::UnsafePath(self.out_dir.join(&artifact.path)))?;
        let staged = self.temp_dir.join(format!("{:04}", self.files.len()));
        fs::write(&staged, &data)?;
        fs::set_permissions(&staged, fs::Permissions::from_mode(artifact.mode))?;
        self.files.push((staged, target));
        Ok(())
    }

    fn commit(self, unit: UnitHash) -> Result<(), WrapperError> {
        for (staged, target) in &self.files {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::rename(staged, target)?;
            write_marker(target, unit)?;
        }
        Ok(())
    }
}

/// Record the producing unit next to a materialized artifact.
fn write_marker(target: &Path, unit: UnitHash) -> Result<(), WrapperError> {
    let marker_path = PathBuf::from(format!("{}.nexus", target.display()));
    let mut text = String::with_capacity(64);
    for byte in unit.0.0 {
        text.push_str(&format!("{byte:02x}"));
    }
    fs::write(marker_path, text)?;
    Ok(())
}

impl Drop for ArtifactStager {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.temp_dir);
    }
}

fn replay(outcome: RustcOutcome) -> ! {
    let _ = io::stdout().write_all(&outcome.stdout);
    let _ = io::stdout().flush();
    let _ = io::stderr().write_all(&outcome.stderr);
    let _ = io::stderr().flush();
    std::process::exit(outcome.exit_code);
}

fn debug(error: &WrapperError) {
    if env::var_os(DEBUG_ENV).is_some() {
        eprintln!("nexus-rustc: {error}");
    }
}

fn debug_review(error: &ReviewError) {
    if env::var_os(DEBUG_ENV).is_some() {
        eprintln!(
            "nexus-rustc: unsupported: {}: {}",
            error.code, error.message
        );
    }
}

/// Run rustc as a child, upload the artifacts it wrote, then exit with its
/// status. Signals reach both processes through the shared process group.
fn run_rustc(invocation: &Invocation, unit: Option<UnitHash>) -> ! {
    let started = SystemTime::now();
    let status = match Command::new(&invocation.rustc)
        .args(&invocation.args)
        .status()
    {
        Ok(status) => status,
        Err(error) => {
            eprintln!("nexus-rustc: failed to spawn rustc: {error}");
            std::process::exit(127);
        }
    };
    if status.success() {
        put_unit_artifacts(invocation, started, unit);
    }
    std::process::exit(status.code().unwrap_or(1));
}

struct ArtifactTarget {
    out_dir: PathBuf,
    prefix: String,
}

/// The artifacts of this invocation that can be inputs elsewhere.
fn artifact_target(args: &[String]) -> Option<ArtifactTarget> {
    let crate_type = args::value(args, "--crate-type")?;
    let recyclable = crate_type
        .split(',')
        .map(str::trim)
        .any(|kind| matches!(kind, "lib" | "rlib" | "proc-macro"));
    if !recyclable {
        return None;
    }
    let name = args::value(args, "--crate-name")?;
    let out_dir = PathBuf::from(args::value(args, "--out-dir")?);
    let out_dir = if out_dir.is_absolute() {
        out_dir
    } else {
        env::current_dir().unwrap_or_default().join(out_dir)
    };
    let prefix = match extra_filename(args) {
        Some(suffix) => format!("lib{name}{suffix}"),
        None => format!("lib{name}-"),
    };
    Some(ArtifactTarget { out_dir, prefix })
}

fn extra_filename(args: &[String]) -> Option<String> {
    let mut index = 0;
    while index < args.len() {
        let value = if args[index] == "-C" {
            index += 1;
            args.get(index).map(String::as_str)
        } else {
            args[index].strip_prefix("-C")
        };
        if let Some(value) = value
            && let Some(suffix) = value.strip_prefix("extra-filename=")
        {
            return Some(suffix.to_string());
        }
        index += 1;
    }
    None
}

/// Files this invocation wrote that are inputs of other units.
fn harvest_artifacts(out_dir: &Path, prefix: &str, since: SystemTime) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(out_dir) else {
        return Vec::new();
    };
    let mut files = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !name.starts_with(prefix) {
            continue;
        }
        let Some(extension) = path.extension().and_then(|value| value.to_str()) else {
            continue;
        };
        if !matches!(extension, "rlib" | "rmeta" | "so") {
            continue;
        }
        let Ok(modified) = entry.metadata().and_then(|meta| meta.modified()) else {
            continue;
        };
        if modified < since {
            continue;
        }
        files.push(path);
    }
    files.sort();
    files
}

/// Move this invocation's artifacts into the local cache, then mark them with
/// the unit that produced them.
fn put_unit_artifacts(invocation: &Invocation, started: SystemTime, unit: Option<UnitHash>) {
    let Some(target) = artifact_target(&invocation.args) else {
        return;
    };
    let files = harvest_artifacts(&target.out_dir, &target.prefix, started);
    if files.is_empty() {
        return;
    }
    let Ok(mut client) =
        UnitSocketClient::connect(&paths::unit_socket_path(), Duration::from_secs(30))
    else {
        return;
    };
    let Some(unit) = unit.or_else(|| current_unit(invocation)) else {
        return;
    };
    for file in files {
        let Ok(data) = fs::read(&file) else {
            continue;
        };
        let Some(name) = file
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
        else {
            continue;
        };
        let mode = fs::metadata(&file)
            .map(|meta| meta.permissions().mode() & 0o777)
            .unwrap_or(0o644);
        if put_artifact(&mut client, unit, &name, mode, &data).is_ok() {
            let _ = write_marker(&file, unit);
        }
    }
}

/// Recompute this invocation's unit hash when the remote path did not get far
/// enough to produce one.
fn current_unit(invocation: &Invocation) -> Option<UnitHash> {
    let cwd = env::current_dir().ok()?;
    let manifest = collect_unit(
        &cwd,
        Path::new(&invocation.rustc),
        &invocation.args,
        &invocation.env,
    )
    .ok()?;
    manifest.hash().ok().map(UnitHash)
}

fn put_artifact(
    client: &mut UnitSocketClient<UnixStream>,
    unit: UnitHash,
    path: &str,
    mode: u32,
    data: &[u8],
) -> Result<(), WrapperError> {
    let mut offset = 0;
    loop {
        let end = (offset + PLAN_CHUNK_SIZE).min(data.len());
        let done = end == data.len();
        client.request(SocketRequestBody::ArtifactPut {
            unit,
            path: path.to_string(),
            offset: offset as u64,
            done,
            mode,
            data: data[offset..end].to_vec(),
        })?;
        offset = end;
        if done {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ops::Deref;
    use std::thread;

    static TEST_DIR_ID: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            let id = TEST_DIR_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("nexuscompile-{tag}-{}-{id}", std::process::id()));
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Deref for TempDir {
        type Target = Path;

        fn deref(&self) -> &Self::Target {
            &self.path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn output(path: &str, data: &[u8], mode: u32) -> ArtifactRef {
        ArtifactRef {
            path: path.into(),
            size: data.len() as u64,
            mode,
            checksum: hash_bytes(data),
        }
    }

    fn serve_hit(
        mut server: UnixStream,
        output: ArtifactRef,
        data: Vec<u8>,
        expect_ack: bool,
    ) -> thread::JoinHandle<()> {
        thread::spawn(move || {
            let request: SocketRequest = read_message(&mut server).unwrap();
            assert!(matches!(request.body, SocketRequestBody::ArtifactFetch { .. }));
            write_message(
                &mut server,
                &SocketResponse::new(SocketResponseBody::ArtifactChunk {
                    unit: UnitHash(Hash32([1; 32])),
                    path: output.path.clone(),
                    offset: 0,
                    data,
                }),
            )
            .unwrap();

            if expect_ack {
                let request: SocketRequest = read_message(&mut server).unwrap();
                assert!(matches!(request.body, SocketRequestBody::Ack { .. }));
                write_message(
                    &mut server,
                    &SocketResponse::new(SocketResponseBody::Ack),
                )
                .unwrap();
            }
        })
    }

    #[test]
    fn unit_client_fetches_and_commits_artifacts() {
        let dir = TempDir::new("wrapper-hit");
        let data = b"rlib bytes".to_vec();
        let output = output("libdemo.rlib", &data, 0o644);
        let (client, server) = UnixStream::pair().unwrap();
        let server = serve_hit(server, output.clone(), data.clone(), true);

        let mut client = UnitSocketClient { stream: client };
        client
            .fetch_artifacts(UnitHash(Hash32([1; 32])), &[output], &dir)
            .unwrap();
        client.ack(UnitHash(Hash32([1; 32]))).unwrap();
        server.join().unwrap();

        assert_eq!(fs::read(dir.join("libdemo.rlib")).unwrap(), data);
    }

    #[test]
    fn unit_client_rejects_unsafe_path_without_partial_commit() {
        let dir = TempDir::new("wrapper-unsafe");
        let data = b"rlib bytes".to_vec();
        let output = output("../escape", &data, 0o644);
        let (client, server) = UnixStream::pair().unwrap();
        let server = serve_hit(server, output.clone(), data, false);

        let mut client = UnitSocketClient { stream: client };
        let error = client
            .fetch_artifacts(UnitHash(Hash32([2; 32])), &[output], &dir)
            .unwrap_err();
        server.join().unwrap();

        assert!(matches!(error, WrapperError::UnsafePath(_)));
        assert!(!dir.join("escape").exists());
    }

    #[test]
    fn unit_client_rejects_checksum_mismatch() {
        let dir = TempDir::new("wrapper-hash");
        let data = b"rlib bytes".to_vec();
        let output = output("libdemo.rlib", &data, 0o644);
        let (client, server) = UnixStream::pair().unwrap();
        let server = serve_hit(server, output.clone(), vec![b'x'; data.len()], false);

        let mut client = UnitSocketClient { stream: client };
        let error = client
            .fetch_artifacts(UnitHash(Hash32([3; 32])), &[output], &dir)
            .unwrap_err();
        server.join().unwrap();

        assert!(matches!(error, WrapperError::HashMismatch));
    }

    #[test]
    fn unit_client_put_plan_sends_start_and_chunks() {
        let (client, mut server) = UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let request: SocketRequest = read_message(&mut server).unwrap();
            assert!(matches!(request.body, SocketRequestBody::PlanStart { .. }));
            write_message(
                &mut server,
                &SocketResponse::new(SocketResponseBody::Ack),
            )
            .unwrap();

            let request: SocketRequest = read_message(&mut server).unwrap();
            assert!(matches!(request.body, SocketRequestBody::PlanChunk { .. }));
            write_message(
                &mut server,
                &SocketResponse::new(SocketResponseBody::Ack),
            )
            .unwrap();
        });

        let mut client = UnitSocketClient { stream: client };
        client
            .start(
                UnitHash(Hash32([4; 32])),
                Hash32([5; 32]),
                3,
                "toolchain".into(),
                String::new(),
            )
            .unwrap();
        client.put_plan(UnitHash(Hash32([4; 32])), b"abc").unwrap();
        server.join().unwrap();
    }

    #[test]
    fn unit_client_lookup_reports_protocol_error() {
        let (client, mut server) = UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let request: SocketRequest = read_message(&mut server).unwrap();
            assert!(matches!(request.body, SocketRequestBody::UnitLookup { .. }));
            write_message(
                &mut server,
                &SocketResponse::error("unavailable", "offline"),
            )
            .unwrap();
        });

        let mut client = UnitSocketClient { stream: client };
        let error = client.lookup(UnitHash(Hash32([7; 32]))).unwrap_err();
        server.join().unwrap();
        assert!(matches!(error, WrapperError::Protocol(_)));
    }

    #[test]
    fn staging_directories_are_unique() {
        let dir = TempDir::new("wrapper-stage");
        let first = ArtifactStager::new(&dir, UnitHash(Hash32([6; 32]))).unwrap();
        let second = ArtifactStager::new(&dir, UnitHash(Hash32([6; 32]))).unwrap();
        assert_ne!(first.temp_dir, second.temp_dir);
    }

    #[test]
    fn committed_output_records_its_unit() {
        let dir = TempDir::new("wrapper-identity");
        let unit = UnitHash(Hash32([7; 32]));
        let mut stager = ArtifactStager::new(&dir, unit).unwrap();
        let output = ArtifactRef {
            path: "libdemo.rlib".into(),
            size: 3,
            mode: 0o644,
            checksum: Hash32([1; 32]),
        };
        stager.stage(&output, b"abc".to_vec()).unwrap();
        stager.commit(unit).unwrap();

        let text = fs::read_to_string(dir.join("libdemo.rlib.nexus")).unwrap();
        assert_eq!(text, "07".repeat(32));
    }

    #[test]
    fn extern_pairs_cover_both_argument_forms() {
        let args = vec![
            "--extern".into(),
            "a=/tmp/liba.rlib".into(),
            "--extern=b=/tmp/libb.rmeta".into(),
            "--extern".into(),
            "c=/tmp/libc.d".into(),
        ];
        let pairs = extern_sibling_pairs(Path::new("/tmp"), &args);
        assert_eq!(pairs.len(), 2);
        assert_eq!(pairs[0].0, PathBuf::from("/tmp/liba.rlib"));
        assert_eq!(pairs[0].1, PathBuf::from("/tmp/liba.rmeta"));
        assert_eq!(pairs[1].0, PathBuf::from("/tmp/libb.rmeta"));
        assert_eq!(pairs[1].1, PathBuf::from("/tmp/libb.rlib"));
    }

    #[test]
    fn harvest_picks_matching_artifacts() {
        let dir = TempDir::new("harvest_artifacts-match");
        fs::write(dir.join("libdemo-abc.d"), "dep").unwrap();
        fs::write(dir.join("libdemo-abc-old.rlib"), "old").unwrap();
        thread::sleep(Duration::from_millis(20));
        let since = SystemTime::now();
        thread::sleep(Duration::from_millis(20));
        fs::write(dir.join("libdemo-abc.rlib"), "rlib").unwrap();
        fs::write(dir.join("libdemo-abc.rmeta"), "rmeta").unwrap();

        let files = harvest_artifacts(&dir, "libdemo-abc", since);
        let names: Vec<String> = files
            .iter()
            .filter_map(|path| path.file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["libdemo-abc.rlib", "libdemo-abc.rmeta"]);
    }

    #[test]
    fn harvest_ignores_foreign_prefix() {
        let dir = TempDir::new("harvest_artifacts-prefix");
        let since = SystemTime::now();
        thread::sleep(Duration::from_millis(20));
        fs::write(dir.join("libother-abc.rlib"), "other").unwrap();
        fs::write(dir.join("libdemo-abc.rlib"), "mine").unwrap();

        let files = harvest_artifacts(&dir, "libdemo-abc", since);
        assert_eq!(files.len(), 1);
        assert_eq!(
            files[0].file_name().unwrap().to_string_lossy(),
            "libdemo-abc.rlib"
        );
    }

    #[test]
    fn wait_returns_immediately_without_pending_siblings() {
        let args = vec!["--extern".into(), "a=/nonexistent/liba.rlib".into()];
        let started = Instant::now();
        wait_for_extern_siblings(Path::new("/tmp"), &args);
        assert!(started.elapsed() < Duration::from_millis(50));
    }
}
