//! Unit plan: the inputs one unit needs, and how to materialize them.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::compile::hash::{hash_file, hex_hash};
use crate::compile::unit::{InputSource, Unit};
use crate::compile::unit_cache::UnitCache;
use crate::compile::{JobError, JobRequirements, ToolchainRequirement, review_unit};
use crate::compile_protocol::{Hash32, UnitHash};
use crate::log::{LogLevel, LogStruct};
use crate::util::args;
use crate::util::fs::set_mode;
use crate::util::path::{resolve_path, safe_relative};

/// A plan: the unit plus where each input's bytes come from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub unit: Unit,
    pub sources: Vec<Source>,
}

/// Where one input's bytes come from. `sources[i]` belongs to `unit.inputs[i]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// The bytes travel with the plan (sources, build script output).
    Bytes(#[serde(with = "serde_bytes")] Vec<u8>),
    /// The input is an artifact of another unit. Its name is the last segment
    /// of the matching input path.
    Artifact { unit: UnitHash },
}

pub fn encode_plan(plan: &Plan) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(plan, &mut bytes).map_err(|e| format!("encode unit plan: {e}"))?;
    Ok(bytes)
}

pub fn decode_plan(bytes: &[u8]) -> Result<Plan, String> {
    ciborium::de::from_reader(bytes).map_err(|e| format!("decode unit plan: {e}"))
}

/// Where this machine keeps the files a unit reads.
pub struct InputRoots {
    manifest_dir: PathBuf,
    out_dir: PathBuf,
    cwd: PathBuf,
    externs: HashMap<String, PathBuf>,
    deps: Vec<(String, PathBuf)>,
    source: Option<PathBuf>,
}

impl InputRoots {
    /// Discover the roots used by one rustc invocation.
    pub fn discover(
        cwd: &Path,
        args: &[String],
        env: &HashMap<String, String>,
    ) -> Result<Self, String> {
        let manifest_dir = env
            .get("CARGO_MANIFEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| cwd.to_path_buf());
        let out_dir = env
            .get("OUT_DIR")
            .cloned()
            .or_else(|| args::value(args, "--out-dir"))
            .ok_or_else(|| "missing --out-dir / OUT_DIR".to_string())?;
        let source = args
            .iter()
            .rev()
            .find(|arg| !arg.starts_with('-') && resolve_path(cwd, arg).is_file())
            .map(|arg| resolve_path(cwd, arg));
        Ok(Self {
            manifest_dir,
            out_dir: resolve_path(cwd, &out_dir),
            cwd: cwd.to_path_buf(),
            externs: extern_paths(cwd, args),
            deps: link_paths(cwd, args),
            source,
        })
    }

    /// Map a plan-relative input path to the file on this machine.
    pub fn resolve(&self, path: &str) -> Result<PathBuf, String> {
        if let Some(rest) = path.strip_prefix("pkg/") {
            Ok(self.manifest_dir.join(rest))
        } else if let Some(rest) = path.strip_prefix("out/") {
            Ok(self.out_dir.join(rest))
        } else if let Some(rest) = path.strip_prefix("unit/") {
            Ok(self.cwd.join(rest))
        } else if let Some(rest) = path.strip_prefix("deps/") {
            let (kind, name) = rest
                .split_once('/')
                .ok_or_else(|| format!("invalid dependency path {path}"))?;
            self.deps
                .iter()
                .filter(|(dep_kind, _)| dep_kind == kind)
                .map(|(_, dir)| dir.join(name))
                .find(|candidate| candidate.is_file())
                .ok_or_else(|| format!("missing dependency path {kind}/{name}"))
        } else if let Some(name) = path.strip_prefix("extern/") {
            self.externs
                .values()
                .find(|candidate| {
                    candidate
                        .file_name()
                        .map(|file| file.to_string_lossy() == name)
                        .unwrap_or(false)
                })
                .cloned()
                .ok_or_else(|| format!("missing extern {name}"))
        } else if let Some(name) = path.strip_prefix("source/") {
            self.source
                .as_ref()
                .filter(|candidate| {
                    candidate
                        .file_name()
                        .map(|file| file.to_string_lossy() == name)
                        .unwrap_or(false)
                })
                .cloned()
                .ok_or_else(|| format!("missing source {name}"))
        } else {
            Err(format!("unknown input path {path}"))
        }
    }
}

/// Describe one unit's inputs: where each input's bytes come from.
pub fn build_plan(
    cwd: &Path,
    args: &[String],
    env: &HashMap<String, String>,
    manifest: &Unit,
) -> Result<Plan, String> {
    let roots = InputRoots::discover(cwd, args, env)?;
    let mut sources = Vec::with_capacity(manifest.inputs.len());

    for input in &manifest.inputs {
        // Resolve before the kind match: an artifact input whose file vanished
        // must still fail with "missing extern", as it does today.
        let real = roots.resolve(&input.path)?;

        match &input.source {
            InputSource::Artifact { unit } => {
                sources.push(Source::Artifact { unit: *unit });
                continue;
            }
            InputSource::Bytes { .. } => {}
        }

        let data = fs::read(&real).map_err(|e| format!("read {}: {e}", real.display()))?;
        sources.push(Source::Bytes(data));
    }

    Ok(Plan {
        unit: manifest.clone(),
        sources,
    })
}

/// Materialize a unit plan: sources from the plan, dependency artifacts from
/// the unit store.
pub fn materialize_plan(plan: &Plan, cache: &UnitCache, root: &Path) -> io::Result<()> {
    fs::create_dir_all(root.join("deps/dependency"))?;
    fs::create_dir_all(root.join("deps/native"))?;
    if plan.sources.len() != plan.unit.inputs.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "plan sources do not match inputs",
        ));
    }
    for (input, source) in plan.unit.inputs.iter().zip(&plan.sources) {
        let relative = safe_relative(&input.path)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "unsafe plan path"))?;
        let target = root.join(&relative);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        match source {
            Source::Bytes(data) => {
                fs::write(&target, data)?;
                set_mode(&target, 0o644)?;
            }
            Source::Artifact { unit } => {
                let name = relative
                    .file_name()
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "artifact path has no file name")
                    })?
                    .to_string_lossy()
                    .into_owned();
                let artifacts = cache.lookup(unit).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("unit_missing: {} for {}", hex_hash(&unit.0), input.path),
                    )
                })?;
                let artifact = artifacts
                    .iter()
                    .find(|artifact| artifact.path == name)
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            format!("unit_missing: {} has no {}", hex_hash(&unit.0), name),
                        )
                    })?;
                cache.store().materialize(unit, artifact, &target)?;
            }
        }
    }
    Ok(())
}

/// Rewrite `--extern` paths to the actual file names materialized from a plan.
#[derive(Debug)]
pub struct RustcInvocation {
    pub cwd: PathBuf,
    pub args: Vec<String>,
    pub env: HashMap<String, String>,
    pub out_dir: PathBuf,
}

/// A unit job accepted into the queue but not yet decoded.
#[derive(Debug)]
pub struct UnitJob {
    pub unit: UnitHash,
    pub plan_hash: Hash32,
    pub plan_size: u64,
    pub plan_bytes: Vec<u8>,
    pub work_dir: PathBuf,
    pub requirements: JobRequirements,
}

/// A decoded unit plan, materialized into its work directory.
#[derive(Debug)]
pub struct PreparedJob {
    pub unit: Unit,
    pub invocation: RustcInvocation,
    pub file_count: usize,
}

impl UnitJob {
    pub fn from_plan_file(
        plan_path: &Path,
        unit: UnitHash,
        plan_hash: Hash32,
        plan_len: u64,
        work_dir: PathBuf,
        toolchain_id: String,
        target: String,
    ) -> Result<Self, JobError> {
        let metadata = fs::metadata(plan_path)
            .map_err(|error| JobError::new("plan_error", format!("read unit plan: {error}")))?;
        if metadata.len() != plan_len {
            return Err(JobError::new("plan_error", "plan size mismatch"));
        }
        let (actual_hash, _) = hash_file(plan_path)
            .map_err(|error| JobError::new("plan_error", format!("hash unit plan: {error}")))?;
        if actual_hash != plan_hash {
            return Err(JobError::new("plan_error", "plan hash mismatch"));
        }
        let plan_bytes = fs::read(plan_path)
            .map_err(|error| JobError::new("plan_error", format!("read unit plan: {error}")))?;

        Ok(Self {
            unit,
            plan_hash,
            plan_size: plan_len,
            plan_bytes,
            work_dir,
            requirements: JobRequirements {
                unit,
                plan_hash,
                toolchain: ToolchainRequirement {
                    id: toolchain_id,
                    target,
                },
                slots: 1,
            },
        })
    }

    /// Decode, validate, and materialize the plan. Called once a slot is assigned.
    pub fn prepare(&self, cache: &UnitCache) -> Result<PreparedJob, JobError> {
        let plan = decode_plan(&self.plan_bytes)
            .map_err(|error| JobError::new("plan_error", error))?;
        let digest = plan
            .unit
            .hash()
            .map_err(|error| JobError::new("manifest_error", error.to_string()))?;
        if std::env::var_os("NEXUSCOMPILE_SCAN_LOG").is_some() {
            LogStruct::new(
                LogLevel::Debug,
                "计划",
                format!(
                    "digest={} manifest={}",
                    hex_hash(&digest),
                    serde_json::to_string(&plan.unit).unwrap_or_default()
                ),
            )
            .emit();
        }
        if UnitHash(digest) != self.unit {
            return Err(JobError::new("manifest_error", "manifest digest mismatch"));
        }
        review_unit(
            &plan.unit,
            self.plan_hash,
            &self.requirements.toolchain.target,
        )
        .map_err(|error| JobError::new(error.code, error.message))?;

        let work_out = self.work_dir.join("out");
        let work_extern = self.work_dir.join("extern");
        fs::create_dir_all(&self.work_dir)
            .and_then(|_| materialize_plan(&plan, cache, &self.work_dir))
            .and_then(|_| fs::create_dir_all(&work_out))
            .and_then(|_| fs::create_dir_all(&work_extern))
            .and_then(|_| fs::create_dir_all(self.work_dir.join("target")))
            .map_err(|error| {
                JobError::new("plan_error", format!("materialize plan: {error}"))
            })?;
        let invocation = prepare_invocation(&plan.unit, &self.work_dir)
            .map_err(|error| JobError::new("plan_error", error))?;

        let file_count = plan.sources.len();
        Ok(PreparedJob {
            unit: plan.unit,
            invocation,
            file_count,
        })
    }
}

pub fn prepare_invocation(manifest: &Unit, work: &Path) -> Result<RustcInvocation, String> {
    let work_pkg = work.join("pkg");
    let work_out = work.join("out");
    let work_extern = work.join("extern");
    let candidate = substitute(&manifest.cwd, work);
    let cwd = if (manifest.cwd == "<MANIFEST>"
        || manifest.cwd.starts_with("<MANIFEST>/"))
        && Path::new(&candidate).is_dir()
    {
        PathBuf::from(candidate)
    } else {
        work_pkg.clone()
    };

    let mut args: Vec<String> = manifest
        .args
        .iter()
        .map(|arg| substitute(arg, work))
        .collect();
    normalize_extern_args(&mut args, &work_extern);

    let mut env: HashMap<String, String> = manifest
        .env
        .iter()
        .map(|(key, value)| (key.clone(), substitute(value, work)))
        .collect();
    env.insert("CARGO_MANIFEST_DIR".into(), work_pkg.display().to_string());
    env.insert("OUT_DIR".into(), work_out.display().to_string());
    env.insert("CARGO_TARGET_DIR".into(), work.display().to_string());

    let out_dir = args::value(&args, "--out-dir")
        .map(|value| resolve_path(&cwd, &value))
        .ok_or_else(|| "missing --out-dir".to_string())?;
    if !out_dir.is_dir() {
        return Err(format!("out-dir is missing: {}", out_dir.display()));
    }
    if !cwd.is_dir() {
        return Err(format!("cwd is missing: {}", cwd.display()));
    }
    let mut index = 0;
    while index < args.len() {
        let value = if args[index] == "-L" {
            index += 1;
            args.get(index).map(String::as_str)
        } else {
            args[index].strip_prefix("-L")
        };
        if let Some(value) = value
            && let Some((_, path)) = value.split_once('=')
            && !resolve_path(&cwd, path).is_dir()
        {
            return Err(format!("dependency path is missing: {path}"));
        }
        index += 1;
    }
    if !args
        .iter()
        .rev()
        .any(|arg| !arg.starts_with('-') && resolve_path(&cwd, arg).is_file())
    {
        return Err("source file is missing".into());
    }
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
            && !resolve_path(&cwd, path).is_file()
        {
            return Err(format!("extern file is missing: {path}"));
        }
        index += 1;
    }
    check_link_inputs(manifest, &args, &cwd, work)?;

    Ok(RustcInvocation {
        cwd,
        args,
        env,
        out_dir,
    })
}

/// Every planned `deps/<kind>/<name>` input must be reachable through a
/// matching `-L <kind>=<dir>` argument after substitution.
///
/// `collect_inputs` copies a link directory's artifacts into `deps/<kind>/`
/// and `canonicalize_link_path` rewrites the argument to point there. The two
/// rules live in different modules, so the relation is asserted here: a search
/// path that silently names another directory would otherwise surface only as
/// the linker's "perhaps an -L flag is missing?".
fn check_link_inputs(
    manifest: &Unit,
    args: &[String],
    cwd: &Path,
    work: &Path,
) -> Result<(), String> {
    let mut link_dirs: Vec<(String, PathBuf)> = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let value = if args[index] == "-L" {
            index += 1;
            args.get(index).map(String::as_str)
        } else {
            args[index].strip_prefix("-L")
        };
        if let Some(value) = value {
            let (kind, dir) = value.split_once('=').unwrap_or(("unknown", value));
            link_dirs.push((kind.to_string(), resolve_path(cwd, dir)));
        }
        index += 1;
    }

    for input in &manifest.inputs {
        let Some(rest) = input.path.strip_prefix("deps/") else {
            continue;
        };
        let Some((kind, _)) = rest.split_once('/') else {
            continue;
        };
        let expected = work.join("deps").join(kind);
        if !link_dirs
            .iter()
            .any(|(arg_kind, dir)| arg_kind == kind && *dir == expected)
        {
            return Err(format!(
                "link input {} is unreachable: argv has no -L {kind}={}",
                input.path,
                expected.display()
            ));
        }
    }
    Ok(())
}

pub fn substitute(value: &str, work: &Path) -> String {
    value
        .replace("<MANIFEST>", &work.join("pkg").display().to_string())
        .replace("<OUT>", &work.join("out").display().to_string())
        .replace("<EXTERN>", &work.join("extern").display().to_string())
        .replace("<DEPS>", &work.join("deps").display().to_string())
        .replace("<TARGET>", &work.join("target").display().to_string())
}

pub fn normalize_extern_args(args: &mut [String], extern_dir: &Path) {
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--extern" {
            if let Some(value) = args.get_mut(index + 1) {
                *value = normalize_extern_value(value, extern_dir);
            }
            index += 2;
            continue;
        }
        if let Some(value) = args[index].strip_prefix("--extern=") {
            let normalized = normalize_extern_value(value, extern_dir);
            args[index] = format!("--extern={normalized}");
        }
        index += 1;
    }
}

fn normalize_extern_value(value: &str, extern_dir: &Path) -> String {
    let Some((name, path)) = value.split_once('=') else {
        return value.to_string();
    };
    if Path::new(path).is_file() {
        return value.to_string();
    }
    let Ok(entries) = fs::read_dir(extern_dir) else {
        return value.to_string();
    };
    let mut candidates: Vec<String> = entries
        .flatten()
        .filter_map(|entry| entry.file_name().to_str().map(|name| name.to_string()))
        .filter(|file| {
            file == name
                || file.starts_with(&format!("{name}."))
                || file.starts_with(&format!("{name}-"))
                || file.starts_with(&format!("lib{name}."))
                || file.starts_with(&format!("lib{name}-"))
        })
        .collect();
    candidates.sort();
    if let Some(file) = candidates.first() {
        return format!("{name}={}", extern_dir.join(file).display());
    }

    if let Ok(entries) = fs::read_dir(extern_dir) {
        let listing: Vec<String> = entries
            .flatten()
            .filter_map(|entry| entry.file_name().to_str().map(|name| name.to_string()))
            .collect();
        LogStruct::new(
            LogLevel::Debug,
            "外部依赖缺失",
            format!(
                "value={value} dir={} entries={listing:?}",
                extern_dir.display()
            ),
        )
        .emit();
    }
    value.to_string()
}

fn link_paths(cwd: &Path, args: &[String]) -> Vec<(String, PathBuf)> {
    let mut result = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let value = if args[index] == "-L" {
            index += 1;
            args.get(index).map(String::as_str)
        } else {
            args[index].strip_prefix("-L")
        };
        if let Some(value) = value {
            let (kind, path) = value.split_once('=').unwrap_or(("unknown", value));
            result.push((kind.to_string(), resolve_path(cwd, path)));
        }
        index += 1;
    }
    result
}

fn extern_paths(cwd: &Path, args: &[String]) -> HashMap<String, PathBuf> {
    let mut result = HashMap::new();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg == "--extern" {
            if let Some(value) = args.get(index + 1) {
                add_extern(cwd, value, &mut result);
            }
            index += 2;
            continue;
        }
        if let Some(value) = arg.strip_prefix("--extern=") {
            add_extern(cwd, value, &mut result);
        }
        index += 1;
    }
    result
}

fn add_extern(cwd: &Path, value: &str, result: &mut HashMap<String, PathBuf>) {
    if let Some((name, path)) = value.split_once('=') {
        result.insert(name.to_string(), resolve_path(cwd, path));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::unit::{Input, InputSource};
    use crate::test_support::TempDir;

    fn manifest() -> Unit {
        Unit {
            toolchain_id: "test-toolchain".into(),
            cwd: "<TARGET>/pkg".into(),
            args: vec![
                "--crate-name".into(),
                "demo".into(),
                "--crate-type".into(),
                "lib".into(),
                "--out-dir".into(),
                "<OUT>".into(),
                "--emit=dep-info,metadata,link".into(),
                "src/lib.rs".into(),
            ],
            env: std::collections::BTreeMap::from([("CARGO_INCREMENTAL".into(), "0".into())]),
            inputs: Vec::new(),
        }
    }

    fn plan(path: &str) -> Plan {
        let mut unit = manifest();
        unit.inputs = vec![Input {
            path: path.into(),
            source: InputSource::Bytes {
                digest: Hash32([0; 32]),
            },
        }];
        Plan {
            unit,
            sources: vec![Source::Bytes(b"pub fn f() {}\n".to_vec())],
        }
    }

    fn cache_for(root: &TempDir) -> UnitCache {
        UnitCache::open(root.join("cache"), 64 * 1024 * 1024).unwrap()
    }

    #[test]
    fn plan_round_trip() {
        let plan = plan("pkg/src/lib.rs");
        let bytes = encode_plan(&plan).unwrap();
        assert_eq!(decode_plan(&bytes).unwrap(), plan);
    }

    #[test]
    fn plan_splits_sources_from_artifacts() {
        let root = TempDir::new("plan-split");
        let project = root.join("project");
        let links = root.join("links");
        fs::create_dir_all(project.join("src")).unwrap();
        fs::create_dir_all(&links).unwrap();
        fs::write(project.join("src/lib.rs"), "pub fn f() {}\n").unwrap();
        fs::write(project.join("src/a.rs"), "pub fn a() {}\n").unwrap();
        fs::write(links.join("libdep.rlib"), b"rlib bytes").unwrap();
        fs::write(links.join("libdep.rlib.nexus"), "03".repeat(32)).unwrap();

        let mut unit = manifest();
        unit.inputs = vec![
            Input {
                path: "pkg/src/lib.rs".into(),
                source: InputSource::Bytes {
                    digest: Hash32([0; 32]),
                },
            },
            Input {
                path: "pkg/src/a.rs".into(),
                source: InputSource::Bytes {
                    digest: Hash32([0; 32]),
                },
            },
            Input {
                path: "extern/libdep.rlib".into(),
                source: InputSource::Artifact {
                    unit: UnitHash(Hash32([3; 32])),
                },
            },
        ];
        let env = HashMap::from([
            (
                "CARGO_MANIFEST_DIR".to_string(),
                project.display().to_string(),
            ),
            (
                "OUT_DIR".to_string(),
                project.join("out").display().to_string(),
            ),
        ]);
        let args = vec![
            "--extern".to_string(),
            format!("dep={}", links.join("libdep.rlib").display()),
        ];

        let plan = build_plan(&project, &args, &env, &unit).unwrap();
        assert!(matches!(plan.sources[0], Source::Bytes(_)));
        assert!(matches!(plan.sources[1], Source::Bytes(_)));
        assert_eq!(
            plan.sources[2],
            Source::Artifact {
                unit: UnitHash(Hash32([3; 32]))
            }
        );
    }

    #[test]
    fn materialize_plan_rejects_unsafe_path() {
        let root = TempDir::new("plan-unsafe");
        let work = root.join("work");
        fs::create_dir_all(&work).unwrap();
        let cache = cache_for(&root);

        for path in ["../escape", "/tmp/escape", "a/../../escape"] {
            assert!(
                materialize_plan(&plan(path), &cache, &work).is_err(),
                "case: {path}"
            );
            assert!(!work.join("escape").exists(), "case: {path} escaped");
        }
    }

    #[test]
    fn materialize_plan_copies_unit_artifact() {
        let root = TempDir::new("plan-artifact");
        let work = root.join("work");
        let cache = cache_for(&root);
        let dep = UnitHash(Hash32([7; 32]));
        let stored = cache.store().store_bytes(&dep, "libdep.rlib", b"rlib bytes").unwrap();
        cache
            .store_unit(
                dep,
                vec![crate::compile_protocol::ArtifactRef {
                    path: "libdep.rlib".into(),
                    size: stored.size,
                    mode: 0o644,
                    checksum: stored.checksum,
                }],
            )
            .unwrap();

        let mut plan = plan("pkg/src/lib.rs");
        plan.unit.inputs.push(Input {
            path: "extern/libdep.rlib".into(),
            source: InputSource::Artifact { unit: dep },
        });
        plan.sources.push(Source::Artifact { unit: dep });

        materialize_plan(&plan, &cache, &work).unwrap();
        assert_eq!(
            fs::read(work.join("extern/libdep.rlib")).unwrap(),
            b"rlib bytes"
        );
    }

    #[test]
    fn materialize_plan_reports_missing_unit() {
        let root = TempDir::new("plan-missing");
        let work = root.join("work");
        let cache = cache_for(&root);
        let mut plan = plan("pkg/src/lib.rs");
        plan.unit.inputs.push(Input {
            path: "extern/libdep.rlib".into(),
            source: InputSource::Artifact {
                unit: UnitHash(Hash32([8; 32])),
            },
        });
        plan.sources.push(Source::Artifact {
            unit: UnitHash(Hash32([8; 32])),
        });

        let error = materialize_plan(&plan, &cache, &work).unwrap_err();
        assert!(error.to_string().contains("unit_missing"), "error: {error}");
    }

    #[test]
    fn prepare_invocation_and_substitute() {
        let root = TempDir::new("plan");
        let work = root.join("work");
        fs::create_dir_all(work.join("pkg/src")).unwrap();
        fs::create_dir_all(work.join("out")).unwrap();
        fs::create_dir_all(work.join("extern")).unwrap();
        fs::write(work.join("pkg/src/lib.rs"), "pub fn f() {}\n").unwrap();

        let prepared = prepare_invocation(&manifest(), &work).unwrap();
        assert_eq!(prepared.cwd, work.join("pkg"));
        assert_eq!(prepared.out_dir, work.join("out"));

        assert_eq!(
            substitute("<MANIFEST>/src/lib.rs", &work),
            work.join("pkg/src/lib.rs").display().to_string()
        );
        assert_eq!(
            substitute("--out-dir=<OUT>", &work),
            format!("--out-dir={}", work.join("out").display())
        );
        assert_eq!(
            substitute("<EXTERN>/dep", &work),
            work.join("extern/dep").display().to_string()
        );
        assert_eq!(
            substitute("--target-dir=<TARGET>", &work),
            format!("--target-dir={}", work.join("target").display())
        );
    }

    fn link_sandbox(tag: &str) -> (TempDir, PathBuf) {
        let root = TempDir::new(tag);
        let work = root.join("work");
        for dir in ["pkg/src", "out", "deps/native"] {
            fs::create_dir_all(work.join(dir)).unwrap();
        }
        fs::write(work.join("pkg/src/lib.rs"), "pub fn f() {}\n").unwrap();
        (root, work)
    }

    fn link_manifest(path: &str) -> Unit {
        let mut unit = manifest();
        unit.inputs = vec![Input {
            path: path.into(),
            source: InputSource::Bytes {
                digest: Hash32([0; 32]),
            },
        }];
        unit
    }

    #[test]
    fn link_input_must_be_reachable_from_argv() {
        let (_root, work) = link_sandbox("plan-link-reach");
        let mut unit = link_manifest("deps/native/libcalloca.a");
        unit.args.push("-L".into());
        unit.args.push("native=<DEPS>/native".into());
        assert!(prepare_invocation(&unit, &work).is_ok());

        // The pre-fix mapping: the archive lands in `deps/native`, while the
        // search path names `<OUT>`.
        *unit.args.last_mut().unwrap() = "native=<OUT>".into();
        let error = prepare_invocation(&unit, &work).unwrap_err();
        assert!(error.contains("deps/native/libcalloca.a"), "{error}");
        assert!(error.contains("is unreachable"), "{error}");
    }

    #[test]
    fn link_input_check_accepts_attached_l_form() {
        let (_root, work) = link_sandbox("plan-link-attached");
        let mut unit = link_manifest("deps/native/libcalloca.a");
        unit.args.push("-Lnative=<DEPS>/native".into());
        assert!(prepare_invocation(&unit, &work).is_ok());
    }

    #[test]
    fn unit_job_prepare_rejects_unsupported_invocation() {
        let root = TempDir::new("unit-job-unsupported");
        let mut unit_plan = plan("pkg/src/lib.rs");
        unit_plan.unit.args[3] = "bin".into();
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&unit_plan, &mut bytes).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &bytes).unwrap();
        let unit = UnitHash(unit_plan.unit.hash().unwrap());
        let hash = crate::compile::hash::hash_bytes(&bytes);
        let work = root.join("work");
        let cache = cache_for(&root);

        let job = UnitJob::from_plan_file(
            &plan_path,
            unit,
            hash,
            bytes.len() as u64,
            work.clone(),
            String::new(),
            String::new(),
        )
        .unwrap();
        let error = job.prepare(&cache).unwrap_err();
        assert_eq!(error.code, "unsupported");
        assert!(!work.exists());
    }

    #[test]
    fn unit_job_defers_materialization_until_prepare() {
        let root = TempDir::new("unit-job-defer");
        let plan = plan("pkg/src/lib.rs");
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&plan, &mut bytes).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &bytes).unwrap();
        let unit = UnitHash(plan.unit.hash().unwrap());
        let hash = crate::compile::hash::hash_bytes(&bytes);
        let work = root.join("work");
        let cache = cache_for(&root);

        let job = UnitJob::from_plan_file(
            &plan_path,
            unit,
            hash,
            bytes.len() as u64,
            work.clone(),
            "toolchain".into(),
            String::new(),
        )
        .unwrap();

        assert!(!work.exists(), "绑定入队时不应展开文件");
        let prepared = job.prepare(&cache).unwrap();
        assert!(work.exists(), "分配到 slot 后才展开");
        assert!(prepared.invocation.out_dir.is_dir());
    }

    #[test]
    fn unit_job_validates_plan_identity() {
        let root = TempDir::new("unit-job");
        let plan = plan("pkg/src/lib.rs");
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&plan, &mut bytes).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &bytes).unwrap();
        let unit = UnitHash(plan.unit.hash().unwrap());
        let hash = crate::compile::hash::hash_bytes(&bytes);
        let len = bytes.len() as u64;
        let work = root.join("work");

        let job = UnitJob::from_plan_file(
            &plan_path,
            unit,
            hash,
            len,
            work.clone(),
            String::new(),
            String::new(),
        )
        .unwrap();
        assert_eq!(job.unit, unit);
        assert_eq!(job.plan_bytes, bytes);

        let error = UnitJob::from_plan_file(
            &plan_path,
            unit,
            Hash32([9; 32]),
            len,
            work.clone(),
            String::new(),
            String::new(),
        )
        .unwrap_err();
        assert_eq!(error.code, "plan_error");

        let error = UnitJob::from_plan_file(
            &plan_path,
            unit,
            hash,
            len + 1,
            work,
            String::new(),
            String::new(),
        )
        .unwrap_err();
        assert_eq!(error.code, "plan_error");
    }
}
