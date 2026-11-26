//! Unit plan: the inputs one unit needs, and how to materialize them.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::compile::hash::{hash_file, hex_hash};
use crate::compile::manifest::ActionManifest;
use crate::compile::unit_cache::UnitCache;
use crate::compile::{JobError, JobRequirements, ToolchainRequirement, review_unit};
use crate::compile_protocol::{Hash32, UnitHash};
use crate::log::{LogLevel, LogStruct};
use crate::util::args;
use crate::util::fs::{file_mode, set_mode};
use crate::util::path::{resolve_path, safe_relative};

pub const PLAN_SCHEMA: u16 = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlineFile {
    pub path: String,
    pub mode: u32,
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
}

/// One dependency artifact, addressed by the unit that produced it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitRef {
    /// Producing unit.
    pub unit: UnitHash,
    /// Artifact path inside that unit.
    pub name: String,
    /// Where the artifact is placed in this unit's work directory.
    pub path: String,
    pub mode: u32,
}

/// The inputs of one unit: its own sources inline, its dependency artifacts by
/// producing unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitPlan {
    pub schema: u16,
    pub manifest: ActionManifest,
    pub inline: Vec<InlineFile>,
    pub deps: Vec<UnitRef>,
}

pub fn encode_plan(plan: &UnitPlan) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(plan, &mut bytes).map_err(|e| format!("encode unit plan: {e}"))?;
    Ok(bytes)
}

pub fn decode_plan(bytes: &[u8]) -> Result<UnitPlan, String> {
    let plan: UnitPlan =
        ciborium::de::from_reader(bytes).map_err(|e| format!("decode unit plan: {e}"))?;
    if plan.schema != PLAN_SCHEMA {
        return Err(format!("unsupported unit plan schema {}", plan.schema));
    }
    Ok(plan)
}

/// Describe one unit's inputs: its own sources inline, its dependency
/// artifacts by the unit that produced them.
pub fn build_plan(
    cwd: &Path,
    args: &[String],
    env: &HashMap<String, String>,
    manifest: &ActionManifest,
) -> Result<UnitPlan, String> {
    let manifest_dir = env
        .get("CARGO_MANIFEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| cwd.to_path_buf());
    let out_dir = env
        .get("OUT_DIR")
        .cloned()
        .or_else(|| args::value(args, "--out-dir"))
        .ok_or_else(|| "missing --out-dir / OUT_DIR".to_string())?;
    let out_dir = resolve_path(cwd, &out_dir);

    let externs = extern_paths(cwd, args);
    let deps = link_paths(cwd, args);
    let source = args
        .iter()
        .rev()
        .find(|arg| !arg.starts_with('-') && resolve_path(cwd, arg).is_file())
        .map(|arg| resolve_path(cwd, arg));

    let mut inline = Vec::new();
    let mut referenced = Vec::new();

    for input in &manifest.inputs {
        let real = if let Some(rest) = input.path.strip_prefix("pkg/") {
            manifest_dir.join(rest)
        } else if let Some(rest) = input.path.strip_prefix("out/") {
            out_dir.join(rest)
        } else if let Some(rest) = input.path.strip_prefix("unit/") {
            cwd.join(rest)
        } else if let Some(rest) = input.path.strip_prefix("deps/") {
            let (kind, name) = rest
                .split_once('/')
                .ok_or_else(|| format!("invalid dependency path {}", input.path))?;
            deps.iter()
                .filter(|(dep_kind, _)| dep_kind == kind)
                .map(|(_, path)| path.join(name))
                .find(|path| path.is_file())
                .ok_or_else(|| format!("missing dependency path {kind}/{name}"))?
        } else if let Some(name) = input.path.strip_prefix("extern/") {
            externs
                .get(name)
                .cloned()
                .ok_or_else(|| format!("missing extern {name}"))?
        } else if let Some(name) = input.path.strip_prefix("source/") {
            source
                .as_ref()
                .filter(|path| {
                    path.file_name()
                        .map(|file| file.to_string_lossy() == name)
                        .unwrap_or(false)
                })
                .cloned()
                .ok_or_else(|| format!("missing source {name}"))?
        } else {
            return Err(format!("unknown input path {}", input.path));
        };

        let plan_path = if input.path.starts_with("extern/") {
            real.file_name()
                .map(|name| format!("extern/{}", name.to_string_lossy()))
                .unwrap_or_else(|| input.path.clone())
        } else {
            input.path.clone()
        };
        let mode = file_mode(&real);

        if let Some(unit) = input.unit {
            let name = real
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .ok_or_else(|| format!("missing file name for {}", real.display()))?;
            referenced.push(UnitRef {
                unit,
                name,
                path: plan_path,
                mode,
            });
            continue;
        }

        let data = fs::read(&real).map_err(|e| format!("read {}: {e}", real.display()))?;
        inline.push(InlineFile {
            path: plan_path,
            mode,
            data,
        });
    }

    Ok(UnitPlan {
        schema: PLAN_SCHEMA,
        manifest: manifest.clone(),
        inline,
        deps: referenced,
    })
}

/// Materialize a unit plan: sources from the plan, dependency artifacts from
/// the unit store.
pub fn materialize_plan(plan: &UnitPlan, cache: &UnitCache, root: &Path) -> io::Result<()> {
    fs::create_dir_all(root.join("deps/dependency"))?;
    fs::create_dir_all(root.join("deps/native"))?;
    for file in &plan.inline {
        let relative = safe_relative(&file.path)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "unsafe plan path"))?;
        let target = root.join(relative);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&target, &file.data)?;
        set_mode(&target, file.mode)?;
    }
    for dep in &plan.deps {
        let relative = safe_relative(&dep.path)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "unsafe plan path"))?;
        let target = root.join(relative);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let artifacts = cache.lookup(&dep.unit).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "unit_missing: {} for {}",
                    hex_hash(&dep.unit.0),
                    dep.path
                ),
            )
        })?;
        let artifact = artifacts
            .iter()
            .find(|artifact| artifact.path == dep.name)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "unit_missing: {} has no {}",
                        hex_hash(&dep.unit.0),
                        dep.name
                    ),
                )
            })?;
        cache.store().materialize(&dep.unit, artifact, &target)?;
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
    pub manifest: ActionManifest,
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
            .manifest
            .digest()
            .map_err(|error| JobError::new("manifest_error", error.to_string()))?;
        if std::env::var_os("NEXUSCOMPILE_SCAN_LOG").is_some() {
            LogStruct::new(
                LogLevel::Debug,
                "计划",
                format!(
                    "digest={} manifest={}",
                    hex_hash(&digest),
                    serde_json::to_string(&plan.manifest).unwrap_or_default()
                ),
            )
            .emit();
        }
        if UnitHash(digest) != self.unit {
            return Err(JobError::new("manifest_error", "manifest digest mismatch"));
        }
        review_unit(&plan.manifest, self.plan_hash)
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
        let invocation = prepare_invocation(&plan.manifest, &self.work_dir)
            .map_err(|error| JobError::new("plan_error", error))?;

        let file_count = plan.inline.len() + plan.deps.len();
        Ok(PreparedJob {
            manifest: plan.manifest,
            invocation,
            file_count,
        })
    }
}

pub fn prepare_invocation(manifest: &ActionManifest, work: &Path) -> Result<RustcInvocation, String> {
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

    Ok(RustcInvocation {
        cwd,
        args,
        env,
        out_dir,
    })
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
    use crate::test_support::TempDir;

    fn manifest() -> ActionManifest {
        ActionManifest {
            schema: crate::compile::manifest::MANIFEST_SCHEMA,
            toolchain_id: "test-toolchain".into(),
            target: String::new(),
            profile: String::new(),
            cwd: "<TARGET>/pkg".into(),
            crate_name: "demo".into(),
            crate_type: "lib".into(),
            edition: Some("2021".into()),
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
            outputs: Vec::new(),
            incremental: false,
        }
    }

    fn plan(schema: u16, path: &str) -> UnitPlan {
        UnitPlan {
            schema,
            manifest: manifest(),
            inline: vec![InlineFile {
                path: path.into(),
                mode: 0o644,
                data: b"pub fn f() {}\n".to_vec(),
            }],
            deps: Vec::new(),
        }
    }

    fn cache_for(root: &TempDir) -> UnitCache {
        UnitCache::open(root.join("cache"), 64 * 1024 * 1024).unwrap()
    }

    #[test]
    fn plan_round_trip() {
        let plan = plan(PLAN_SCHEMA, "pkg/src/lib.rs");
        let bytes = encode_plan(&plan).unwrap();
        assert_eq!(decode_plan(&bytes).unwrap(), plan);
    }

    #[test]
    fn plan_rejects_old_schema() {
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&plan(PLAN_SCHEMA - 1, "pkg/src/lib.rs"), &mut bytes).unwrap();
        assert!(decode_plan(&bytes).is_err(), "case: unsupported schema");
    }

    #[test]
    fn plan_splits_sources_from_artifacts() {
        use crate::compile::manifest::UnitInput;

        let root = TempDir::new("plan-split");
        let project = root.join("project");
        let links = root.join("links");
        fs::create_dir_all(project.join("src")).unwrap();
        fs::create_dir_all(&links).unwrap();
        fs::write(project.join("src/lib.rs"), "pub fn f() {}\n").unwrap();
        fs::write(project.join("src/a.rs"), "pub fn a() {}\n").unwrap();
        fs::write(links.join("libdep.rlib"), b"rlib bytes").unwrap();

        let mut manifest = manifest();
        manifest.inputs = vec![
            UnitInput {
                path: "pkg/src/lib.rs".into(),
                unit: None,
                size: 0,
            },
            UnitInput {
                path: "pkg/src/a.rs".into(),
                unit: None,
                size: 0,
            },
            UnitInput {
                path: "deps/dependency/libdep.rlib".into(),
                unit: Some(UnitHash(Hash32([3; 32]))),
                size: 0,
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
            "-L".to_string(),
            format!("dependency={}", links.display()),
        ];

        let unit = build_plan(&project, &args, &env, &manifest).unwrap();
        assert_eq!(unit.inline.len(), 2);
        assert_eq!(unit.deps.len(), 1);
        assert_eq!(unit.deps[0].unit, UnitHash(Hash32([3; 32])));
        assert_eq!(unit.deps[0].name, "libdep.rlib");
        assert_eq!(unit.deps[0].path, "deps/dependency/libdep.rlib");
    }

    #[test]
    fn materialize_plan_rejects_unsafe_path() {
        let root = TempDir::new("plan-unsafe");
        let work = root.join("work");
        fs::create_dir_all(&work).unwrap();
        let cache = cache_for(&root);

        for path in ["../escape", "/tmp/escape", "a/../../escape"] {
            assert!(
                materialize_plan(&plan(PLAN_SCHEMA, path), &cache, &work).is_err(),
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

        let mut unit = plan(PLAN_SCHEMA, "pkg/src/lib.rs");
        unit.deps.push(UnitRef {
            unit: dep,
            name: "libdep.rlib".into(),
            path: "deps/dependency/libdep.rlib".into(),
            mode: 0o644,
        });

        materialize_plan(&unit, &cache, &work).unwrap();
        assert_eq!(
            fs::read(work.join("deps/dependency/libdep.rlib")).unwrap(),
            b"rlib bytes"
        );
    }

    #[test]
    fn materialize_plan_reports_missing_unit() {
        let root = TempDir::new("plan-missing");
        let work = root.join("work");
        let cache = cache_for(&root);
        let mut unit = plan(PLAN_SCHEMA, "pkg/src/lib.rs");
        unit.deps.push(UnitRef {
            unit: UnitHash(Hash32([8; 32])),
            name: "libdep.rlib".into(),
            path: "deps/dependency/libdep.rlib".into(),
            mode: 0o644,
        });

        let error = materialize_plan(&unit, &cache, &work).unwrap_err();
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

    #[test]
    fn unit_job_prepare_rejects_unsupported_invocation() {
        let root = TempDir::new("unit-job-unsupported");
        let mut unit_plan = plan(PLAN_SCHEMA, "pkg/src/lib.rs");
        unit_plan.manifest.args[3] = "bin".into();
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&unit_plan, &mut bytes).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &bytes).unwrap();
        let unit = UnitHash(unit_plan.manifest.digest().unwrap());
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
        let plan = plan(PLAN_SCHEMA, "pkg/src/lib.rs");
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&plan, &mut bytes).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &bytes).unwrap();
        let unit = UnitHash(plan.manifest.digest().unwrap());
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
        let plan = plan(PLAN_SCHEMA, "pkg/src/lib.rs");
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&plan, &mut bytes).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &bytes).unwrap();
        let unit = UnitHash(plan.manifest.digest().unwrap());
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
