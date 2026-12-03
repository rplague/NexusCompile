//! End-to-end tests that do not require a live NexusNet node.

use std::sync::Arc;

use crate::compile_protocol::{AppRequest, AppResponse, PeerId};
use crate::control::new_control_handle;
use crate::test_support::MockControl;

use tokio::sync::{oneshot, watch};
use tokio::time::{Duration, timeout};

#[cfg(test)]
mod local_remote {
    use super::*;
    use std::collections::HashMap;
    use std::fs;
    use std::path::{Path, PathBuf};

    use crate::compile::JobSource;
    use crate::compile::plan::{Source, UnitJob, build_plan, encode_plan};
    use crate::compile::unit_cache::UnitCache;
    use crate::compile::executor;
    use crate::compile::hash::{hash_bytes, hash_file};
    use crate::compile::unit::{collect_unit, unit_target};
    use crate::compile_protocol::{LeaseId, ArtifactRef, UnitHash};
    use crate::config::ServiceConfig;
    use crate::pool::{Consumer, Provider};
    use crate::remote::Coordinator;
    use crate::workspace::Workspace;

    fn project(tag: &str) -> (crate::test_support::TempDir, PathBuf, UnitJob) {
        project_with(tag, "demo")
    }

    fn project_with(tag: &str, name: &str) -> (crate::test_support::TempDir, PathBuf, UnitJob) {
        let root = crate::test_support::TempDir::new(tag);
        let project = root.join("project");
        let out = project.join("out");
        let generated = project.join("generated");
        let cache = root.join("cache");
        fs::create_dir_all(project.join("src")).unwrap();
        fs::create_dir_all(&out).unwrap();
        fs::create_dir_all(&generated).unwrap();
        fs::write(
            project.join("src/lib.rs"),
            format!("pub fn {name}() -> u32 {{ 7 }}\n"),
        )
        .unwrap();

        let args = vec![
            "--crate-name".into(),
            name.into(),
            "--crate-type".into(),
            "lib".into(),
            "--edition".into(),
            "2021".into(),
            "--out-dir".into(),
            out.display().to_string(),
            "--emit=dep-info,metadata,link".into(),
            project.join("src/lib.rs").display().to_string(),
        ];
        let env = HashMap::from([
            ("CARGO_MANIFEST_DIR".into(), project.display().to_string()),
            ("OUT_DIR".into(), generated.display().to_string()),
            ("TARGET".into(), "x86_64-unknown-linux-gnu".into()),
            ("PROFILE".into(), "debug".into()),
            ("CARGO_INCREMENTAL".into(), "0".into()),
        ]);
        let manifest = collect_unit(&project, Path::new("rustc"), &args, &env).unwrap();
        let unit = UnitHash(manifest.hash().unwrap());
        let plan = build_plan(&project, &args, &env, &manifest).unwrap();
        let plan_bytes = encode_plan(&plan).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &plan_bytes).unwrap();
        let plan_hash = hash_bytes(&plan_bytes);
        let (_, plan_len) = hash_file(&plan_path).unwrap();
        let job = UnitJob::from_plan_file(
            &plan_path,
            unit,
            plan_hash,
            plan_len,
            root.join("work"),
            manifest.toolchain_id.clone(),
            unit_target(&args, &env),
        )
        .unwrap();
        (root, cache, job)
    }

    #[test]
    fn local_compile_stores_result() {
        let (_root, cache_dir, job) = project("local");
        let cache = UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap();
        let workspace = Workspace::new(&cache_dir);

        let first =
            executor::execute_job(&job, "rustc", &cache, &workspace, JobSource::Local).unwrap();
        assert_eq!(first.exit_code, 0);
        assert!(!first.cache_hit);
        assert!(job.prepare(&cache).unwrap().invocation.out_dir.join("libdemo.rlib").is_file());
        assert!(cache.lookup(&job.unit).is_some());
    }

    /// Register an externally built artifact as the output of its own unit.
    fn mark_unit(cache: &UnitCache, path: &Path) -> UnitHash {
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap();
        let unit = UnitHash(hash_bytes(name.as_bytes()));
        let bytes = fs::read(path).unwrap();
        let stored = cache.store().store_bytes(&unit, &name, &bytes).unwrap();
        cache
            .store_unit(
                unit,
                vec![ArtifactRef {
                    path: name,
                    size: stored.size,
                    mode: 0o644,
                    checksum: stored.checksum,
                }],
            )
            .unwrap();
        let marker = format!("{}.nexus", path.display());
        fs::write(marker, crate::compile::hash::hex_hash(&unit.0)).unwrap();
        unit
    }

    fn rustc(args: &[String]) {
        let status = std::process::Command::new("rustc")
            .args(args)
            .status()
            .expect("spawn rustc");
        assert!(status.success(), "rustc failed: {args:?}");
    }

    fn build_artifact(work: &Path, deps: &Path, name: &str, hash: &str, body: &str, externs: &[(&str, &Path)]) {
        let source = work.join(format!("{name}.rs"));
        fs::write(&source, body).unwrap();
        let mut args: Vec<String> = vec![
            "--crate-name".into(),
            name.into(),
            "--crate-type".into(),
            "lib".into(),
            "--edition".into(),
            "2021".into(),
            "--emit=metadata,link".into(),
            "-C".into(),
            format!("extra-filename=-{hash}"),
            "--out-dir".into(),
            deps.display().to_string(),
        ];
        for (extern_name, path) in externs {
            args.push("--extern".into());
            args.push(format!("{extern_name}={}", path.display()));
        }
        args.push(source.display().to_string());
        rustc(&args);
    }

    #[test]
    fn local_compile_ignores_unrelated_dependency_artifacts() {
        let root = crate::test_support::TempDir::new("local-closure");
        let work = root.join("work");
        let project = root.join("project");
        let deps = root.join("deps");
        let out = project.join("out");
        fs::create_dir_all(&work).unwrap();
        fs::create_dir_all(project.join("src")).unwrap();
        fs::create_dir_all(&deps).unwrap();
        fs::create_dir_all(&out).unwrap();

        build_artifact(&work, &deps, "leaf", "1111111111111111", "pub fn leaf() -> u32 { 1 }\n", &[]);
        let leaf = deps.join("libleaf-1111111111111111.rmeta");
        build_artifact(
            &work,
            &deps,
            "dep",
            "2222222222222222",
            "pub fn dep() -> u32 { leaf::leaf() }\n",
            &[("leaf", &leaf)],
        );
        build_artifact(
            &work,
            &deps,
            "noise",
            "4444444444444444",
            "pub fn noise() -> u32 { 9 }\n",
            &[],
        );

        fs::write(project.join("src/lib.rs"), "pub fn demo() -> u32 { dep::dep() }\n").unwrap();
        let cache = UnitCache::open(&root.join("cache"), 32 * 1024 * 1024).unwrap();
        for entry in fs::read_dir(&deps).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                mark_unit(&cache, &path);
            }
        }
        let args: Vec<String> = vec![
            "--crate-name".into(),
            "demo".into(),
            "--crate-type".into(),
            "lib".into(),
            "--edition".into(),
            "2021".into(),
            "--out-dir".into(),
            out.display().to_string(),
            "--emit=dep-info,metadata,link".into(),
            "--extern".into(),
            format!("dep={}", deps.join("libdep-2222222222222222.rmeta").display()),
            "-L".into(),
            format!("dependency={}", deps.display()),
            project.join("src/lib.rs").display().to_string(),
        ];
        let env = HashMap::from([
            ("CARGO_MANIFEST_DIR".into(), project.display().to_string()),
            ("OUT_DIR".into(), project.join("generated").display().to_string()),
            ("TARGET".into(), "x86_64-unknown-linux-gnu".into()),
            ("PROFILE".into(), "debug".into()),
            ("CARGO_INCREMENTAL".into(), "0".into()),
        ]);
        let manifest = collect_unit(&project, Path::new("rustc"), &args, &env).unwrap();
        let unit = UnitHash(manifest.hash().unwrap());
        let plan = build_plan(&project, &args, &env, &manifest).unwrap();
        let artifacts: Vec<&str> = plan
            .unit
            .inputs
            .iter()
            .zip(&plan.sources)
            .filter(|(_, source)| matches!(source, Source::Artifact { .. }))
            .map(|(input, _)| input.path.as_str())
            .collect();
        assert!(artifacts.contains(&"extern/libdep-2222222222222222.rmeta"));
        assert!(
            artifacts
                .iter()
                .any(|path| path.contains("libleaf-1111111111111111")),
            "the closure of the extern must be an input"
        );
        assert!(
            !artifacts.iter().any(|path| path.contains("libnoise")),
            "an artifact outside the closure must not be an input"
        );
        assert!(
            plan.unit
                .inputs
                .iter()
                .any(|input| input.path.ends_with("src/lib.rs"))
        );

        let plan_bytes = encode_plan(&plan).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &plan_bytes).unwrap();
        let plan_hash = hash_bytes(&plan_bytes);
        let (_, plan_len) = hash_file(&plan_path).unwrap();
        let job = UnitJob::from_plan_file(
            &plan_path,
            unit,
            plan_hash,
            plan_len,
            root.join("unit"),
            manifest.toolchain_id.clone(),
            unit_target(&args, &env),
        )
        .unwrap();

        let workspace = Workspace::new(&root.join("cache"));
        let result =
            executor::execute_job(&job, "rustc", &cache, &workspace, JobSource::Local).unwrap();
        assert_eq!(result.exit_code, 0);
        assert!(job.prepare(&cache).unwrap().invocation.out_dir.join("libdemo.rlib").is_file());
    }

    /// One lib crate that links a build-script-style archive from `OUT_DIR`.
    ///
    /// `subdir` is `""` or e.g. `"lib"`; `OUT_DIR` always stays
    /// `target/debug/build/<hash>/out`, so a subdirectory case exercises the
    /// `-L native=<OUT_DIR>/...` form as well.
    fn native_lib_job(tag: &str, subdir: &str) -> (crate::test_support::TempDir, PathBuf, UnitJob) {
        let root = crate::test_support::TempDir::new(tag);
        let project = root.join("project");
        let target = project.join("target/debug");
        let out = target.join("deps");
        let gen_dir = target.join("build/native-0123456789abcdef/out");
        let link_dir = if subdir.is_empty() {
            gen_dir.clone()
        } else {
            gen_dir.join(subdir)
        };
        for dir in [project.join("src"), out.clone(), link_dir.clone()] {
            fs::create_dir_all(&dir).unwrap();
        }

        // A build script would run `cc` here; a Rust staticlib needs nothing
        // beyond the toolchain the rest of these tests already use.
        let native_src = root.join("native.rs");
        fs::write(&native_src, "pub extern \"C\" fn probe() -> u32 { 42 }\n").unwrap();
        let status = std::process::Command::new("rustc")
            .args([
                "--crate-name",
                "calloca",
                "--crate-type",
                "staticlib",
                "--emit=link",
                "--out-dir",
            ])
            .arg(&link_dir)
            .arg(&native_src)
            .status()
            .expect("spawn rustc");
        assert!(status.success(), "build libcalloca.a");
        assert!(link_dir.join("libcalloca.a").is_file());

        fs::write(project.join("src/lib.rs"), "pub fn demo() -> u32 { 7 }\n").unwrap();
        let args: Vec<String> = vec![
            "--crate-name".into(),
            "demo".into(),
            "--crate-type".into(),
            "lib".into(),
            "--edition".into(),
            "2021".into(),
            "--out-dir".into(),
            out.display().to_string(),
            "--emit=dep-info,metadata,link".into(),
            "-L".into(),
            format!("native={}", link_dir.display()),
            "-l".into(),
            "static=calloca".into(),
            project.join("src/lib.rs").display().to_string(),
        ];
        let env = HashMap::from([
            ("CARGO_MANIFEST_DIR".into(), project.display().to_string()),
            ("OUT_DIR".into(), gen_dir.display().to_string()),
            ("TARGET".into(), "x86_64-unknown-linux-gnu".into()),
            ("PROFILE".into(), "debug".into()),
            ("CARGO_INCREMENTAL".into(), "0".into()),
        ]);
        let manifest = collect_unit(&project, Path::new("rustc"), &args, &env).unwrap();
        assert!(
            manifest
                .inputs
                .iter()
                .any(|input| input.path == "deps/native/libcalloca.a"),
            "the archive must be a plan input"
        );
        let unit = UnitHash(manifest.hash().unwrap());
        let plan = build_plan(&project, &args, &env, &manifest).unwrap();
        let plan_bytes = encode_plan(&plan).unwrap();
        let plan_path = root.join("plan");
        fs::write(&plan_path, &plan_bytes).unwrap();
        let plan_hash = hash_bytes(&plan_bytes);
        let (_, plan_len) = hash_file(&plan_path).unwrap();
        let job = UnitJob::from_plan_file(
            &plan_path,
            unit,
            plan_hash,
            plan_len,
            root.join("work"),
            manifest.toolchain_id.clone(),
            unit_target(&args, &env),
        )
        .unwrap();
        let cache_dir = root.join("cache");
        (root, cache_dir, job)
    }

    fn run_native_lib_case(tag: &str, subdir: &str) {
        let (_root, cache_dir, job) = native_lib_job(tag, subdir);
        let cache = UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap();
        let workspace = Workspace::new(&cache_dir);
        let result =
            executor::execute_job(&job, "rustc", &cache, &workspace, JobSource::Local).unwrap();
        assert_eq!(
            result.exit_code,
            0,
            "stderr: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(job
            .prepare(&cache)
            .unwrap()
            .invocation
            .out_dir
            .join("libdemo.rlib")
            .is_file());
    }

    #[test]
    fn local_compile_links_build_script_static_library() {
        run_native_lib_case("native-static", "");
    }

    #[test]
    fn local_compile_links_native_library_in_out_dir_subdir() {
        run_native_lib_case("native-subdir", "lib");
    }

    #[tokio::test]
    async fn local_coordinator_uses_provider_lease() {
        let (_root, cache_dir, job) = project("local-coordinator");
        let cache = Arc::new(UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap());
        let workspace = Arc::new(Workspace::new(&cache_dir));
        let provider = Arc::new(Provider::new(PeerId::new("local"), 1));
        let unit = job.unit;

        let coordinator = Coordinator::new(
            provider.clone(),
            Arc::new(Consumer::new()),
            cache.clone(),
            workspace,
            new_control_handle(),
            ServiceConfig::default(),
        );
        let lease = match coordinator.admit_local(&job) {
            crate::remote::LocalAdmission::Reserved(lease) => lease,
            crate::remote::LocalAdmission::Busy => panic!("expected a local slot"),
        };
        let result = coordinator
            .run_local_with_lease(job, "rustc".into(), lease)
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        assert!(!result.cache_hit);
        assert!(cache.lookup(&unit).is_some());
        assert!(provider.unit_entry(&unit).is_none());
    }

    #[tokio::test]
    async fn scheduler_runs_local_origin_from_queue() {
        let (_root, cache_dir, job) = project("scheduler-local");
        let cache = Arc::new(UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap());
        let workspace = Arc::new(Workspace::new(&cache_dir));
        let provider = Arc::new(Provider::new(PeerId::new("local"), 1));
        let queue = Arc::new(crate::scheduler::JobQueue::new());
        let coordinator = Arc::new(Coordinator::new(
            provider.clone(),
            Arc::new(Consumer::new()),
            cache.clone(),
            workspace,
            new_control_handle(),
            ServiceConfig::default(),
        ));
        let scheduler = Arc::new(crate::scheduler::JobScheduler::new(
            queue.clone(),
            coordinator,
        ));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let scheduler_task = tokio::spawn(scheduler.run(shutdown_rx));

        let (reply_tx, reply_rx) = oneshot::channel();
        queue.push_back(crate::scheduler::QueuedJob {
            job,
            origin: crate::scheduler::JobOrigin::Local,
            reply: crate::scheduler::JobReply::Local(reply_tx),
            rustc: None,
        });

        let result = timeout(Duration::from_secs(30), reply_rx)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(result.exit_code, 0);
        assert!(cache.lookup(&result.unit).is_some());

        let _ = shutdown_tx.send(true);
        let _ = scheduler_task.await;
    }

    #[tokio::test]
    async fn remote_unit_hint_hits_when_provider_full() {
        let (_root, cache_dir, job) = project("remote-cache-full");
        let cache = Arc::new(UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap());
        let workspace = Arc::new(Workspace::new(&cache_dir));

        let unit = job.unit;
        let payload = b"remote cached rlib";
        let artifact = ArtifactRef {
            path: "libdemo.rlib".into(),
            size: payload.len() as u64,
            mode: 0o644,
            checksum: hash_bytes(payload),
        };
        let remote = PeerId::new("provider-full");
        let mock = Arc::new(MockControl::new(vec![
            Ok(AppResponse::Hit {
                unit,
                artifacts: vec![artifact],
                lease_id: LeaseId::new(),
            }),
            Ok(AppResponse::ArtifactChunk {
                unit,
                path: "libdemo.rlib".into(),
                offset: 0,
                data: payload.to_vec(),
            }),
            Ok(AppResponse::Ack),
        ]));
        let control = new_control_handle();
        *control.write().unwrap() = Some(mock.clone());

        let provider = Arc::new(Provider::new(PeerId::new("local"), 1));
        provider.set_capacity(1, 0);
        let consumer = Arc::new(Consumer::new());
        consumer.record_subscribed(remote.clone(), 1);
        consumer.apply_capacity(remote.clone(), 1, 0, 0, false);
        consumer.record_unit_source(unit, &remote);

        let coordinator = Coordinator::new(
            provider,
            consumer,
            cache.clone(),
            workspace,
            control,
            ServiceConfig::default(),
        );
        let artifacts = coordinator.fetch_unit(unit).await.expect("unit import");
        assert_eq!(artifacts.len(), 1);
        assert!(cache.lookup(&unit).is_some());
        assert_eq!(mock.sent().len(), 3);
        assert!(matches!(mock.sent()[0].1, AppRequest::UnitFetch { .. }));
    }

    #[tokio::test]
    async fn stale_remote_unit_hint_is_removed() {
        let (_root, cache_dir, job) = project("remote-cache-stale");
        let cache = Arc::new(UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap());
        let workspace = Arc::new(Workspace::new(&cache_dir));
        let unit = job.unit;
        let remote = PeerId::new("provider-stale");
        let mock = Arc::new(MockControl::new(vec![Ok(AppResponse::Busy {
            retry_after_ms: 1,
        })]));
        let control = new_control_handle();
        *control.write().unwrap() = Some(mock.clone());

        let provider = Arc::new(Provider::new(PeerId::new("local"), 1));
        provider.set_capacity(1, 1);
        let consumer = Arc::new(Consumer::new());
        consumer.record_unit_source(unit, &remote);

        let coordinator = Coordinator::new(
            provider,
            consumer.clone(),
            cache.clone(),
            workspace,
            control,
            ServiceConfig::default(),
        );
        assert!(coordinator.fetch_unit(unit).await.is_none());
        assert_eq!(mock.sent().len(), 1);
        assert!(consumer.unit_sources_of(&unit).is_empty());
    }

    #[tokio::test]
    async fn remote_unit_is_fetched() {
        let (_root, cache_dir, job) = project("remote");
        let cache = Arc::new(UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap());
        let workspace = Arc::new(Workspace::new(&cache_dir));

        let unit = job.unit;
        let out_dir = job.prepare(&cache).unwrap().invocation.out_dir.clone();
        let payload = b"remote rlib bytes";
        let artifact = ArtifactRef {
            path: "libdemo.rlib".into(),
            size: payload.len() as u64,
            mode: 0o644,
            checksum: hash_bytes(payload),
        };

        let mock = Arc::new(MockControl::new(vec![
            Ok(AppResponse::Hit {
                unit,
                artifacts: vec![artifact],
                lease_id: LeaseId::new(),
            }),
            Ok(AppResponse::ArtifactChunk {
                unit,
                path: "libdemo.rlib".into(),
                offset: 0,
                data: payload.to_vec(),
            }),
            Ok(AppResponse::Ack),
        ]));
        let control = new_control_handle();
        *control.write().unwrap() = Some(mock.clone());

        let provider = Arc::new(Provider::new(PeerId::new("local"), 1));
        provider.set_capacity(1, 0);
        let consumer = Arc::new(Consumer::new());
        let remote = PeerId::new("provider");
        consumer.record_subscribed(remote.clone(), 1);
        consumer.apply_capacity(remote.clone(), 1, 1, 0, true);
        consumer.record_unit_source(unit, &remote);

        let coordinator = Coordinator::new(
            provider,
            consumer,
            cache.clone(),
            workspace,
            control,
            ServiceConfig::default(),
        );
        let artifacts = coordinator.fetch_unit(unit).await.expect("unit import");
        assert_eq!(artifacts.len(), 1);
        assert!(!out_dir.join("libdemo.rlib").exists());
        assert!(cache.lookup(&unit).is_some());
        assert_eq!(mock.sent().len(), 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn slot_admission_does_not_overdraft() {
        let (_root0, cache_dir, job0) = project_with("admit-0", "demo0");
        let (_r1, _, job1) = project_with("admit-1", "demo1");
        let (_r2, _, job2) = project_with("admit-2", "demo2");
        let cache = Arc::new(UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap());
        let workspace = Arc::new(Workspace::new(&cache_dir));
        let provider = Arc::new(Provider::new(PeerId::new("local"), 1));
        let queue = Arc::new(crate::scheduler::JobQueue::new());
        let coordinator = Arc::new(Coordinator::new(
            provider.clone(),
            Arc::new(Consumer::new()),
            cache,
            workspace,
            new_control_handle(),
            ServiceConfig::default(),
        ));
        let scheduler = Arc::new(crate::scheduler::JobScheduler::new(queue.clone(), coordinator));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(scheduler.run(shutdown_rx));

        let mut replies = Vec::new();
        for job in [job0, job1, job2] {
            let (tx, rx) = oneshot::channel();
            queue.push_back(crate::scheduler::QueuedJob {
                job,
                origin: crate::scheduler::JobOrigin::Local,
                reply: crate::scheduler::JobReply::Local(tx),
                rustc: None,
            });
            replies.push(rx);
        }

        for rx in replies {
            let result = timeout(Duration::from_secs(90), rx)
                .await
                .expect("scheduler stalled")
                .expect("scheduler dropped the reply");
            assert!(result.is_ok(), "unit must not be rejected: {result:?}");
        }

        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn busy_queue_waits_for_capacity() {
        let (_root, cache_dir, job) = project_with("busy-wait", "demob");
        let cache = Arc::new(UnitCache::open(&cache_dir, 32 * 1024 * 1024).unwrap());
        let workspace = Arc::new(Workspace::new(&cache_dir));
        let provider = Arc::new(Provider::new(PeerId::new("local"), 1));
        provider.set_capacity(1, 0);
        let queue = Arc::new(crate::scheduler::JobQueue::new());
        let coordinator = Arc::new(Coordinator::new(
            provider.clone(),
            Arc::new(Consumer::new()),
            cache,
            workspace,
            new_control_handle(),
            ServiceConfig::default(),
        ));
        let scheduler = Arc::new(crate::scheduler::JobScheduler::new(queue.clone(), coordinator));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(scheduler.run(shutdown_rx));

        let (tx, rx) = oneshot::channel();
        queue.push_back(crate::scheduler::QueuedJob {
            job,
            origin: crate::scheduler::JobOrigin::Local,
            reply: crate::scheduler::JobReply::Local(tx),
            rustc: None,
        });

        tokio::time::sleep(Duration::from_millis(300)).await;
        provider.set_capacity(1, 1);

        let result = timeout(Duration::from_secs(10), rx)
            .await
            .expect("scheduler spun or never retried")
            .expect("reply dropped");
        assert!(
            result.is_ok(),
            "unit should run after capacity returns: {result:?}"
        );

        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }
}
