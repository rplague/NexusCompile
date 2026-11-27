//! Local unit cache: one unit hash → the artifacts that unit produced.
//!
//! The unit hash is `sha256(CBOR(Unit))`, the only key used by any
//! cache in this crate. Artifact bytes live in [`UnitStore`] under the same key.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use uuid::Uuid;
use walkdir::WalkDir;

use crate::compile::hash::hex_hash;
use crate::compile::unit_store::UnitStore;
use crate::compile_protocol::{ArtifactRef, UnitHash};
use crate::util::fs::file_mode;
use crate::util::path::{safe_join, safe_relative};

pub const UNIT_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Persisted form of one cache entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitRecord {
    pub unit: UnitHash,
    pub artifacts: Vec<ArtifactRef>,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    unit: UnitHash,
    artifacts: Vec<ArtifactRef>,
    expires_at: Instant,
}

impl CacheEntry {
    fn bytes(&self) -> u64 {
        self.artifacts.iter().map(|artifact| artifact.size).sum()
    }
}

#[derive(Debug, Default)]
struct Inner {
    units: HashMap<UnitHash, CacheEntry>,
    total_bytes: u64,
}

impl Inner {
    fn add_entry(&mut self, entry: CacheEntry) {
        self.total_bytes = self.total_bytes.saturating_add(entry.bytes());
        self.units.insert(entry.unit, entry);
    }
}

#[derive(Debug)]
pub struct UnitCache {
    root: PathBuf,
    store: UnitStore,
    max_bytes: u64,
    inner: Mutex<Inner>,
    enabled: bool,
}

impl UnitCache {
    pub fn open(root: impl Into<PathBuf>, max_bytes: u64) -> io::Result<Self> {
        let root = absolute_path(root.into())?;
        let store = UnitStore::new(root.clone());
        fs::create_dir_all(root.join("index"))?;
        fs::create_dir_all(store.artifacts_dir())?;
        store.clean_tmp()?;

        let mut inner = Inner::default();
        for entry in fs::read_dir(root.join("index"))? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("cbor") {
                continue;
            }
            let record = match read_record(&path) {
                Ok(record) => record,
                Err(_) => {
                    let _ = fs::remove_file(&path);
                    continue;
                }
            };
            if path.file_stem().and_then(|name| name.to_str())
                != Some(hex_hash(&record.unit.0).as_str())
            {
                let _ = fs::remove_file(&path);
                continue;
            }
            if record.artifacts.iter().any(|artifact| {
                safe_relative(&artifact.path).is_none()
                    || !store.has(&record.unit, &artifact.path)
            }) {
                let _ = fs::remove_file(&path);
                let _ = store.remove_unit(&record.unit);
                continue;
            }

            inner.add_entry(CacheEntry {
                unit: record.unit,
                artifacts: record.artifacts,
                expires_at: Instant::now() + UNIT_TTL,
            });
        }

        Ok(Self {
            root,
            store,
            max_bytes,
            inner: Mutex::new(inner),
            enabled: max_bytes > 0,
        })
    }

    pub fn disabled(root: impl Into<PathBuf>) -> Self {
        let root = absolute_path(root.into()).unwrap_or_else(|_| std::env::temp_dir());
        let store = UnitStore::new(root.clone());
        let _ = fs::create_dir_all(root.join("tmp"));
        Self {
            root,
            store,
            max_bytes: 0,
            inner: Mutex::new(Inner::default()),
            enabled: false,
        }
    }

    pub fn store(&self) -> &UnitStore {
        &self.store
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn has_unit(&self, unit: &UnitHash) -> bool {
        if !self.enabled {
            return false;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        let expired = inner
            .units
            .get(unit)
            .is_some_and(|entry| entry.expires_at <= Instant::now());
        if expired {
            self.remove_entry_locked(&mut inner, unit);
            return false;
        }
        inner.units.contains_key(unit)
    }

    /// 命中即续期；查询时顺手删掉过期条目。
    pub fn lookup(&self, unit: &UnitHash) -> Option<Vec<ArtifactRef>> {
        if !self.enabled {
            return None;
        }

        let now = Instant::now();
        let artifacts = {
            let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
            let expired: Vec<UnitHash> = inner
                .units
                .iter()
                .filter(|(_, entry)| entry.expires_at <= now)
                .map(|(unit, _)| *unit)
                .collect();
            for unit in expired {
                self.remove_entry_locked(&mut inner, &unit);
            }

            let entry = inner.units.get_mut(unit)?;
            entry.expires_at = now + UNIT_TTL;
            entry.artifacts.clone()
        };

        if artifacts
            .iter()
            .any(|artifact| !self.store.has(unit, &artifact.path))
        {
            let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
            self.remove_entry_locked(&mut inner, unit);
            return None;
        }

        Some(artifacts)
    }

    pub fn total_bytes(&self) -> u64 {
        self.inner
            .lock()
            .map(|inner| inner.total_bytes)
            .unwrap_or(0)
    }

    pub fn store_unit(&self, unit: UnitHash, artifacts: Vec<ArtifactRef>) -> io::Result<bool> {
        if !self.enabled {
            return Ok(false);
        }
        if artifacts.is_empty()
            || artifacts
                .iter()
                .any(|artifact| safe_relative(&artifact.path).is_none())
        {
            return Ok(false);
        }

        if self
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .units
            .contains_key(&unit)
        {
            return Ok(true);
        }

        write_record(
            &self.root,
            &UnitRecord {
                unit,
                artifacts: artifacts.clone(),
            },
        )?;

        let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        if inner.units.contains_key(&unit) {
            return Ok(true);
        }
        inner.add_entry(CacheEntry {
            unit,
            artifacts,
            expires_at: Instant::now() + UNIT_TTL,
        });
        Ok(true)
    }

    /// Add or replace one artifact of a unit that is being uploaded.
    pub fn record_artifact(&self, unit: UnitHash, artifact: ArtifactRef) -> io::Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if safe_relative(&artifact.path).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsafe artifact path",
            ));
        }

        let record = {
            let mut guard = self.inner.lock().unwrap_or_else(|error| error.into_inner());
            let inner = &mut *guard;
            let now = Instant::now() + UNIT_TTL;
            if let Some(entry) = inner.units.get_mut(&unit) {
                let previous = entry
                    .artifacts
                    .iter()
                    .position(|existing| existing.path == artifact.path);
                let delta = match previous {
                    Some(index) => {
                        let old = entry.artifacts[index].size;
                        entry.artifacts[index] = artifact.clone();
                        artifact.size.saturating_sub(old)
                    }
                    None => {
                        entry.artifacts.push(artifact.clone());
                        artifact.size
                    }
                };
                inner.total_bytes = inner.total_bytes.saturating_add(delta);
                entry.artifacts.sort_by(|left, right| left.path.cmp(&right.path));
                entry.expires_at = now;
            } else {
                inner.total_bytes = inner.total_bytes.saturating_add(artifact.size);
                inner.units.insert(
                    unit,
                    CacheEntry {
                        unit,
                        artifacts: vec![artifact],
                        expires_at: now,
                    },
                );
            }

            UnitRecord {
                unit,
                artifacts: inner
                    .units
                    .get(&unit)
                    .map(|entry| entry.artifacts.clone())
                    .unwrap_or_default(),
            }
        };

        write_record(&self.root, &record)
    }

    pub fn collect_artifacts(
        &self,
        unit: &UnitHash,
        staging_out: &Path,
    ) -> io::Result<Vec<ArtifactRef>> {
        let mut artifacts = Vec::new();
        for entry in WalkDir::new(staging_out).follow_links(false) {
            let entry = entry.map_err(io::Error::other)?;
            if !entry.file_type().is_file() {
                continue;
            }
            let path = entry.path();
            let relative = path
                .strip_prefix(staging_out)
                .map_err(io::Error::other)?
                .to_string_lossy()
                .replace('\\', "/");
            if safe_relative(&relative).is_none() {
                continue;
            }
            // dep-info names absolute paths; the consumer rebuilds it locally.
            if path.extension().and_then(|ext| ext.to_str()) == Some("d") {
                continue;
            }
            let stored = self.store.store_file(unit, &relative, path)?;
            artifacts.push(ArtifactRef {
                path: relative,
                size: stored.size,
                mode: file_mode(path),
                checksum: stored.checksum,
            });
        }
        artifacts.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(artifacts)
    }

    pub fn materialize_artifacts(
        &self,
        unit: &UnitHash,
        artifacts: &[ArtifactRef],
        out_dir: &Path,
    ) -> io::Result<()> {
        for artifact in artifacts {
            let target = safe_join(out_dir, &artifact.path).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "unsafe artifact path")
            })?;
            self.store.materialize(unit, artifact, &target)?;
        }
        Ok(())
    }

    /// 超过配额时按最久未用（到期时间最早）删除。
    pub fn evict(&self) {
        if !self.enabled {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        while inner.total_bytes > self.max_bytes {
            let victim = inner
                .units
                .iter()
                .min_by_key(|(_, entry)| entry.expires_at)
                .map(|(unit, _)| *unit);
            let Some(victim) = victim else {
                break;
            };
            self.remove_entry_locked(&mut inner, &victim);
        }
    }

    fn record_path(&self, unit: &UnitHash) -> PathBuf {
        self.root
            .join("index")
            .join(format!("{}.cbor", hex_hash(&unit.0)))
    }

    fn remove_entry_locked(&self, inner: &mut Inner, unit: &UnitHash) -> Option<CacheEntry> {
        let entry = inner.units.remove(unit)?;
        inner.total_bytes = inner.total_bytes.saturating_sub(entry.bytes());
        let _ = fs::remove_file(self.record_path(unit));
        let _ = self.store.remove_unit(unit);
        Some(entry)
    }
}

fn absolute_path(path: PathBuf) -> io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path)
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn read_record(path: &Path) -> io::Result<UnitRecord> {
    let bytes = fs::read(path)?;
    ciborium::de::from_reader(bytes.as_slice())
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))
}

fn write_record(root: &Path, record: &UnitRecord) -> io::Result<()> {
    let dir = root.join("index");
    fs::create_dir_all(&dir)?;
    let temp = dir.join(format!("record-{}.tmp", Uuid::new_v4()));
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(record, &mut bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    fs::write(&temp, bytes)?;
    let target = dir.join(format!("{}.cbor", hex_hash(&record.unit.0)));
    match fs::rename(&temp, &target) {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = fs::remove_file(&temp);
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile_protocol::Hash32;
    use crate::test_support::TempDir;

    fn cache(root: &Path, max_bytes: u64) -> UnitCache {
        UnitCache::open(root, max_bytes).unwrap()
    }

    fn store_payload(cache: &UnitCache, marker: u8, payload: &[u8]) -> UnitHash {
        let unit = UnitHash(Hash32([marker; 32]));
        let workspace = crate::workspace::Workspace::new(cache.root());
        let staging = workspace.staging_dir(&unit).unwrap();
        fs::write(staging.join("libdemo.rlib"), payload).unwrap();
        let artifacts = cache.collect_artifacts(&unit, &staging).unwrap();
        cache.store_unit(unit, artifacts).unwrap();
        fs::remove_dir_all(staging).unwrap();
        unit
    }

    #[test]
    fn collect_artifacts_skips_dep_info() {
        let root = TempDir::new("unit-cache-dep-info");
        let cache = cache(&root, 10 * 1024 * 1024);
        let unit = UnitHash(Hash32([9; 32]));
        let workspace = crate::workspace::Workspace::new(cache.root());
        let staging = workspace.staging_dir(&unit).unwrap();
        fs::write(staging.join("libdemo-abc.rlib"), b"rlib").unwrap();
        fs::write(staging.join("libdemo-abc.d"), b"libdemo-abc.d: pkg/src/lib.rs").unwrap();

        let artifacts = cache.collect_artifacts(&unit, &staging).unwrap();

        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].path, "libdemo-abc.rlib");
    }

    #[test]
    fn store_reopen_and_materialize() {
        let root = TempDir::new("unit-cache");
        let unit = {
            let cache = cache(&root, 10 * 1024 * 1024);
            let unit = store_payload(&cache, 1, b"compiled bytes");
            let out = root.join("out");
            let artifacts = cache.lookup(&unit).expect("hit");
            assert_eq!(artifacts.len(), 1);
            cache.materialize_artifacts(&unit, &artifacts, &out).unwrap();
            assert_eq!(
                fs::read(out.join("libdemo.rlib")).unwrap(),
                b"compiled bytes"
            );
            assert!(cache.total_bytes() > 0);
            unit
        };

        let reopened = cache(&root, 10 * 1024 * 1024);
        assert!(reopened.lookup(&unit).is_some());
    }

    #[test]
    fn quota_eviction_removes_oldest() {
        let root = TempDir::new("unit-cache-quota");
        let cache = cache(&root, 10);
        let first = store_payload(&cache, 3, b"123456");
        let second = store_payload(&cache, 4, b"abcdef");
        assert!(cache.total_bytes() > 10);

        cache.evict();

        assert!(cache.total_bytes() <= 10);
        let hits = [cache.lookup(&first), cache.lookup(&second)]
            .into_iter()
            .flatten()
            .count();
        assert_eq!(hits, 1);
        assert!(!cache.store().has_unit(&first) || !cache.store().has_unit(&second));
    }

    #[test]
    fn expired_entry_is_removed_on_lookup() {
        let root = TempDir::new("unit-cache-expired");
        let cache = cache(&root, 10 * 1024 * 1024);
        let unit = store_payload(&cache, 6, b"stale");
        {
            let mut inner = cache.inner.lock().unwrap();
            inner.units.get_mut(&unit).unwrap().expires_at =
                Instant::now() - Duration::from_secs(1);
        }
        assert!(cache.lookup(&unit).is_none());
        assert!(cache.inner.lock().unwrap().units.is_empty());
    }

    #[test]
    fn unsafe_artifact_path_is_rejected() {
        let root = TempDir::new("unit-cache-unsafe");
        let cache = cache(&root, 10 * 1024 * 1024);
        let unit = UnitHash(Hash32([9; 32]));
        let artifacts = vec![ArtifactRef {
            path: "../escape".into(),
            size: 1,
            mode: 0o644,
            checksum: Hash32([1; 32]),
        }];
        assert!(cache.materialize_artifacts(&unit, &artifacts, &root).is_err());
        assert!(!cache.store_unit(unit, artifacts).unwrap());
    }

    #[test]
    fn missing_artifact_invalidates_entry() {
        let root = TempDir::new("unit-cache-gone");
        let cache = cache(&root, 10 * 1024 * 1024);
        let unit = store_payload(&cache, 5, b"gone");

        let artifacts = cache.lookup(&unit).unwrap();
        assert_eq!(artifacts.len(), 1);

        fs::remove_dir_all(cache.store().artifact_dir(&unit)).unwrap();

        assert!(cache.lookup(&unit).is_none());
        assert!(cache.lookup(&unit).is_none());
    }

    #[test]
    fn record_artifact_merges_uploads() {
        let root = TempDir::new("unit-cache-record");
        let cache = cache(&root, 10 * 1024 * 1024);
        let unit = UnitHash(Hash32([7; 32]));

        let stored = cache.store().store_bytes(&unit, "libdemo.rlib", b"one").unwrap();
        cache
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
        assert_eq!(cache.lookup(&unit).unwrap().len(), 1);

        let stored = cache.store().store_bytes(&unit, "libdemo.rmeta", b"two").unwrap();
        cache
            .record_artifact(
                unit,
                ArtifactRef {
                    path: "libdemo.rmeta".into(),
                    size: stored.size,
                    mode: 0o644,
                    checksum: stored.checksum,
                },
            )
            .unwrap();
        assert_eq!(cache.lookup(&unit).unwrap().len(), 2);
    }
}
