//! Unit-scoped artifact storage.
//!
//! Every artifact lives under the unit that produced it: `units/<unit>/<path>`.
//! The unit hash is the only key; the content checksum is stored alongside it
//! as data and is never used for lookup.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::compile::hash::{hash_bytes, hex_hash};
use crate::compile_protocol::{ArtifactRef, Hash32, CachedArtifact, UnitHash};
use crate::util::fs::set_mode;
use crate::util::path::safe_relative;

#[derive(Debug, Clone)]
pub struct UnitStore {
    root: PathBuf,
}

impl UnitStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn artifacts_dir(&self) -> PathBuf {
        self.root.join("units")
    }

    pub fn tmp_dir(&self) -> PathBuf {
        self.root.join("tmp")
    }

    pub fn artifact_dir(&self, unit: &UnitHash) -> PathBuf {
        self.artifacts_dir().join(hex_hash(&unit.0))
    }

    /// Absolute path of one artifact inside its producing unit.
    pub fn artifact_path(&self, unit: &UnitHash, path: &str) -> io::Result<PathBuf> {
        if safe_relative(path).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsafe artifact path {path}"),
            ));
        }
        Ok(self.artifact_dir(unit).join(path))
    }

    pub fn has(&self, unit: &UnitHash, path: &str) -> bool {
        self.artifact_path(unit, path)
            .map(|path| path.is_file())
            .unwrap_or(false)
    }

    pub fn has_unit(&self, unit: &UnitHash) -> bool {
        self.artifact_dir(unit).is_dir()
    }

    /// Copy one file of a unit into the store.
    pub fn store_file(
        &self,
        unit: &UnitHash,
        path: &str,
        source: &Path,
    ) -> io::Result<CachedArtifact> {
        let bytes = fs::read(source)?;
        self.store_bytes(unit, path, &bytes)
    }

    pub fn store_bytes(
        &self,
        unit: &UnitHash,
        path: &str,
        bytes: &[u8],
    ) -> io::Result<CachedArtifact> {
        let target = self.artifact_path(unit, path)?;
        let stored = CachedArtifact {
            checksum: hash_bytes(bytes),
            size: bytes.len() as u64,
        };
        if target.is_file() {
            return Ok(stored);
        }

        let parent = target
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| self.artifacts_dir());
        fs::create_dir_all(parent)?;
        fs::create_dir_all(self.tmp_dir())?;
        let temp = self
            .tmp_dir()
            .join(format!("artifact-{}.tmp", Uuid::new_v4()));
        fs::write(&temp, bytes)?;
        match fs::rename(&temp, &target) {
            Ok(()) => {}
            Err(error) => {
                let _ = fs::remove_file(&temp);
                if target.is_file() {
                    return Ok(stored);
                }
                return Err(error);
            }
        }
        Ok(stored)
    }

    pub fn read_chunk(
        &self,
        unit: &UnitHash,
        path: &str,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        use std::io::{Seek, SeekFrom};
        let mut file = File::open(self.artifact_path(unit, path)?)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut data = vec![0u8; len];
        let mut total = 0usize;
        while total < len {
            let read = file.read(&mut data[total..])?;
            if read == 0 {
                break;
            }
            total += read;
        }
        data.truncate(total);
        Ok(data)
    }

    /// Copy one artifact of a unit out to `target`, verifying its checksum.
    pub fn materialize(
        &self,
        unit: &UnitHash,
        artifact: &ArtifactRef,
        target: &Path,
    ) -> io::Result<()> {
        let source_path = self.artifact_path(unit, &artifact.path)?;
        let mut source = File::open(&source_path)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }

        let file_name = target
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "artifact".into());
        let temp = target.with_file_name(format!(".{file_name}.nexus-tmp-{}", Uuid::new_v4()));
        let mut output = File::create(&temp)?;
        let mut hasher = Sha256::new();
        let mut buffer = [0u8; 64 * 1024];

        loop {
            let read = match source.read(&mut buffer) {
                Ok(read) => read,
                Err(error) => {
                    let _ = fs::remove_file(&temp);
                    return Err(error);
                }
            };
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            if let Err(error) = output.write_all(&buffer[..read]) {
                let _ = fs::remove_file(&temp);
                return Err(error);
            }
        }

        if Hash32(hasher.finalize().into()) != artifact.checksum {
            let _ = fs::remove_file(&temp);
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("artifact checksum mismatch for {}", artifact.path),
            ));
        }
        if let Err(error) = set_mode(&temp, artifact.mode) {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }

        fs::rename(&temp, target)?;
        Ok(())
    }

    pub fn remove_unit(&self, unit: &UnitHash) -> io::Result<()> {
        match fs::remove_dir_all(self.artifact_dir(unit)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub fn clean_tmp(&self) -> io::Result<()> {
        let tmp = self.tmp_dir();
        if tmp.exists() {
            fs::remove_dir_all(&tmp)?;
        }
        fs::create_dir_all(tmp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::TempDir;

    #[test]
    fn roundtrip_and_checksum() {
        let root = TempDir::new("unit-store");
        let store = UnitStore::new(root.path());
        let unit = UnitHash(Hash32([1; 32]));

        let stored = store.store_bytes(&unit, "libdemo.rlib", b"hello").unwrap();
        assert_eq!(stored.size, 5);
        assert!(store.has(&unit, "libdemo.rlib"));
        assert_eq!(store.read_chunk(&unit, "libdemo.rlib", 1, 3).unwrap(), b"ell");

        let artifact = ArtifactRef {
            path: "libdemo.rlib".into(),
            size: stored.size,
            mode: 0o644,
            checksum: stored.checksum,
        };
        let target = root.join("out/libdemo.rlib");
        store.materialize(&unit, &artifact, &target).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"hello");
    }

    #[test]
    fn unsafe_path_is_rejected() {
        let root = TempDir::new("unit-store-unsafe");
        let store = UnitStore::new(root.path());
        let unit = UnitHash(Hash32([2; 32]));
        for path in ["../escape", "/tmp/escape", "a/../../escape"] {
            assert!(store.store_bytes(&unit, path, b"x").is_err(), "case: {path}");
        }
    }

    #[test]
    fn checksum_mismatch_removes_target() {
        let root = TempDir::new("unit-store-bad");
        let store = UnitStore::new(root.path());
        let unit = UnitHash(Hash32([3; 32]));
        store.store_bytes(&unit, "libdemo.rlib", b"payload").unwrap();
        let artifact = ArtifactRef {
            path: "libdemo.rlib".into(),
            size: 7,
            mode: 0o644,
            checksum: Hash32([9; 32]),
        };
        let target = root.join("out/libdemo.rlib");
        assert!(store.materialize(&unit, &artifact, &target).is_err());
        assert!(!target.exists());
    }

    #[test]
    fn remove_unit_clears_its_directory() {
        let root = TempDir::new("unit-store-remove");
        let store = UnitStore::new(root.path());
        let unit = UnitHash(Hash32([4; 32]));
        store.store_bytes(&unit, "a.rlib", b"a").unwrap();
        store.remove_unit(&unit).unwrap();
        assert!(!store.has_unit(&unit));
    }
}
