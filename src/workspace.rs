//! Scratch space for staging builds and provider task directories.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use uuid::Uuid;

use crate::compile::hash::hex_hash;
use crate::compile_protocol::UnitHash;

#[derive(Debug, Clone)]
pub struct Workspace {
    root: PathBuf,
}

impl Workspace {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn artifact_dir(&self, unit: &UnitHash) -> PathBuf {
        self.root.join("work").join(hex_hash(&unit.0))
    }

    pub fn staging_dir(&self, unit: &UnitHash) -> io::Result<PathBuf> {
        let dir = self
            .root
            .join("staging")
            .join(hex_hash(&unit.0))
            .join(Uuid::new_v4().to_string());
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    pub fn remove_work_dir(&self, unit: &UnitHash) {
        let _ = fs::remove_dir_all(self.artifact_dir(unit));
    }

    /// Remove stale staging directories; call once at startup.
    pub fn cleanup_staging(&self) -> io::Result<()> {
        let staging = self.root.join("staging");
        if staging.exists() {
            fs::remove_dir_all(&staging)?;
        }
        fs::create_dir_all(staging)
    }
}
