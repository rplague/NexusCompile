use std::fs::{self, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::PathBuf;

use crate::compile_protocol::UnitHash;
use crate::workspace::Workspace;

pub struct PlanStore<'a> {
    workspace: &'a Workspace,
}

impl<'a> PlanStore<'a> {
    pub fn new(workspace: &'a Workspace) -> Self {
        Self { workspace }
    }

    pub fn plan_dir(&self, unit: &UnitHash) -> PathBuf {
        self.workspace.work_dir(unit)
    }

    pub fn plan_path(&self, unit: &UnitHash) -> PathBuf {
        self.plan_dir(unit).join("plan")
    }

    pub fn put_chunk(&self, unit: UnitHash, offset: u64, data: &[u8]) -> io::Result<()> {
        let dir = self.plan_dir(&unit);
        fs::create_dir_all(&dir)?;
        let path = dir.join("plan");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(offset == 0)
            .write(true)
            .open(&path)?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)
    }

    pub fn remove_plan_dir(&self, unit: &UnitHash) {
        self.workspace.remove_work_dir(unit);
    }
}
