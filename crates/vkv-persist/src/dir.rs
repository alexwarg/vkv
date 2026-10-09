//! A directory of snapshot files, replaced atomically.

use crate::{Rdb, decode};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use tracing::warn;

/// `<dir>/<name>-<seq>.vkvrdb`: written as `.tmp`, fsynced, renamed, then the directory is
/// fsynced. The newest `keep` files are kept, so a corrupt newest file falls back to the one
/// before it.
#[derive(Debug, Clone)]
pub struct SnapshotDir {
    dir: PathBuf,
    name: String,
    keep: usize,
}

impl SnapshotDir {
    pub fn new(dir: impl Into<PathBuf>, name: impl Into<String>, keep: usize) -> io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            name: name.into(),
            keep: keep.max(1),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The snapshot files, newest first.
    pub fn files(&self) -> io::Result<Vec<(u64, PathBuf)>> {
        let prefix = format!("{}-", self.name);
        let mut out = Vec::new();
        for e in fs::read_dir(&self.dir)? {
            let e = e?;
            let fname = e.file_name();
            let Some(fname) = fname.to_str() else {
                continue;
            };
            if let Some(seq) = fname
                .strip_prefix(&prefix)
                .and_then(|r| r.strip_suffix(".vkvrdb"))
                .and_then(|n| n.parse::<u64>().ok())
            {
                out.push((seq, e.path()));
            }
        }
        out.sort_by_key(|f| std::cmp::Reverse(f.0));
        Ok(out)
    }

    /// Writes `data` as the newest snapshot and removes the oldest beyond `keep`.
    pub fn save(&self, data: &[u8]) -> io::Result<PathBuf> {
        let files = self.files()?;
        let seq = files.first().map_or(1, |f| f.0 + 1);
        let path = self.dir.join(format!("{}-{seq:010}.vkvrdb", self.name));
        let tmp = path.with_extension("vkvrdb.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(data)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, &path)?;
        sync_dir(&self.dir)?;
        for (_, old) in files.iter().skip(self.keep - 1) {
            fs::remove_file(old).ok();
        }
        Ok(path)
    }

    /// The newest snapshot that decodes; corrupt files are skipped with a warning.
    pub fn load_latest(&self) -> io::Result<Option<(PathBuf, Rdb)>> {
        for (_, path) in self.files()? {
            let data = fs::read(&path)?;
            match decode(&data) {
                Ok(rdb) => return Ok(Some((path, rdb))),
                Err(e) => warn!(path = %path.display(), error = %e, "skipping corrupt snapshot"),
            }
        }
        Ok(None)
    }
}

/// fsyncs a directory, so a rename in it is durable.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}
