//! The Raft log and vote on disk (feature `persist`): one append-only file of
//! records, fsynced before openraft is told an append or a vote is durable.
//!
//! Record: `u32 len (LE)`, `u64 crc64 (LE)` of the payload, payload = tag + postcard data.
//! Tags: entry, vote, committed, truncate (drop index ≥ n), purge (drop index ≤ log id).
//! A purge rewrites the file as a checkpoint (vote, committed, purge, remaining entries) next
//! to it and renames it into place, so the file stays bounded by the kept log. A torn record at
//! the end (crash during an append) is cut off when opening: it was never acknowledged.

use crate::types::{Entry, LogId, Vote};

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use tracing::warn;
use vkv_persist::crc64;

const TAG_ENTRY: u8 = 1;
const TAG_VOTE: u8 = 2;
const TAG_COMMITTED: u8 = 3;
const TAG_TRUNCATE: u8 = 4;
const TAG_PURGE: u8 = 5;

/// What the file held when opened.
#[derive(Debug, Default)]
pub struct Recovered {
    pub log: BTreeMap<u64, Entry>,
    pub vote: Option<Vote>,
    pub committed: Option<LogId>,
    pub last_purged: Option<LogId>,
}

/// When appended log entries reach the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WalSync {
    /// fsync before an append is acknowledged: nothing acknowledged is lost (the default).
    #[default]
    Always,
    /// Appends are only written; a background thread fsyncs every interval. Much faster, but a
    /// crash (power loss, not a process exit) loses up to one interval of acknowledged entries.
    /// In a cluster, a majority crashing at once can then lose committed entries. Votes and
    /// truncations are always synced.
    Interval(std::time::Duration),
}

#[derive(Debug)]
pub struct Wal {
    path: PathBuf,
    file: File,
    sync: WalSync,
    /// Appended since the last sync (interval mode).
    dirty: bool,
}

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

fn record(tag: u8, payload: &[u8], out: &mut Vec<u8>) {
    let mut body = Vec::with_capacity(payload.len() + 1);
    body.push(tag);
    body.extend_from_slice(payload);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc64(0, &body).to_le_bytes());
    out.extend_from_slice(&body);
}

fn enc<T: serde::Serialize>(v: &T) -> Vec<u8> {
    postcard::to_stdvec(v).expect("serializable")
}

impl Wal {
    /// Opens (or creates) `dir/raft.wal` and replays it.
    pub fn open(dir: &Path, sync: WalSync) -> io::Result<(Self, Recovered)> {
        fs::create_dir_all(dir)?;
        let path = dir.join("raft.wal");
        let mut data = Vec::new();
        if path.exists() {
            File::open(&path)?.read_to_end(&mut data)?;
        }
        let mut rec = Recovered::default();
        let mut pos = 0usize;
        while pos + 12 <= data.len() {
            let len = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("4")) as usize;
            let crc = u64::from_le_bytes(data[pos + 4..pos + 12].try_into().expect("8"));
            let end = pos + 12 + len;
            if len == 0 || end > data.len() || crc64(0, &data[pos + 12..end]) != crc {
                break;
            }
            let body = &data[pos + 12..end];
            let p = &body[1..];
            match body[0] {
                TAG_ENTRY => {
                    let e: Entry = postcard::from_bytes(p).map_err(io_err)?;
                    rec.log.insert(e.log_id.index, e);
                }
                TAG_VOTE => rec.vote = Some(postcard::from_bytes(p).map_err(io_err)?),
                TAG_COMMITTED => rec.committed = postcard::from_bytes(p).map_err(io_err)?,
                TAG_TRUNCATE => {
                    let idx: u64 = postcard::from_bytes(p).map_err(io_err)?;
                    rec.log.split_off(&idx);
                }
                TAG_PURGE => {
                    let id: LogId = postcard::from_bytes(p).map_err(io_err)?;
                    rec.log = rec.log.split_off(&(id.index + 1));
                    rec.last_purged = Some(id);
                }
                t => return Err(io_err(format!("unknown WAL record {t}"))),
            }
            pos = end;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;
        if pos < data.len() {
            warn!(path = %path.display(), at = pos, len = data.len(), "cutting a torn WAL tail");
            file.set_len(pos as u64)?;
            file.sync_all()?;
        }
        file.flush()?;
        Ok((
            Self {
                path,
                file,
                sync,
                dirty: false,
            },
            rec,
        ))
    }

    fn write(&mut self, buf: &[u8], sync: bool) -> io::Result<()> {
        self.file.write_all(buf)?;
        if sync {
            self.file.sync_data()?;
        }
        Ok(())
    }

    pub fn append<'a>(&mut self, entries: impl IntoIterator<Item = &'a Entry>) -> io::Result<()> {
        let mut buf = Vec::new();
        for e in entries {
            record(TAG_ENTRY, &enc(e), &mut buf);
        }
        let sync = self.sync == WalSync::Always;
        self.dirty |= !sync;
        self.write(&buf, sync)
    }

    /// For the interval sync: a handle to fsync without holding the WAL lock, if anything was
    /// appended since the last call.
    pub fn take_dirty(&mut self) -> io::Result<Option<File>> {
        if !std::mem::take(&mut self.dirty) {
            return Ok(None);
        }
        self.file.try_clone().map(Some)
    }

    pub fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_VOTE, &enc(vote), &mut buf);
        self.write(&buf, true)
    }

    /// Not fsynced: losing it only means re-applying committed entries a bit later.
    pub fn save_committed(&mut self, c: &Option<LogId>) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_COMMITTED, &enc(c), &mut buf);
        self.write(&buf, false)
    }

    pub fn truncate(&mut self, index: u64) -> io::Result<()> {
        let mut buf = Vec::new();
        record(TAG_TRUNCATE, &enc(&index), &mut buf);
        self.write(&buf, true)
    }

    /// Rewrites the file with only this state (after a purge, or to drop the whole log).
    pub fn checkpoint<'a>(
        &mut self,
        vote: &Option<Vote>,
        committed: &Option<LogId>,
        purged: Option<&LogId>,
        entries: impl IntoIterator<Item = &'a Entry>,
    ) -> io::Result<()> {
        let mut buf = Vec::new();
        if let Some(v) = vote {
            record(TAG_VOTE, &enc(v), &mut buf);
        }
        record(TAG_COMMITTED, &enc(committed), &mut buf);
        if let Some(p) = purged {
            record(TAG_PURGE, &enc(p), &mut buf);
        }
        for e in entries {
            record(TAG_ENTRY, &enc(e), &mut buf);
        }
        let tmp = self.path.with_extension("wal.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&buf)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, &self.path)?;
        vkv_persist::dir::sync_dir(self.path.parent().expect("in a directory"))?;
        self.file = OpenOptions::new()
            .append(true)
            .read(true)
            .open(&self.path)?;
        Ok(())
    }
}
