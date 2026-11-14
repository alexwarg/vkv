//! A minimal stream type (`XADD`, `XREAD`, `XRANGE`, `XREVRANGE`, `XLEN`) for RESP clients.
//!
//! It exists for clients that use a Valkey stream as an event channel. Streams are local to
//! this process: they are not part of the replicated keyspace, which matches the fork, where
//! `XADD` is never replicated between masters.

use crate::cmd::Reply;
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use tokio::sync::Notify;

/// A stream entry id: `<ms>-<seq>`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub const MIN: StreamId = StreamId { ms: 0, seq: 0 };
    pub const MAX: StreamId = StreamId {
        ms: u64::MAX,
        seq: u64::MAX,
    };

    /// Parses `ms-seq` or `ms`; a missing seq is `missing_seq` (0 for a start, max for an end).
    pub fn parse(s: &[u8], missing_seq: u64) -> Option<StreamId> {
        let s = std::str::from_utf8(s).ok()?;
        let num = |p: &str| -> Option<u64> {
            (!p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
                .then(|| p.parse().ok())
                .flatten()
        };
        match s.split_once('-') {
            Some((ms, seq)) => Some(StreamId {
                ms: num(ms)?,
                seq: num(seq)?,
            }),
            None => Some(StreamId {
                ms: num(s)?,
                seq: missing_seq,
            }),
        }
    }

    /// The smallest id greater than `self`, for exclusive starts.
    fn next(self) -> Option<StreamId> {
        match self.seq.checked_add(1) {
            Some(seq) => Some(StreamId { ms: self.ms, seq }),
            None => self.ms.checked_add(1).map(|ms| StreamId { ms, seq: 0 }),
        }
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

/// The id to use in `XADD`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdSpec {
    /// `*`
    Auto,
    /// `<ms>-*`
    AutoSeq(u64),
    Explicit(StreamId),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamError {
    InvalidId,
    IdTooSmall,
    IdZero,
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            StreamError::InvalidId => "ERR Invalid stream ID specified as stream command argument",
            StreamError::IdTooSmall => {
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
            }
            StreamError::IdZero => "ERR The ID specified in XADD must be greater than 0-0",
        })
    }
}

type Entry = (StreamId, Vec<Bytes>);

#[derive(Debug, Default)]
struct Stream {
    entries: VecDeque<Entry>,
    last: StreamId,
}

/// All streams of the process, with a wake-up for blocked readers.
#[derive(Debug, Default)]
pub struct Streams {
    inner: Mutex<HashMap<Bytes, Stream>>,
    notify: Notify,
}

pub fn entry_reply((id, fields): &Entry) -> Reply {
    Reply::Array(vec![
        Reply::Bulk(Bytes::from(id.to_string())),
        Reply::Array(fields.iter().cloned().map(Reply::Bulk).collect()),
    ])
}

impl Streams {
    /// `XADD`. Returns `None` with `NOMKSTREAM` on a missing stream.
    pub fn add(
        &self,
        key: &Bytes,
        nomkstream: bool,
        maxlen: Option<usize>,
        id: IdSpec,
        fields: Vec<Bytes>,
        now_ms: u64,
    ) -> Result<Option<StreamId>, StreamError> {
        let mut all = self.inner.lock();
        if nomkstream && !all.contains_key(key) {
            return Ok(None);
        }
        let stream = all.entry(key.clone()).or_default();
        let last = stream.last;
        let id = match id {
            IdSpec::Auto if now_ms > last.ms => StreamId { ms: now_ms, seq: 0 },
            IdSpec::Auto => last.next().ok_or(StreamError::IdTooSmall)?,
            IdSpec::AutoSeq(ms) if ms > last.ms => StreamId { ms, seq: 0 },
            IdSpec::AutoSeq(ms) if ms == last.ms => last.next().ok_or(StreamError::IdTooSmall)?,
            IdSpec::AutoSeq(_) => return Err(StreamError::IdTooSmall),
            IdSpec::Explicit(id) if id == StreamId::MIN => return Err(StreamError::IdZero),
            IdSpec::Explicit(id) if id <= last => return Err(StreamError::IdTooSmall),
            IdSpec::Explicit(id) => id,
        };
        stream.entries.push_back((id, fields));
        stream.last = id;
        if let Some(max) = maxlen {
            while stream.entries.len() > max {
                stream.entries.pop_front();
            }
        }
        drop(all);
        self.notify.notify_waiters();
        Ok(Some(id))
    }

    /// Entries with `start <= id <= end`, ascending or (`rev`) descending, at most `count`.
    pub fn range(
        &self,
        key: &[u8],
        start: StreamId,
        end: StreamId,
        count: usize,
        rev: bool,
    ) -> Vec<Entry> {
        let all = self.inner.lock();
        let Some(stream) = all.get(key) else {
            return vec![];
        };
        let inside = |e: &&Entry| e.0 >= start && e.0 <= end;
        if rev {
            stream
                .entries
                .iter()
                .rev()
                .filter(inside)
                .take(count)
                .cloned()
                .collect()
        } else {
            stream
                .entries
                .iter()
                .filter(inside)
                .take(count)
                .cloned()
                .collect()
        }
    }

    /// Entries after `after` (exclusive), for `XREAD`.
    pub fn read_after(&self, key: &[u8], after: StreamId, count: usize) -> Vec<Entry> {
        match after.next() {
            Some(start) => self.range(key, start, StreamId::MAX, count, false),
            None => vec![],
        }
    }

    /// The id of the last entry ever added (`$` in `XREAD`), `0-0` for a missing stream.
    pub fn last_id(&self, key: &[u8]) -> StreamId {
        self.inner
            .lock()
            .get(key)
            .map(|s| s.last)
            .unwrap_or_default()
    }

    pub fn len(&self, key: &[u8]) -> usize {
        self.inner.lock().get(key).map_or(0, |s| s.entries.len())
    }

    pub fn exists(&self, key: &[u8]) -> bool {
        self.inner.lock().contains_key(key)
    }

    pub fn remove(&self, key: &[u8]) -> bool {
        self.inner.lock().remove(key).is_some()
    }

    pub fn count(&self) -> usize {
        self.inner.lock().len()
    }

    /// The names of the streams matching the glob `pattern`.
    pub fn keys(&self, pattern: &[u8]) -> Vec<Bytes> {
        self.inner
            .lock()
            .keys()
            .filter(|k| vkv_core::glob::glob_match(pattern, k, false))
            .cloned()
            .collect()
    }

    pub fn clear(&self) {
        self.inner.lock().clear();
    }

    /// Resolves when a stream changed. Create it before checking for data, to not miss a wake-up.
    pub fn changed(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(v: &str) -> Vec<Bytes> {
        vec![Bytes::from("d"), Bytes::from(v.to_string())]
    }

    #[test]
    fn ids() {
        assert_eq!(StreamId::parse(b"5-3", 0), Some(StreamId { ms: 5, seq: 3 }));
        assert_eq!(
            StreamId::parse(b"5", u64::MAX),
            Some(StreamId {
                ms: 5,
                seq: u64::MAX
            })
        );
        for bad in [&b""[..], b"-", b"a-1", b"1-", b"-1", b"1-2-3"] {
            assert_eq!(StreamId::parse(bad, 0), None, "{bad:?}");
        }
    }

    #[test]
    fn add_and_read() {
        let s = Streams::default();
        let k = Bytes::from("s");
        let a = s
            .add(&k, false, None, IdSpec::Auto, f("a"), 100)
            .unwrap()
            .unwrap();
        let b = s
            .add(&k, false, None, IdSpec::Auto, f("b"), 100)
            .unwrap()
            .unwrap();
        let c = s
            .add(&k, false, None, IdSpec::Auto, f("c"), 50)
            .unwrap()
            .unwrap();
        assert_eq!(
            (a.to_string(), b.to_string(), c.to_string()),
            ("100-0".into(), "100-1".into(), "100-2".into())
        );
        assert_eq!(s.read_after(b"s", a, 10).len(), 2);
        assert_eq!(s.range(b"s", StreamId::MIN, StreamId::MAX, 1, true)[0].0, c);
        assert_eq!(
            s.add(
                &k,
                false,
                None,
                IdSpec::Explicit(StreamId { ms: 100, seq: 2 }),
                f("x"),
                0
            ),
            Err(StreamError::IdTooSmall)
        );
        assert_eq!(
            s.add(
                &Bytes::from("t"),
                false,
                None,
                IdSpec::Explicit(StreamId::MIN),
                f("x"),
                0
            ),
            Err(StreamError::IdZero)
        );
        assert_eq!(
            s.add(&Bytes::from("u"), true, None, IdSpec::Auto, f("x"), 1),
            Ok(None)
        );
        assert!(!s.exists(b"u"));
    }

    #[test]
    fn maxlen_trims_oldest() {
        let s = Streams::default();
        let k = Bytes::from("s");
        for i in 0..10 {
            s.add(&k, false, Some(3), IdSpec::Auto, f(&i.to_string()), i + 1)
                .unwrap();
        }
        assert_eq!(s.len(b"s"), 3);
        assert_eq!(
            s.range(b"s", StreamId::MIN, StreamId::MAX, 10, false)[0]
                .0
                .ms,
            8
        );
        assert_eq!(s.last_id(b"s").ms, 10);
    }
}
