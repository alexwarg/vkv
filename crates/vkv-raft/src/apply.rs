//! Where the state machine applies runs of writes to different shards in parallel: on threads
//! of its own, or as tasks on the tokio runtime.

use crate::store::{Executed, Job, execute};
use std::io;
use std::sync::Arc;
use std::sync::mpsc;
use vkv_core::Keyspace;

/// How a member applies committed writes (`RaftConfig::apply_parallelism`).
///
/// Writes whose keys lie in one shard commute with writes to other shards, so runs of them
/// are applied by several workers, each owning a fixed set of shards. Every member reaches the
/// same state as applying the log one entry at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyParallelism {
    /// One entry at a time on openraft's state machine task: write throughput is limited to
    /// what one core can apply.
    Off,
    /// This many workers: the state machine task and this many minus one threads of the
    /// member's own, which only apply, so client tasks and Raft keep the runtime's workers.
    Threads(usize),
    /// This many workers: the state machine task and this many minus one tasks on the tokio
    /// runtime the member runs on. No extra threads, but the apply work competes with
    /// everything else on the runtime. On a current-thread runtime there is nothing to run in
    /// parallel on, and entries are applied one at a time.
    Runtime(usize),
}

impl Default for ApplyParallelism {
    fn default() -> Self {
        Self::Threads(4)
    }
}

/// A group of writes and where to send what they returned.
type Work = (Vec<Job>, mpsc::Sender<Vec<(usize, Executed)>>);

/// Runs the groups of a parallel apply.
#[derive(Debug)]
pub(crate) enum ApplyPool {
    /// One job channel per thread; the threads end when the pool (and its senders) is dropped.
    Threads(Vec<mpsc::Sender<Work>>),
    Runtime(usize),
}

fn run_group(ks: &Keyspace, group: Vec<Job>) -> Vec<(usize, Executed)> {
    group
        .into_iter()
        .map(|(i, stamp, now_ms, ops)| (i, execute(ks, stamp, now_ms, ops)))
        .collect()
}

impl ApplyPool {
    /// `None` when entries are applied one at a time: `Off`, fewer than 2 workers, or
    /// `Runtime` without a multi-threaded runtime to run on.
    pub(crate) fn new(p: ApplyParallelism, ks: &Arc<Keyspace>) -> io::Result<Option<Self>> {
        match p {
            ApplyParallelism::Threads(n) if n >= 2 => {
                // the state machine task runs one of the n groups itself
                let mut senders = Vec::with_capacity(n - 1);
                for i in 1..n {
                    let (tx, rx) = mpsc::channel::<Work>();
                    let ks = ks.clone();
                    std::thread::Builder::new()
                        .name(format!("vkv-apply-{i}"))
                        .spawn(move || {
                            while let Ok((group, reply)) = rx.recv() {
                                // the state machine waits for every group
                                reply.send(run_group(&ks, group)).ok();
                            }
                        })?;
                    senders.push(tx);
                }
                Ok(Some(Self::Threads(senders)))
            }
            ApplyParallelism::Runtime(n) if n >= 2 => {
                let multi_thread = tokio::runtime::Handle::try_current().is_ok_and(|h| {
                    h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
                });
                Ok(multi_thread.then_some(Self::Runtime(n)))
            }
            _ => Ok(None),
        }
    }

    /// The number of groups a run is split into.
    pub(crate) fn workers(&self) -> usize {
        match self {
            Self::Threads(senders) => senders.len() + 1,
            Self::Runtime(n) => *n,
        }
    }

    /// Runs the groups in parallel, the first on the calling task; returns what every write
    /// returned, tagged with its position. Panics if a write panicked, as applying it in place
    /// would have.
    ///
    /// The threads are waited for blocking: the wait is about as long as running a group, and
    /// a blocked state machine task resumes at once, where a woken one waits to be scheduled.
    pub(crate) async fn run(
        &self,
        ks: &Arc<Keyspace>,
        groups: Vec<Vec<Job>>,
    ) -> Vec<(usize, Executed)> {
        let mut groups = groups.into_iter().filter(|g| !g.is_empty());
        let Some(first) = groups.next() else {
            return Vec::new();
        };
        match self {
            Self::Threads(senders) => {
                let (reply, replies) = mpsc::channel();
                let mut sent = 0;
                for (tx, group) in senders.iter().zip(groups) {
                    tx.send((group, reply.clone()))
                        .expect("apply thread running");
                    sent += 1;
                }
                drop(reply);
                let mut done = run_group(ks, first);
                for _ in 0..sent {
                    done.extend(replies.recv().expect("apply thread panicked"));
                }
                done
            }
            Self::Runtime(_) => {
                let tasks: Vec<_> = groups
                    .map(|group| {
                        let ks = ks.clone();
                        tokio::spawn(async move { run_group(&ks, group) })
                    })
                    .collect();
                let mut done = run_group(ks, first);
                for t in tasks {
                    match t.await {
                        Ok(group) => done.extend(group),
                        Err(e) => std::panic::resume_unwind(e.into_panic()),
                    }
                }
                done
            }
        }
    }
}
