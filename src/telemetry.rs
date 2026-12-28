//! Shell-owned observations. The voter never serializes a payload, waits
//! for queue space or shares storage locks with the exporter.
mod otlp;
#[cfg(test)]
mod tests;

use crate::archive::Uploader;
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    time::{Duration, Instant, SystemTime},
};

const LIMIT: usize = 128;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

#[derive(Clone, Copy)]
pub(crate) struct Recovery {
    seeded: bool,
    checkpoint: u64,
    replayed: u64,
    elapsed: Duration,
}

impl Recovery {
    pub(crate) fn new(seed: u64, origin: u64, through: u64, started: Instant) -> Self {
        Self {
            seeded: seed != 0 && seed == origin,
            checkpoint: if origin > seed { origin } else { 0 },
            replayed: through - origin,
            elapsed: started.elapsed(),
        }
    }
}

struct Source {
    cluster: Option<u64>,
    history: Option<u64>,
    member: u64,
    instance: u64,
    recovery: Recovery,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Stage {
    Quorum,
    ReplicaCommit,
    Apply,
    Archive,
}

#[derive(Clone, Copy, Debug)]
struct Event {
    stage: Stage,
    index: u64,
    observed_ns: u64,
}

struct Sample {
    observed_ns: u64,
    committed: u64,
    applied: u64,
    verified: Option<u64>,
    dropped: u64,
    events: Vec<Event>,
}

struct Progress {
    committed: AtomicU64,
    applied: AtomicU64,
    verified: Option<Arc<AtomicU64>>,
    dropped: AtomicU64,
}

pub(crate) struct Monitor {
    progress: Arc<Progress>,
    queue: SyncSender<Event>,
}

struct Reader {
    progress: Arc<Progress>,
    rx: Receiver<Event>,
    last_verified: Option<u64>,
}

impl Monitor {
    fn channel(applied: u64, verified: Option<Arc<AtomicU64>>) -> (Self, Reader) {
        let (queue, rx) = mpsc::sync_channel(LIMIT);
        let progress = Arc::new(Progress {
            committed: applied.into(),
            applied: applied.into(),
            verified,
            dropped: 0.into(),
        });
        (
            Self {
                progress: progress.clone(),
                queue,
            },
            Reader {
                progress,
                rx,
                last_verified: None,
            },
        )
    }

    pub(crate) fn start(
        cluster: Option<u64>,
        member: u64,
        archive: Option<&Uploader>,
        recovery: Recovery,
        applied: u64,
    ) -> Option<Self> {
        if std::env::var("OTEL_SDK_DISABLED").is_ok_and(|s| s.eq_ignore_ascii_case("true")) {
            return None;
        }
        let url = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4318".into());
        let Some(endpoint) = endpoint(&url) else {
            eprintln!("telemetry disabled: expected loopback HTTP collector with explicit port");
            return None;
        };
        let Ok(instance) = getrandom::u64() else {
            eprintln!("telemetry disabled: instance ID unavailable");
            return None;
        };
        let source = Source {
            cluster: cluster.or_else(|| archive.map(|a| a.source.cluster)),
            history: archive.map(|a| a.source.history),
            member,
            instance,
            recovery,
        };
        let (monitor, reader) = Self::channel(applied, archive.map(|a| a.verified.clone()));
        std::thread::Builder::new()
            .name("otlp".into())
            .spawn(move || reader.run(source, endpoint))
            .map_err(|error| eprintln!("telemetry disabled: {error}"))
            .ok()?;
        Some(monitor)
    }

    fn emit(&self, stage: Stage, index: u64) {
        if self
            .queue
            .try_send(Event {
                stage,
                index,
                observed_ns: now(),
            })
            .is_err()
        {
            self.progress.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn committed(&self, position: u64, leader: bool, entries: &[raft::eraftpb::Entry]) {
        self.progress.committed.store(position, Ordering::Release);
        for entry in entries {
            self.emit(
                if leader {
                    Stage::Quorum
                } else {
                    Stage::ReplicaCommit
                },
                entry.index,
            );
        }
    }

    pub(crate) fn applied(&self, index: u64) {
        self.progress.applied.store(index, Ordering::Release);
        self.emit(Stage::Apply, index);
    }
}

fn endpoint(url: &str) -> Option<SocketAddr> {
    url.strip_prefix("http://")?
        .trim_end_matches('/')
        .parse::<SocketAddr>()
        .ok()
        .filter(|a| a.ip().is_loopback() && a.port() != 0)
}

impl Reader {
    fn sample(&mut self) -> Sample {
        let events = self.rx.try_iter().take(LIMIT).collect();
        let p = &self.progress;
        // The archive cursor can observe a newly flushed commit before
        // the voter publishes it here. Defer that observation one cycle.
        let applied = p.applied.load(Ordering::Acquire);
        let committed = p.committed.load(Ordering::Acquire);
        let verified = p
            .verified
            .as_ref()
            .map(|n| n.load(Ordering::Acquire))
            .filter(|&v| v != u64::MAX && v <= committed);
        let mut sample = Sample {
            observed_ns: now(),
            committed,
            applied,
            verified: verified.or(self.last_verified),
            dropped: p.dropped.load(Ordering::Relaxed),
            events,
        };
        if let Some(index) = verified
            && self.last_verified != verified
        {
            self.last_verified = verified;
            if index != 0 {
                sample.events.push(Event {
                    stage: Stage::Archive,
                    index,
                    observed_ns: sample.observed_ns,
                });
            }
        }
        sample
    }

    fn run(mut self, source: Source, endpoint: SocketAddr) {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            eprintln!("telemetry disabled: no runtime");
            return;
        };
        let mut reported = 0u64;
        while Arc::strong_count(&self.progress) > 1 {
            std::thread::sleep(Duration::from_secs(1));
            let sample = self.sample();
            let lost = runtime.block_on(otlp::export(endpoint, &source, &sample));
            let total = self.progress.dropped.fetch_add(lost, Ordering::Relaxed) + lost;
            if total > 0 && (reported == 0 || total >= reported.saturating_mul(2)) {
                eprintln!("vedb.telemetry.dropped={total}");
                reported = total;
            }
        }
    }
}
