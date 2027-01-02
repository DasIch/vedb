//! Primary-only logical replication sessions. Slot grants reside in the
//! TLS login registry, keyed by immutable slot and relation identities.
use super::*;
use tokio::time::{Instant, timeout, timeout_at};

const STATUS_TIMEOUT: Duration = Duration::from_secs(60);
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use vedb::{
    Publication, SlotReply, SlotRequest,
    sql::{Field, Scalar, Type},
};

static ACTIVE: std::sync::Mutex<BTreeSet<u64>> = std::sync::Mutex::new(BTreeSet::new());
struct Active(u64);
pub(super) fn active(id: u64) -> bool {
    ACTIVE.lock().unwrap().contains(&id)
}
impl Active {
    fn acquire(id: u64) -> Option<Self> {
        ACTIVE.lock().unwrap().insert(id).then(|| Self(id))
    }
}
impl Drop for Active {
    fn drop(&mut self) {
        ACTIVE.lock().unwrap().remove(&self.0);
    }
}

fn lsn(index: u64) -> String {
    format!("{:X}/{:X}", index >> 32, index as u32)
}
fn parse_lsn(txt: &str) -> Option<u64> {
    let (a, b) = txt.split_once('/')?;
    let word = |s: &str| {
        (s.len() <= 8 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .then(|| u32::from_str_radix(s, 16).ok())
            .flatten()
    };
    let mut bytes = [0; 8];
    bytes[..4].copy_from_slice(&word(a)?.to_be_bytes());
    bytes[4..].copy_from_slice(&word(b)?.to_be_bytes());
    Some(u64::from_be_bytes(bytes))
}

fn start(cmd: &str, p: &Publication) -> Option<u64> {
    let prefix = format!("START_REPLICATION SLOT \"vedb_{}\" LOGICAL ", p.slot);
    let (at, options) = cmd.strip_prefix(&prefix)?.split_once(" (")?;
    let expected = format!("\"proto_version\" '1', \"publication_names\" '{}'", p.name);
    let rest = options.strip_prefix(&expected)?;
    if !matches!(rest, ")" | ", \"messages\" 'true')") {
        return None;
    }
    parse_lsn(at)
}

async fn row(conn: &mut Connection, values: &[(&str, Type, String)], tag: &[u8]) -> io::Result<()> {
    let fields = values
        .iter()
        .map(|(name, ty, _)| Field {
            name: (*name).into(),
            ty: *ty,
        })
        .collect::<Vec<_>>();
    let data = values
        .iter()
        .map(|(_, _, s)| Scalar::Text(s.clone()))
        .collect::<Vec<_>>();
    send(conn, b'T', &protocol::description(&fields, &[]).1).await?;
    send(conn, b'D', &protocol::data_row(&fields, &data, &[]).1).await?;
    send(conn, b'C', tag).await
}

pub(super) fn control(sql: &str, state: &Session) -> Option<SlotRequest> {
    let s = sql.trim().trim_end_matches(';');
    if s.eq_ignore_ascii_case("SELECT * FROM vedb_slot_snapshot()") {
        return Some(SlotRequest::Snapshot(state.publication()?.slot));
    }
    if s.eq_ignore_ascii_case("SELECT * FROM vedb_create_logical_slot()") {
        return Some(SlotRequest::Create);
    }
    let id = s
        .strip_prefix("SELECT vedb_drop_logical_slot('vedb_")?
        .strip_suffix("')")?
        .parse()
        .ok()?;
    Some(SlotRequest::Drop(id))
}

pub(super) async fn execute_control(
    conn: &mut Connection,
    db: &Server,
    state: &mut Session,
    request: SlotRequest,
) -> Result<(), extended::Failure> {
    let snapshot = matches!(request, SlotRequest::Snapshot(_));
    let mut output = db.execute_in(state, request).await?;
    if snapshot {
        let slot = output
            .slot
            .take()
            .ok_or_else(|| io::Error::other("missing snapshot"))?;
        row(
            conn,
            &[("lsn", Type::Text, lsn(slot.through))],
            b"SELECT 1\0",
        )
        .await?;
        return Ok(());
    }
    if let Some(slot) = output.slot.take() {
        row(
            conn,
            &[
                ("slot_name", Type::Name, format!("vedb_{}", slot.id)),
                ("lsn", Type::Text, lsn(slot.through)),
            ],
            b"SELECT 1\0",
        )
        .await?;
    } else {
        row(
            conn,
            &[("vedb_drop_logical_slot", Type::Bool, "t".into())],
            b"SELECT 1\0",
        )
        .await?;
    }
    Ok(())
}

const CONTROL_BYTES: u32 = 16 * 1024;
const COPY_BYTES: u32 = 3 * 1024 * 1024;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) async fn serve(
    conn: Connection,
    db: &Server,
    mut state: Session,
    pool: &tokio::sync::Semaphore,
    p: Arc<Publication>,
    system: u64,
) -> io::Result<()> {
    run(conn, pool, p, system, (db, &mut state)).await
}

trait SlotSource {
    fn request(
        &mut self,
        request: SlotRequest,
    ) -> impl Future<Output = io::Result<Option<Box<SlotReply>>>> + Send;
}

impl SlotSource for (&Server, &mut Session) {
    async fn request(&mut self, request: SlotRequest) -> io::Result<Option<Box<SlotReply>>> {
        Ok(self
            .0
            .execute_in(self.1, request)
            .await
            .map_err(|e| io::Error::other(e.message))?
            .slot
            .take())
    }
}

async fn run(
    mut conn: Connection,
    pool: &tokio::sync::Semaphore,
    p: Arc<Publication>,
    system: u64,
    mut execute: impl SlotSource,
) -> io::Result<()> {
    let Ok(_control) = pool.try_acquire_many(CONTROL_BYTES) else {
        return timeout(
            CONTROL_TIMEOUT,
            reject(
                &mut conn,
                b"SFATAL\0C53300\0Mforeground memory exhausted\0\0",
            ),
        )
        .await?;
    };
    timeout(CONTROL_TIMEOUT, startup(&mut conn)).await??;
    let mut transaction = false;
    loop {
        let (tag, body) = timeout(CONTROL_TIMEOUT, async {
            send(&mut conn, b'Z', if transaction { b"T" } else { b"I" }).await?;
            conn.flush().await?;
            Ok::<_, io::Error>((conn.read_u8().await?, payload(&mut conn, 8192).await?))
        })
        .await??;
        if tag == b'X' && body.is_empty() {
            return Ok(());
        }
        let cmd = std::ffi::CStr::from_bytes_with_nul(&body)
            .ok()
            .and_then(|s| s.to_str().ok())
            .filter(|_| tag == b'Q')
            .ok_or_else(|| io::Error::other("expected replication command"))?
            .trim()
            .trim_end_matches(';');
        let info = match execute.request(SlotRequest::Inspect(p.clone())).await {
            Ok(Some(info)) => info,
            Ok(None) => return Err(io::Error::other("missing slot")),
            Err(e) => {
                transaction = false;
                timeout(
                    CONTROL_TIMEOUT,
                    send(
                        &mut conn,
                        b'E',
                        format!("SERROR\0C55000\0M{e}\0\0").as_bytes(),
                    ),
                )
                .await??;
                continue;
            }
        };
        enum Control {
            Exit,
            Next,
            Start(u64),
        }
        let at = timeout(CONTROL_TIMEOUT, async {
            match cmd {
                "BEGIN" if !transaction => {
                    transaction = true;
                    send(&mut conn, b'C', b"BEGIN\0").await?;
                }
                "COMMIT" if transaction => {
                    transaction = false;
                    send(&mut conn, b'C', b"COMMIT\0").await?;
                }
                "select pg_is_in_recovery()" => {
                    row(
                        &mut conn,
                        &[("pg_is_in_recovery", Type::Bool, "f".into())],
                        b"SELECT 1\0",
                    )
                    .await?
                }
                _ if cmd
                    == format!(
                        "SELECT puballtables FROM pg_publication WHERE pubname = '{}'",
                        p.name
                    ) =>
                {
                    row(
                        &mut conn,
                        &[("puballtables", Type::Bool, "f".into())],
                        b"SELECT 1\0",
                    )
                    .await?
                }
                "IDENTIFY_SYSTEM" if !transaction => {
                    row(
                        &mut conn,
                        &[
                            ("systemid", Type::Text, system.to_string()),
                            ("timeline", Type::Int4, "1".into()),
                            ("xlogpos", Type::Text, lsn(info.through)),
                            ("dbname", Type::Text, "postgres".into()),
                        ],
                        b"IDENTIFY_SYSTEM\0",
                    )
                    .await?
                }
                _ => {
                    let Some(at) = start(cmd, &p).filter(|at| {
                        !transaction
                            && *at <= info.through
                            && (*at == 0 || *at >= info.acknowledged)
                    }) else {
                        reject(
                            &mut conn,
                            b"SFATAL\0C0A000\0Munsupported replication command or position\0\0",
                        )
                        .await?;
                        return Ok::<_, io::Error>(Control::Exit);
                    };
                    return Ok(Control::Start(at));
                }
            }
            Ok(Control::Next)
        })
        .await??;
        let at = match at {
            Control::Exit => return Ok(()),
            Control::Next => continue,
            Control::Start(at) => at,
        };
        let Some(_active) = Active::acquire(p.slot) else {
            return timeout(
                CONTROL_TIMEOUT,
                reject(
                    &mut conn,
                    b"SFATAL\0C55006\0Mlogical slot already active\0\0",
                ),
            )
            .await?;
        };
        // Pins up to one retention window, a batch vector and an expanded text batch.
        let Ok(_credit) = pool.try_acquire_many(COPY_BYTES) else {
            return timeout(
                CONTROL_TIMEOUT,
                reject(
                    &mut conn,
                    b"SFATAL\0C53300\0Mforeground memory exhausted\0\0",
                ),
            )
            .await?;
        };
        timeout(CONTROL_TIMEOUT, async {
            send(&mut conn, b'W', &[0, 0, 0]).await?;
            conn.flush().await
        })
        .await??;
        if let Err(e) = copy(
            &mut conn,
            &mut execute,
            &p,
            at.max(info.acknowledged),
            info.acknowledged,
        )
        .await
        {
            return timeout(Duration::from_secs(5), fatal(&mut conn, e)).await?;
        }
    }
}

async fn fatal(conn: &mut Connection, error: io::Error) -> io::Result<()> {
    // Never append an error frame after a partial network write.
    if error.kind() != ErrorKind::Other {
        return Err(error);
    }
    reject(conn, format!("SFATAL\0C55000\0M{error}\0\0").as_bytes()).await?;
    conn.shutdown().await
}

fn timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
        - 946684800000000
}

async fn data(conn: &mut Connection, at: u64, time: i64, message: &[u8]) -> io::Result<()> {
    let mut frame = vec![b'w'];
    frame.extend(at.to_be_bytes());
    frame.extend(at.to_be_bytes());
    frame.extend(time.to_be_bytes());
    frame.extend(message);
    send(conn, b'd', &frame).await
}

async fn transaction(conn: &mut Connection, slot: &SlotReply, p: &Publication) -> io::Result<()> {
    let at = slot.through;
    let time = timestamp();
    let mut begin = vec![b'B'];
    begin.extend(at.to_be_bytes());
    begin.extend(time.to_be_bytes());
    begin.extend((3 + (at % (u32::MAX as u64 - 2)) as u32).to_be_bytes());
    data(conn, at, time, &begin).await?;
    // A Relation message causes a schema refresh in stock consumers.
    // Keep at most one descriptor, scoped to this transaction so a new
    // stream always gets metadata. Compare the entire frame to retain DDL.
    let mut relation = Vec::new();
    for batch in &slot.batches {
        for frame in p.pgoutput(batch).map_err(io::Error::other)? {
            if frame.first() == Some(&b'R') {
                if frame == relation {
                    continue;
                }
                data(conn, at, time, &frame).await?;
                relation = frame;
            } else {
                data(conn, at, time, &frame).await?;
            }
        }
    }
    let mut commit = vec![b'C', 0];
    commit.extend(at.to_be_bytes());
    commit.extend(at.to_be_bytes());
    commit.extend(time.to_be_bytes());
    data(conn, at, time, &commit).await?;
    conn.flush().await
}

fn feedback(data: &[u8], sent: u64) -> io::Result<(u64, bool)> {
    if data.len() != 34 || data[0] != b'r' || data[33] > 1 {
        return Err(io::Error::other("invalid standby status update"));
    }
    let flush = u64::from_be_bytes(data[9..17].try_into().unwrap());
    if flush > sent {
        return Err(io::Error::other("feedback beyond stream"));
    }
    Ok((flush, data[33] == 1))
}

async fn keepalive(conn: &mut Connection, sent: u64, request: bool) -> io::Result<()> {
    let mut frame = vec![b'k'];
    frame.extend(sent.to_be_bytes());
    frame.extend(timestamp().to_be_bytes());
    frame.push(request as u8);
    send(conn, b'd', &frame).await?;
    conn.flush().await
}

async fn wait_peer(
    conn: &mut Connection,
    sent: u64,
    next: Instant,
    heartbeat: &mut tokio::time::Interval,
    deadline: Instant,
) -> io::Result<Peer> {
    if Instant::now() >= deadline {
        return Err(ErrorKind::TimedOut.into());
    }
    timeout_at(deadline, peer(conn, sent, next, heartbeat)).await?
}

async fn peer(
    conn: &mut Connection,
    sent: u64,
    next: Instant,
    heartbeat: &mut tokio::time::Interval,
) -> io::Result<Peer> {
    loop {
        // Only a cancel-safe single-byte read competes with the timers.
        let tag = tokio::select! {
            tag=conn.read_u8()=>tag?,
            _=heartbeat.tick()=>{keepalive(conn,sent,true).await?;continue;}
            _=tokio::time::sleep_until(next)=>return Ok(Peer::Poll),
        };
        let body = payload(conn, 38).await?;
        if tag == b'c' && body.is_empty() {
            send(conn, b'c', &[]).await?;
            send(conn, b'C', b"COPY 0\0").await?;
            conn.flush().await?;
            return Ok(Peer::Done);
        }
        if tag != b'd' {
            return Err(io::Error::other("expected CopyData"));
        }
        let (flush, reply) = feedback(&body, sent)?;
        if reply {
            keepalive(conn, sent, false).await?;
        }
        return Ok(Peer::Status(flush));
    }
}

enum Peer {
    Poll,
    Done,
    Status(u64),
}

async fn copy(
    conn: &mut Connection,
    execute: &mut impl SlotSource,
    p: &Arc<Publication>,
    mut sent: u64,
    mut ack: u64,
) -> io::Result<()> {
    let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
    heartbeat.tick().await;
    let mut next = Instant::now();
    // Polling and outgoing traffic never renew the consumer's lease.
    let mut deadline = next + STATUS_TIMEOUT;
    loop {
        match wait_peer(conn, sent, next, &mut heartbeat, deadline).await? {
            Peer::Done => return Ok(()),
            Peer::Poll => {
                let slot = execute
                    .request(SlotRequest::Stream(p.clone(), sent))
                    .await?
                    .ok_or_else(|| io::Error::other("missing slot"))?;
                let idle = slot.through == sent;
                if !slot.batches.is_empty() {
                    timeout_at(deadline, transaction(conn, &slot, p)).await??;
                }
                sent = slot.through;
                next = Instant::now();
                if idle {
                    next += Duration::from_millis(100);
                }
            }
            Peer::Status(flush) => {
                deadline = Instant::now() + STATUS_TIMEOUT;
                if flush > ack {
                    execute
                        .request(SlotRequest::Feedback(p.clone(), flush))
                        .await?;
                    ack = flush;
                }
            }
        }
    }
}

#[tokio::test]
async fn pgoutput_stalled_consumer_releases_slot() {
    for capacity in [1, 1024] {
        let (socket, _silent) = tokio::io::duplex(capacity);
        let mut conn: Connection = BufWriter::new(Box::new(socket));
        let mut heartbeat = tokio::time::interval(Duration::from_millis(10));
        let id = 212;
        let result = async {
            let _guard = Active::acquire(id).unwrap();
            let start = Instant::now();
            wait_peer(
                &mut conn,
                1,
                start + Duration::from_secs(1),
                &mut heartbeat,
                start + Duration::from_millis(40),
            )
            .await
        }
        .await;
        assert!(result.is_err_and(|e| e.kind() == ErrorKind::TimedOut));
        assert!(Active::acquire(id).is_some());
    }
}

#[test]
fn pgoutput_command_is_bound_to_login_and_slot() {
    let p = Publication {
        slot: 123,
        name: "vedb_pub".into(),
        tables: [(16384, "items".into())].into(),
    };
    let command = r#"START_REPLICATION SLOT "vedb_123" LOGICAL F/17DCDE8 ("proto_version" '1', "publication_names" 'vedb_pub', "messages" 'true')"#;
    let at = start(command, &p).unwrap();
    assert_eq!(lsn(at), "F/17DCDE8");
    assert_eq!(parse_lsn("FFFFFFFF/FFFFFFFF"), Some(u64::MAX));
    for invalid in [
        "+1/2",
        "1/+2",
        "000000001/2",
        "1/000000000",
        "/1",
        "1/",
        "1/2/3",
    ] {
        assert!(parse_lsn(invalid).is_none(), "{invalid}");
    }
    for (good, bad) in [
        ("123", "122"),
        ("vedb_pub", "other"),
        ("'1'", "'2'"),
        ("LOGICAL", "PHYSICAL"),
        ("F/", "100000000/"),
        ("17DCDE8", "-1"),
        ("true", "false"),
    ] {
        assert!(start(&command.replace(good, bad), &p).is_none());
    }
    let guard = Active::acquire(p.slot).unwrap();
    assert!(active(p.slot) && Active::acquire(p.slot).is_none());
    drop(guard);
    assert!(!active(p.slot));
}

#[test]
fn pgoutput_feedback_advances_only_flushed_positions() {
    let mut status = [0; 34];
    status[0] = b'r';
    status[1..9].copy_from_slice(&200u64.to_be_bytes());
    status[9..17].copy_from_slice(&195u64.to_be_bytes());
    status[17..25].copy_from_slice(&190u64.to_be_bytes());
    status[33] = 1;
    assert_eq!(feedback(&status, 200).unwrap(), (195, true));
    assert_eq!(feedback(&status, 195).unwrap(), (195, true));
    assert!(feedback(&status, 194).is_err());
    for end in 0..34 {
        assert!(feedback(&status[..end], 200).is_err());
    }
    status[33] = 2;
    assert!(feedback(&status, 200).is_err());
    status[33] = 0;
    assert_eq!(feedback(&status, 200).unwrap(), (195, false));
    status[0] = b'h';
    assert!(feedback(&status, 200).is_err());
}

#[tokio::test]
async fn pgoutput_only_reserves_stream_memory_during_copy() {
    let (socket, mut client) = tokio::io::duplex(8192);
    let pool = tokio::sync::Semaphore::new((CONTROL_BYTES + COPY_BYTES) as usize);
    let p = Arc::new(Publication {
        slot: 222,
        name: "pub".into(),
        tables: Default::default(),
    });
    struct Idle;
    impl SlotSource for Idle {
        async fn request(&mut self, _: SlotRequest) -> io::Result<Option<Box<SlotReply>>> {
            Ok(Some(Box::new(SlotReply {
                id: 222,
                through: 1,
                acknowledged: 1,
                restart: 2,
                pinned_bytes: 0,
                batches: vec![],
            })))
        }
    }
    let server = run(BufWriter::new(Box::new(socket)), &pool, p, 1, Idle);
    let probe = async {
        let mut started = false;
        for (tag, free) in [(b'Z', COPY_BYTES), (b'W', 0), (b'Z', COPY_BYTES)] {
            for i in 0..12 {
                let t = client.read_u8().await.unwrap();
                let n = client.read_u32().await.unwrap();
                client
                    .read_exact(&mut vec![0; n as usize - 4])
                    .await
                    .unwrap();
                if i == 11 {
                    assert_eq!(t, tag);
                }
                if t == tag {
                    break;
                }
            }
            assert_eq!(pool.available_permits(), free as usize);
            if tag == b'W' {
                send(&mut client, b'c', &[]).await.unwrap();
            } else if !active(222) && free > 0 {
                if !started {
                    send(&mut client,b'Q',b"START_REPLICATION SLOT \"vedb_222\" LOGICAL 0/0 (\"proto_version\" '1', \"publication_names\" 'pub')\0").await.unwrap();
                    started = true;
                } else {
                    send(&mut client, b'X', &[]).await.unwrap();
                }
            }
        }
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, probe).0.unwrap()
    })
    .await
    .unwrap();
    assert_eq!(
        pool.available_permits(),
        (CONTROL_BYTES + COPY_BYTES) as usize
    );
}

#[cfg(test)]
mod tests;
