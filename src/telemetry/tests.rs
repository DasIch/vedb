use super::*;
use raft::eraftpb::Entry;
use serde_json::Value;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
};

#[test]
fn replay_counts_exclude_the_restored_prefix() {
    for (seed, origin, seeded, checkpoint, replayed) in [
        (0, 0, false, 0, 53),
        (42, 42, true, 0, 11),
        (0, 42, false, 42, 11),
        (17, 42, false, 42, 11),
    ] {
        let recovery = Recovery::new(seed, origin, 53, Instant::now());
        assert_eq!(
            (recovery.seeded, recovery.checkpoint, recovery.replayed),
            (seeded, checkpoint, replayed)
        );
    }
}

fn source() -> Source {
    Source {
        cluster: Some(19),
        history: Some(8),
        member: 2,
        instance: 73,
        recovery: Recovery {
            seeded: false,
            checkpoint: 42,
            replayed: 11,
            elapsed: Duration::from_micros(1234),
        },
    }
}

fn entry(index: u64) -> Entry {
    Entry {
        index,
        data: b"INSERT INTO private VALUES (21)".to_vec().into(),
        ..Default::default()
    }
}

#[test]
fn pressure_loses_only_trace_records_and_gauges_resume() {
    let (writer, mut reader) = Monitor::channel(0, None);
    for index in 1..=1000 {
        writer.committed(index, true, &[entry(index)]);
        writer.applied(index);
    }
    let sample = reader.sample();
    assert_eq!(sample.events.len(), LIMIT);
    assert_eq!(sample.dropped, 2000 - LIMIT as u64);
    assert_eq!((sample.committed, sample.applied), (1000, 1000));
    assert_eq!(sample.verified, None);
    writer.committed(1001, false, &[entry(1001)]);
    assert_eq!(reader.sample().events[0].stage, Stage::ReplicaCommit);
}

#[test]
fn collector_is_local_and_explicit() {
    assert!(endpoint("http://[::1]:4318/").is_some());
    for url in [
        "https://localhost",
        "http://192.0.2.1:8000",
        "http://127.0.0.1:0",
        "http://a:b@127.0.0.1:4318",
    ] {
        assert!(endpoint(url).is_none());
    }
}

fn capture(listener: &TcpListener, reply: &str) -> (String, Value) {
    let (mut client, _) = listener.accept().unwrap();
    let mut input = BufReader::new(&client);
    let mut first = String::new();
    input.read_line(&mut first).unwrap();
    let headers: Vec<_> = input
        .by_ref()
        .lines()
        .map(Result::unwrap)
        .take_while(|l| !l.is_empty())
        .map(|l| l.to_ascii_lowercase())
        .collect();
    assert!(headers.contains(&"content-type: application/json".to_owned()));
    let len = headers
        .iter()
        .find_map(|s| s.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut data = vec![0; len];
    input.read_exact(&mut data).unwrap();
    write!(
        client,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{reply}",
        reply.len()
    )
    .unwrap();
    assert!(!String::from_utf8_lossy(&data).contains("private"));
    (first, serde_json::from_slice(&data).unwrap())
}

#[tokio::test]
async fn collector_matches_in_memory_observations_and_reports_rejections() {
    let archive = Arc::new(AtomicU64::new(u64::MAX));
    let (writer, mut reader) = Monitor::channel(8, Some(archive.clone()));
    writer.committed(9, true, &[entry(9)]);
    let paused = reader.sample();
    assert_eq!(
        (paused.committed, paused.applied, paused.verified),
        (9, 8, None)
    );
    archive.store(9, Ordering::Release);
    let caught_up = reader.sample();
    assert_eq!((caught_up.applied, caught_up.verified), (8, Some(9)));
    writer.applied(9);
    writer.committed(10, true, &[entry(10)]);
    writer.applied(10);
    let lagged = reader.sample();
    assert_eq!(
        (lagged.committed, lagged.applied, lagged.verified),
        (10, 10, Some(9))
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let collector = std::thread::spawn(move || {
        let mut results = vec![];
        for _ in 0..3 {
            let (metric_path, m) = capture(&listener, "{}");
            assert!(metric_path.starts_with("POST /v1/metrics "));
            let (trace_path, t) = capture(&listener, r#"{"partialSuccess":{"rejectedSpans":"1"}}"#);
            assert!(trace_path.starts_with("POST /v1/traces "));
            results.push((m, t));
        }
        results
    });
    let samples = [paused, caught_up, lagged];
    for sample in &samples {
        assert_eq!(otlp::export(address, &source(), sample).await, 1);
    }
    let mut root = None;
    for (sample, (m, t)) in samples.iter().zip(collector.join().unwrap()) {
        let group = &m["resourceMetrics"][0];
        assert_eq!(group["resource"], t["resourceSpans"][0]["resource"]);
        assert_eq!(group["scopeMetrics"][0]["scope"]["version"], "1");
        let points = group["scopeMetrics"][0]["metrics"].as_array().unwrap();
        let get = |name| {
            points.iter().find(|p| p["name"] == name).map(|p| {
                let point = &p["gauge"]["dataPoints"][0];
                assert_eq!(point["timeUnixNano"], sample.observed_ns.to_string());
                assert!(point.get("attributes").is_none());
                point["asInt"].as_str().unwrap().parse::<u64>().unwrap()
            })
        };
        assert_eq!(get("vedb.raft.committed"), Some(sample.committed));
        assert_eq!(get("vedb.raft.applied"), Some(sample.applied));
        assert_eq!(get("vedb.archive.verified"), sample.verified);
        assert_eq!(
            get("vedb.archive.known"),
            Some(u64::from(sample.verified.is_some()))
        );
        assert_eq!(get("vedb.recovery.replayed"), Some(11));
        assert_eq!(get("vedb.recovery.seeded"), Some(0));
        assert_eq!(get("vedb.recovery.checkpoint"), Some(42));
        assert_eq!(get("vedb.recovery.duration"), Some(1234));
        let spans = t["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .unwrap();
        assert_eq!(spans.len(), sample.events.len());
        for (span, event) in spans.iter().zip(&sample.events) {
            assert_eq!(span["startTimeUnixNano"], event.observed_ns.to_string());
            assert_eq!(
                span["attributes"][0]["value"]["stringValue"],
                event.index.to_string()
            );
            if event.stage == Stage::Quorum {
                root = Some((span["traceId"].clone(), span["spanId"].clone()));
            } else {
                assert_eq!(
                    Some((span["traceId"].clone(), span["parentSpanId"].clone())),
                    root
                );
            }
        }
    }
    assert_eq!(otlp::export(address, &source(), &reader.sample()).await, 8);
}
