//! OTLP/HTTP JSON to a local collector. All values originate in the
//! closed telemetry vocabulary, including attributes on error paths.
use super::{Event, Sample, Source, Stage};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, time::Duration};

fn attr(key: &str, value: impl ToString) -> Value {
    json!({"key": key, "value": {"stringValue": value.to_string()}})
}

fn resource(source: &Source) -> Value {
    let identity = |n: Option<u64>| n.map_or_else(|| "unknown".into(), |n| n.to_string());
    json!({"attributes":[
        attr("service.name", "vedb"),
        attr("service.instance.id", format!("{:016x}", source.instance)),
        attr("vedb.cluster", identity(source.cluster)),
        attr("vedb.history", identity(source.history)),
        attr("vedb.member", source.member)
    ]})
}

fn scope() -> Value {
    json!({"name":"vedb","version":"1"})
}

fn metrics(source: &Source, sample: &Sample) -> Value {
    let gauge = |name: &str, unit: &str, value: u64| {
        json!({"name": name, "unit":unit, "gauge":{"dataPoints":[{
            "timeUnixNano":sample.observed_ns.to_string(), "asInt":value.to_string()
        }]}})
    };
    let recovery = source.recovery;
    let mut measurements = vec![
        gauge("vedb.raft.committed", "{entry}", sample.committed),
        gauge("vedb.raft.applied", "{entry}", sample.applied),
        gauge(
            "vedb.archive.known",
            "1",
            u64::from(sample.verified.is_some()),
        ),
        gauge("vedb.telemetry.dropped", "{record}", sample.dropped),
        gauge("vedb.recovery.replayed", "{entry}", recovery.replayed),
        gauge("vedb.recovery.checkpoint", "{entry}", recovery.checkpoint),
        gauge("vedb.recovery.seeded", "1", u64::from(recovery.seeded)),
        gauge(
            "vedb.recovery.duration",
            "us",
            recovery.elapsed.as_micros() as u64,
        ),
    ];
    if let Some(position) = sample.verified {
        measurements.push(gauge("vedb.archive.verified", "{entry}", position));
    }
    json!({"resourceMetrics":[{"resource":resource(source),
        "scopeMetrics":[{"scope":scope(), "metrics":measurements}]}]})
}

fn span(source: &Source, event: &Event) -> Value {
    // Committed positions are immutable within a history. Derive shared
    // context without changing peer messages or the persisted format.
    let mut hash = Sha256::new();
    for n in [
        source.cluster.unwrap_or(source.instance),
        source.history.unwrap_or(0),
        event.index,
    ] {
        hash.update(n.to_be_bytes());
    }
    let hex = |hash: Sha256| {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(64);
        for byte in hash.finalize() {
            write!(out, "{byte:02x}").unwrap();
        }
        out
    };
    let digest = hex(hash.clone());
    let root = &digest[32..48];
    hash.update(source.instance.to_be_bytes());
    let local = hex(hash);
    let (name, id, parent) = match event.stage {
        Stage::Quorum => ("vedb.raft.commit", root, None),
        Stage::ReplicaCommit => ("vedb.raft.receive_commit", &local[..16], Some(root)),
        Stage::Apply => ("vedb.raft.apply", &local[16..32], Some(root)),
        Stage::Archive => ("vedb.archive.observe", &local[32..48], Some(root)),
    };
    let time = event.observed_ns.to_string();
    let mut result = json!({"name": name, "traceId":&digest[..32], "spanId":id, "kind":1,
        "startTimeUnixNano": time, "endTimeUnixNano":time,
        "attributes":[attr("vedb.raft.index",event.index)]});
    if let Some(parent) = parent {
        result["parentSpanId"] = json!(parent);
    }
    result
}

fn traces(source: &Source, sample: &Sample) -> Value {
    let spans: Vec<_> = sample
        .events
        .iter()
        .map(|event| span(source, event))
        .collect();
    json!({"resourceSpans":[{"resource":resource(source),
        "scopeSpans":[{"scope":scope(), "spans":spans}]}]})
}

async fn send(address: SocketAddr, signal: &str, body: Value) -> Option<u64> {
    let stream = tokio::net::TcpStream::connect(address).await.ok()?;
    let (mut client, connection) = http1::handshake(TokioIo::new(stream)).await.ok()?;
    let request = Request::post(format!("/v1/{signal}"))
        .header("Host", address.to_string())
        .header("Content-Type", "application/json")
        .header("Connection", "close")
        .body(Full::new(Bytes::from(body.to_string())))
        .ok()?;
    let response = async {
        let response = client.send_request(request).await.ok()?;
        if response.status() != 200 {
            return None;
        }
        let bytes = Limited::new(response.into_body(), 4096)
            .collect()
            .await
            .ok()?
            .to_bytes();
        let reply: Value = serde_json::from_slice(&bytes).ok()?;
        let partial = reply.as_object()?.get("partialSuccess");
        let field = if signal == "metrics" {
            "rejectedDataPoints"
        } else {
            "rejectedSpans"
        };
        match partial.and_then(|p| p.get(field)) {
            Some(n) => n.as_u64().or_else(|| n.as_str()?.parse().ok()),
            None => Some(0),
        }
    };
    // Drive both futures in this task. Timeout cancels the connection
    // itself, even when a collector never finishes a response.
    tokio::pin!(response);
    tokio::select! {
        result = &mut response => result,
        _ = connection => response.await,
    }
}

async fn deliver(address: SocketAddr, signal: &str, body: Value, count: u64) -> u64 {
    tokio::time::timeout(Duration::from_millis(500), send(address, signal, body))
        .await
        .ok()
        .flatten()
        .unwrap_or(count)
        .min(count)
}

pub(super) async fn export(address: SocketAddr, source: &Source, sample: &Sample) -> u64 {
    let mut lost = deliver(
        address,
        "metrics",
        metrics(source, sample),
        7 + u64::from(sample.verified.is_some()),
    )
    .await;
    if !sample.events.is_empty() {
        lost += deliver(
            address,
            "traces",
            traces(source, sample),
            sample.events.len() as u64,
        )
        .await;
    }
    lost
}
