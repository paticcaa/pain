//! Node-local OTLP/HTTP receiver. Only validated control-plane records enter
//! the bounded queue. Neither the log body nor arbitrary attributes leave it.
use super::relay::{self, BATCH, Losses, Report};
use crate::error::Result;
use crate::model::{Cluster, Role, now_ms};
use crate::store::{Entry, read_json, write_json};
use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use prost::Message;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::net::{Ipv4Addr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

mod wire {
    include!(concat!(env!("OUT_DIR"), "/pain.otlp.rs"));
}

const CONTENT_TYPE: &str = "application/x-protobuf";
const MAX_BYTES: usize = 64 * 1024;
const CAPACITY: usize = 1024;

fn attribute<'a>(attrs: &'a [wire::KeyValue], key: &str) -> Option<&'a wire::any_value::Value> {
    let mut matches = attrs.iter().filter(|pair| pair.key == key);
    let value = matches.next()?.value.as_ref()?.value.as_ref()?;
    matches.next().is_none().then_some(value)
}

fn text<'a>(attrs: &'a [wire::KeyValue], key: &str) -> Option<&'a str> {
    match attribute(attrs, key)? {
        wire::any_value::Value::StringValue(value) => Some(value),
        _ => None,
    }
}

fn number(attrs: &[wire::KeyValue], key: &str) -> Option<u32> {
    match attribute(attrs, key)? {
        wire::any_value::Value::IntValue(value) => (*value).try_into().ok(),
        // Values from OTEL_RESOURCE_ATTRIBUTES are strings.
        wire::any_value::Value::StringValue(value) => value.parse().ok(),
    }
}

fn record(config: &Cluster, row: wire::LogRecord) -> Option<Report> {
    let online = match row.event_name.as_str() {
        "pain.member.offline" => false,
        "pain.member.online" => true,
        _ => return None,
    };
    let attrs = &row.attributes;
    if attrs.len() != 3 || row.dropped_attributes_count != 0 {
        return None;
    }
    let role = match text(attrs, "role")? {
        "asura" => Role::Asura,
        "oni" => Role::Oni,
        _ => return None,
    };
    let time_ms = match (row.time_unix_nano, row.observed_time_unix_nano) {
        (0, 0) => now_ms(),
        (0, observed) => observed / 1_000_000,
        (time, _) => time / 1_000_000,
    };
    let report = Report {
        deployment_id: config.deployment_id.clone(),
        cluster_id: config.cluster_id,
        name: config.name.clone(),
        time_ms: time_ms as i64,
        online,
        role,
        node_id: number(attrs, "node_id")?,
        endpoint: text(attrs, "endpoint")?.parse().ok()?,
        trace_id: row
            .trace_id
            .try_into()
            .ok()
            .map(u128::from_be_bytes)
            .filter(|id| *id != 0)
            .map(|id| format!("{id:032x}")),
        span_id: row
            .span_id
            .try_into()
            .ok()
            .map(u64::from_be_bytes)
            .filter(|id| *id != 0)
            .map(|id| format!("{id:016x}")),
    };
    report.valid(config).then_some(report)
}

pub struct Receiver {
    home: PathBuf,
    machine: String,
    host: String,
    slots: Arc<Semaphore>,
    queue: Mutex<VecDeque<Report>>,
    dropped: Losses,
}

// Retain the receiver address across daemon upgrades while Yama keeps running.
fn port(home: &Path) -> Option<u16> {
    let path = home.join("daemon/otlp-port.json");
    if path.is_symlink() || !path.is_file() {
        return None;
    }
    read_json(&path).ok().flatten().filter(|p| *p >= 1024)
}

pub(crate) fn endpoint(home: &Path) -> Option<String> {
    port(home).map(|port| format!("http://127.0.0.1:{port}/v1/logs"))
}

impl Receiver {
    pub fn bind(home: &Path, machine: &str) -> Result<(TcpListener, Arc<Self>)> {
        let saved = port(home);
        let bind = |port| TcpListener::bind((Ipv4Addr::LOCALHOST, port));
        let socket = match saved.and_then(|p| bind(p).ok()) {
            Some(socket) => socket,
            None => bind(0)?,
        };
        let addr = socket.local_addr()?;
        if saved != Some(addr.port()) {
            if saved.is_some() {
                eprintln!(
                    "Events: previous OTLP port unavailable. Running Yama instances will use {addr} on next start."
                );
            }
            write_json(&home.join("daemon/otlp-port.json"), &addr.port())?;
        }
        let receiver = Self {
            home: home.to_owned(),
            machine: machine.into(),
            host: addr.to_string(),
            slots: Arc::new(Semaphore::new(2)),
            queue: Mutex::default(),
            dropped: Losses::default(),
        };
        Ok((socket, Arc::new(receiver)))
    }

    pub fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/v1/logs", post(export))
            .with_state(self.clone())
    }

    pub fn drain(&self) -> Value {
        let reports: Vec<_> = {
            let mut queue = self.queue.lock().unwrap();
            let count = queue.len().min(BATCH);
            queue.drain(..count).collect()
        };
        json!(reports)
    }

    fn source(&self, resource: wire::Resource) -> Option<Cluster> {
        let attrs = &resource.attributes;
        if attrs.len() > 32 || text(attrs, "service.name")? != "yama" {
            return None;
        }
        let key = text(attrs, "pain.deployment.id")?;
        crate::daemon::validate_id(key).ok()?;
        let nodes = self.home.join("nodes");
        if nodes.is_symlink() {
            return None;
        }
        let config = Entry::read(nodes.join(key)).ok()?.config;
        (config.deployment_id == key
            && config.cluster_id == number(attrs, "pain.cluster.id")?
            && config.instances[0].id == text(attrs, "service.instance.id")?
            && relay::assigned(&config, &self.machine))
        .then_some(config)
    }

    fn receive(&self, request: wire::ExportLogsServiceRequest) -> Response {
        let mut reports = Vec::new();
        let mut total = 0;
        for group in request.resource_logs {
            let config = group.resource.and_then(|r| self.source(r));
            for row in group.scope_logs.into_iter().flat_map(|s| s.log_records) {
                total += 1;
                if reports.len() < BATCH
                    && let Some(report) = config.as_ref().and_then(|c| record(c, row))
                {
                    reports.push(report);
                }
            }
        }
        let accepted = {
            let mut queue = self.queue.lock().unwrap();
            let count = reports.len().min(CAPACITY - queue.len());
            queue.extend(reports.into_iter().take(count));
            count
        };
        let rejected = total - accepted;
        self.dropped
            .record(rejected, "rejected records or full daemon queue");
        let response = wire::ExportLogsServiceResponse {
            partial_success: (rejected > 0).then(|| wire::ExportLogsPartialSuccess {
                rejected_log_records: rejected as i64,
                error_message: "Invalid event, batch limit or full queue".into(),
            }),
        };
        protobuf(StatusCode::OK, response)
    }
}

fn protobuf(status: StatusCode, body: impl Message) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, CONTENT_TYPE)],
        body.encode_to_vec(),
    )
        .into_response()
}

fn failure(status: StatusCode, code: i32, message: &str) -> Response {
    protobuf(
        status,
        wire::Status {
            code,
            message: message.into(),
        },
    )
}

async fn export(State(receiver): State<Arc<Receiver>>, req: Request) -> Response {
    let headers = req.headers();
    if headers.contains_key("origin")
        || headers
            .get("host")
            .is_none_or(|v| v != receiver.host.as_str())
    {
        return failure(StatusCode::FORBIDDEN, 7, "Local exporters only");
    }
    if headers
        .get("content-type")
        .is_none_or(|v| v != CONTENT_TYPE)
        || headers
            .get("content-encoding")
            .is_some_and(|v| v != "identity")
    {
        return failure(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            3,
            "Expected binary OTLP",
        );
    }
    let Ok(slot) = receiver.slots.clone().try_acquire_owned() else {
        return failure(StatusCode::TOO_MANY_REQUESTS, 8, "Receiver busy");
    };
    let body = to_bytes(req.into_body(), MAX_BYTES);
    let body = match tokio::time::timeout(Duration::from_secs(2), body).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            return failure(
                StatusCode::PAYLOAD_TOO_LARGE,
                8,
                "Invalid or oversized body",
            );
        }
        Err(_) => return failure(StatusCode::REQUEST_TIMEOUT, 4, "Export timed out"),
    };
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        match wire::ExportLogsServiceRequest::decode(body) {
            Ok(batch) if batch.resource_logs.len() <= 32 => receiver.receive(batch),
            _ => failure(StatusCode::BAD_REQUEST, 3, "Invalid OTLP logs request"),
        }
    })
    .await
    .unwrap_or_else(|_| failure(StatusCode::INTERNAL_SERVER_ERROR, 13, "Export failed"))
}
