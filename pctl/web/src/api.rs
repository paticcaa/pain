//! Convert typed HTTP operations to an allowlisted argv, never to shell code.
use super::Console;
use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, net::Ipv4Addr, process::Command};

type Reply = (StatusCode, Json<Value>);

fn fail(status: StatusCode, message: &str) -> Reply {
    (
        status,
        Json(
            json!({"api_version":1,"ok":false,"error":{"code":"request_failed","message":message}}),
        ),
    )
}

fn invalid() -> Reply {
    fail(StatusCode::BAD_REQUEST, "Invalid action or identifier")
}

fn ident(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_alphanumeric())
        && s.len() <= 48
        && s.bytes()
            .all(|x| x.is_ascii_alphanumeric() || matches!(x, b'_' | b'-'))
}

impl Console {
    async fn call(self, args: Vec<String>) -> Reply {
        let Ok(permit) = self.clients.try_acquire_owned() else {
            return fail(StatusCode::TOO_MANY_REQUESTS, "Console is busy");
        };
        // Re-exec this distribution even when a new pctl has been installed.
        // A detached browser does not cancel its cluster operation.
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            Command::new("/proc/self/exe")
                .env("PCTL_HOME", self.home)
                .env("PCTL_CORE_DIR", self.core)
                .arg("--json")
                .args(args)
                .output()
        })
        .await;
        let Ok(Ok(output)) = result else {
            return fail(StatusCode::BAD_GATEWAY, "Cannot invoke pctl");
        };
        let Ok(data) = serde_json::from_slice::<Value>(&output.stdout) else {
            return fail(StatusCode::BAD_GATEWAY, "Invalid pctl response");
        };
        if data["api_version"] != 1 || data["ok"].as_bool() != Some(output.status.success()) {
            return fail(StatusCode::BAD_GATEWAY, "Incompatible pctl JSON protocol");
        }
        let code = match data["error"]["code"].as_str() {
            Some("invalid_argument") => StatusCode::BAD_REQUEST,
            Some("not_found") => StatusCode::NOT_FOUND,
            Some("conflict" | "confirmation_required") => StatusCode::CONFLICT,
            _ if output.status.success() => StatusCode::OK,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (code, Json(data))
    }
}

pub async fn version(State(app): State<Console>) -> Reply {
    let monitoring = app.monitoring;
    let mut result = app.call(vec!["version".into()]).await;
    if result.0.is_success() {
        result.1.0["data"]["monitoring"] = json!(monitoring);
    }
    result
}

pub async fn list(State(app): State<Console>) -> Reply {
    app.call(vec!["cluster".into(), "list".into()]).await
}

pub async fn show(State(app): State<Console>, Path(name): Path<String>) -> Reply {
    if !ident(&name) {
        return invalid();
    }
    app.call(vec!["cluster".into(), "show".into(), name]).await
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Form {
    name: String,
    host: Option<Ipv4Addr>,
    tracing: Option<bool>,
    devas: Option<u16>,
    manusyas: Option<u16>,
    ports: BTreeMap<String, u16>,
    confirm: Option<String>,
}

impl Form {
    fn settings(&self, args: &mut Vec<String>) {
        if let Some(host) = self.host {
            args.push(format!("--host={host}"));
        }
        if let Some(enabled) = self.tracing {
            args.push(format!("--tracing={enabled}"));
        }
        if let Some(n) = self.devas {
            args.push(format!("--devas={n}"));
        }
        if let Some(n) = self.manusyas {
            args.push(format!("--manusyas={n}"));
        }
        for (id, port) in &self.ports {
            args.push(format!("--port={id}={port}"));
        }
    }

    fn confirmation(&self, args: &mut Vec<String>) {
        if let Some(value) = &self.confirm {
            args.push(format!("--confirm={value}"));
        }
    }
}

pub async fn create(State(app): State<Console>, Json(form): Json<Form>) -> Reply {
    if !ident(&form.name) {
        return invalid();
    }
    let mut args = vec!["cluster".into(), "create".into(), form.name.clone()];
    form.settings(&mut args);
    app.call(args).await
}

pub async fn cluster_action(
    State(app): State<Console>,
    Path((name, action)): Path<(String, String)>,
    Json(form): Json<Form>,
) -> Reply {
    if !ident(&name) {
        return invalid();
    }
    let mut args = vec!["cluster".into(), action.clone(), name];
    match action.as_str() {
        "copy" if ident(&form.name) => args.push(form.name),
        "edit" => form.settings(&mut args),
        "deploy" | "start" => (),
        "stop" | "delete" => form.confirmation(&mut args),
        _ => return invalid(),
    }
    app.call(args).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolForm {
    name: String,
    replicas: Option<u32>,
    #[serde(default)]
    split_keys: Vec<String>,
}

pub async fn create_pool(
    State(app): State<Console>,
    Path(cluster): Path<String>,
    Json(form): Json<PoolForm>,
) -> Reply {
    if !ident(&cluster) || !ident(&form.name) {
        return invalid();
    }
    let mut args = vec![
        "pool".into(),
        "create".into(),
        form.name,
        "--cluster".into(),
        cluster,
    ];
    if let Some(count) = form.replicas {
        args.push(format!("--replicas={count}"));
    }
    for key in form.split_keys {
        args.push(format!("--split-key={key}"));
    }
    app.call(args).await
}

pub async fn list_pools(State(app): State<Console>, Path(cluster): Path<String>) -> Reply {
    if !ident(&cluster) {
        return invalid();
    }
    app.call(vec![
        "pool".into(),
        "list".into(),
        "--cluster".into(),
        cluster,
    ])
    .await
}

pub async fn show_pool(
    State(app): State<Console>,
    Path((cluster, name)): Path<(String, String)>,
) -> Reply {
    if !ident(&cluster) || !ident(&name) {
        return invalid();
    }
    app.call(vec![
        "pool".into(),
        "show".into(),
        name,
        "--cluster".into(),
        cluster,
    ])
    .await
}

pub async fn instance_action(
    State(app): State<Console>,
    Path((name, id, action)): Path<(String, String, String)>,
    Json(form): Json<Form>,
) -> Reply {
    if !ident(&name) || !ident(&id) || !matches!(action.as_str(), "start" | "stop" | "restart") {
        return invalid();
    }
    let mut args = vec!["instance".into(), action, id, "--cluster".into(), name];
    form.confirmation(&mut args);
    app.call(args).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogOptions {
    source: Option<String>,
    tail: Option<u16>,
}

pub async fn logs(
    State(app): State<Console>,
    Path((name, id)): Path<(String, String)>,
    Query(opts): Query<LogOptions>,
) -> Reply {
    if !ident(&name) || !ident(&id) {
        return invalid();
    }
    let mut args = vec![
        "instance".into(),
        "logs".into(),
        id,
        "--cluster".into(),
        name,
    ];
    if let Some(source) = opts.source {
        args.push(format!("--source={source}"));
    }
    if let Some(tail) = opts.tail {
        args.push(format!("--tail={tail}"));
    }
    app.call(args).await
}

#[test]
fn edit_forwards_explicit_false_and_omits_unspecified_settings() {
    let form: Form = serde_json::from_value(json!({
        "tracing": false,
        "ports": {"deva-1": 8501}
    }))
    .unwrap();
    let mut args = Vec::new();
    form.settings(&mut args);
    assert_eq!(args, ["--tracing=false", "--port=deva-1=8501"]);
}
