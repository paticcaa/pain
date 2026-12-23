//! Convert typed HTTP operations to an allowlisted argv, never to shell code.
use super::{Console, MAX_UPLOAD_BYTES};
use axum::{
    Json,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    process::{Command, Stdio},
    time::Duration,
};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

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
        self.call_with_input(args, Stdio::null()).await
    }

    async fn call_with_input(self, args: Vec<String>, stdin: Stdio) -> Reply {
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
                .stdin(stdin)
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

pub async fn packages(State(app): State<Console>) -> Reply {
    app.call(vec!["package".into(), "list".into()]).await
}

pub async fn templates(State(app): State<Console>) -> Reply {
    app.call(vec!["template".into(), "list".into()]).await
}

type RoleFlags = BTreeMap<String, BTreeMap<String, String>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    name: String,
    roles: Option<Vec<BTreeMap<String, u8>>>,
    flags: Option<RoleFlags>,
}

pub async fn template_action(
    State(app): State<Console>,
    Path(action): Path<String>,
    Json(form): Json<Template>,
) -> Reply {
    let mut args = vec!["template".into(), action.clone()];
    match (action.as_str(), form.roles) {
        ("create", Some(roles)) => {
            args.push(format!("--roles={}", json!(roles)));
            if let Some(flags) = form.flags {
                args.push(format!("--flags={}", json!(flags)));
            }
        }
        ("delete", None) if form.flags.is_none() => (),
        _ => return invalid(),
    }
    args.extend(["--".into(), form.name]);
    app.call(args).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Upload {
    name: String,
}

pub async fn upload(
    State(app): State<Console>,
    Query(upload): Query<Upload>,
    headers: HeaderMap,
    body: Body,
) -> Reply {
    let args = vec![
        "package".into(),
        "import".into(),
        format!("--name={}", upload.name),
    ];
    receive(app, args, headers, body).await
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Source {
    Url { url: String },
    Remote { host: String, path: String },
}

pub async fn import(State(app): State<Console>, Json(source): Json<Source>) -> Reply {
    let Ok(_upload) = app.uploads.clone().try_acquire_owned() else {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            "Another upload is in progress",
        );
    };
    let mut args = vec!["package".into(), "import".into()];
    match source {
        Source::Url { url } => args.push(format!("--url={url}")),
        Source::Remote { host, path } => {
            args.extend([format!("--host={host}"), format!("--path={path}")])
        }
    }
    app.call(args).await
}

fn node_args(app: &Console, key: String, op: Value) -> Vec<String> {
    vec![
        "node".into(),
        format!("--listen={}", app.address),
        format!("--key={key}"),
        format!("--request={op}"),
    ]
}

pub async fn node_action(
    State(app): State<Console>,
    Path(key): Path<String>,
    Json(op): Json<Value>,
) -> Reply {
    if !ident(&key)
        || !matches!(
            op["action"].as_str(),
            Some("check" | "status" | "start" | "stop" | "logs" | "flags" | "delete")
        )
    {
        return invalid();
    }
    let args = node_args(&app, key, op);
    app.call(args).await
}

pub async fn node_install(
    State(app): State<Console>,
    Path(key): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Reply {
    if !ident(&key) {
        return invalid();
    }
    let args = node_args(&app, key, json!({"action": "install"}));
    receive(app, args, headers, body).await
}

async fn receive(app: Console, args: Vec<String>, headers: HeaderMap, mut body: Body) -> Reply {
    let Ok(_upload) = app.uploads.clone().try_acquire_owned() else {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            "Another upload is in progress",
        );
    };
    let too_large = || fail(StatusCode::PAYLOAD_TOO_LARGE, "Package exceeds 1 GiB");
    if headers
        .get("content-length")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_UPLOAD_BYTES)
    {
        return too_large();
    }
    // Stream the body into an anonymous file. Keep the small JSON request
    // limit everywhere else. The browser cannot select a manager-local file.
    let storage = || fail(StatusCode::INTERNAL_SERVER_ERROR, "Cannot store upload");
    let Ok(file) = tempfile::tempfile_in(&app.home) else {
        return storage();
    };
    let mut file = tokio::fs::File::from_std(file);
    let mut size = 0;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(60), body.frame()).await;
        let frame = match frame {
            Ok(None) => break,
            Ok(Some(Ok(frame))) => frame,
            Ok(Some(Err(_))) => return fail(StatusCode::BAD_REQUEST, "Incomplete upload"),
            Err(_) => return fail(StatusCode::REQUEST_TIMEOUT, "Upload timed out"),
        };
        if let Ok(bytes) = frame.into_data() {
            size += bytes.len() as u64;
            if size > MAX_UPLOAD_BYTES {
                return too_large();
            }
            if file.write_all(&bytes).await.is_err() {
                return storage();
            }
        }
    }
    if file.flush().await.is_err() || file.rewind().await.is_err() {
        return storage();
    }
    app.call_with_input(args, file.into_std().await.into())
        .await
}

pub async fn version(State(app): State<Console>) -> Reply {
    let monitoring = matches!(app.service, super::Service::Web { monitoring: true });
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

pub async fn events(State(app): State<Console>, Path(name): Path<String>) -> Reply {
    if !ident(&name) {
        return invalid();
    }
    app.call(vec!["cluster".into(), "events".into(), name])
        .await
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Form {
    name: String,
    package: Option<String>,
    machines: Vec<Machine>,
    placements: BTreeMap<String, String>,
    tracing: Option<bool>,
    template_flags: Option<RoleFlags>,
    flags: Option<RoleFlags>,
    asuras: Option<u16>,
    onis: Option<u16>,
    ports: BTreeMap<String, u16>,
    confirm: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Machine {
    #[serde(deserialize_with = "machine_host")]
    host: String,
    pctl_port: Option<u16>,
}

// Only the port field may opt a machine into remote installation over SSH.
fn machine_host<'de, D: serde::Deserializer<'de>>(input: D) -> Result<String, D::Error> {
    let host = String::deserialize(input)?;
    if host.contains(':') || host.contains('\0') {
        return Err(serde::de::Error::custom("Expected a host without a port"));
    }
    Ok(host)
}

impl Machine {
    fn argument(&self) -> String {
        match self.pctl_port {
            Some(port) => format!("--machine={}:{port}", self.host),
            None => format!("--machine={}", self.host),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Preparation {
    machines: Vec<Machine>,
    confirm: Option<String>,
}

pub async fn prepare(State(app): State<Console>, Json(plan): Json<Preparation>) -> Reply {
    let mut args = vec!["machine".into(), "prepare".into()];
    args.extend(plan.machines.iter().map(Machine::argument));
    if let Some(value) = plan.confirm {
        args.push(format!("--confirm={value}"));
    }
    app.call(args).await
}

impl Form {
    fn settings(&self, args: &mut Vec<String>) {
        if let Some(id) = &self.package {
            args.push(format!("--package={id}"));
        }
        if let Some(enabled) = self.tracing {
            args.push(format!("--tracing={enabled}"));
        }
        if let Some(flags) = &self.template_flags {
            args.push(format!("--template-flags={}", json!(flags)));
        }
        if let Some(flags) = &self.flags {
            args.push(format!("--flags={}", json!(flags)));
        }
        self.layout(args);
    }

    fn layout(&self, args: &mut Vec<String>) {
        args.extend(self.machines.iter().map(Machine::argument));
        for (id, host) in &self.placements {
            args.push(format!("--place={id}={host}"));
        }
        if let Some(n) = self.asuras {
            args.push(format!("--asuras={n}"));
        }
        if let Some(n) = self.onis {
            args.push(format!("--onis={n}"));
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
    form.confirmation(&mut args);
    app.call(args).await
}

pub async fn cluster_action(
    State(app): State<Console>,
    Path((name, action)): Path<(String, String)>,
    Json(form): Json<Form>,
) -> Reply {
    if !ident(&name)
        || (action != "edit" && (form.flags.is_some() || form.template_flags.is_some()))
    {
        return invalid();
    }
    let mut args = vec!["cluster".into(), action.clone(), name];
    match action.as_str() {
        "copy" if ident(&form.name) => args.push(form.name.clone()),
        "edit" => form.settings(&mut args),
        "scale" if form.tracing.is_none() && form.package.is_none() && form.name.is_empty() => {
            form.layout(&mut args);
        }
        "deploy" | "start" | "stop" | "delete" => {}
        _ => return invalid(),
    }
    form.confirmation(&mut args);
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
pub struct FlagChange {
    name: String,
    value: String,
    persist: bool,
    pid: u32,
    expected: String,
}

pub async fn flags(app: State<Console>, path: Path<(String, String)>) -> Reply {
    instance_flags(app, path, None).await
}

pub async fn set_flag(
    app: State<Console>,
    path: Path<(String, String)>,
    Json(change): Json<FlagChange>,
) -> Reply {
    instance_flags(app, path, Some(change)).await
}

async fn instance_flags(
    State(app): State<Console>,
    Path((name, id)): Path<(String, String)>,
    change: Option<FlagChange>,
) -> Reply {
    if !ident(&name) || !ident(&id) {
        return invalid();
    }
    let mut args = vec![
        "instance".into(),
        "flags".into(),
        id,
        "--cluster".into(),
        name,
    ];
    if let Some(change) = change {
        if !ident(&change.name) {
            return invalid();
        }
        args.extend([
            format!("--set={}={}", change.name, change.value),
            format!("--pid={}", change.pid),
            format!("--expected={}", change.expected),
        ]);
        if change.persist {
            args.push("--persist".into());
        }
    }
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
        "ports": {"asura-1": 8501}
    }))
    .unwrap();
    let mut args = Vec::new();
    form.settings(&mut args);
    assert_eq!(args, ["--tracing=false", "--port=asura-1=8501"]);
}

#[test]
fn role_flags_keep_template_values_separate_and_allow_resetting_overrides() {
    let form: Form = serde_json::from_value(json!({
        "template_flags": {"asura": {"pain_asura_log_level": "warn"}},
        "flags": {}
    }))
    .unwrap();
    let mut args = Vec::new();
    form.settings(&mut args);
    assert_eq!(
        args,
        [
            r#"--template-flags={"asura":{"pain_asura_log_level":"warn"}}"#,
            "--flags={}"
        ]
    );
    assert!(
        serde_json::from_value::<Form>(json!({
            "flags": {"asura": {"pain_asura_raft_disable_cli": false}}
        }))
        .is_err()
    );
}

#[test]
fn layout_keeps_machine_order_and_explicit_auto_ports() {
    let form: Form = serde_json::from_value(json!({
        "machines":[{"host":"10.0.0.3"},{"host":"10.0.0.1","pctl_port":8080}],
        "placements":{"asura-4":"10.0.0.1"}, "asuras":4,
        "ports":{"asura-4":0}, "package":"default",
    }))
    .unwrap();
    let mut args = Vec::new();
    form.settings(&mut args);
    assert_eq!(
        args,
        [
            "--package=default",
            "--machine=10.0.0.3",
            "--machine=10.0.0.1:8080",
            "--place=asura-4=10.0.0.1",
            "--asuras=4",
            "--port=asura-4=0",
        ]
    );
    let mut layout = Vec::new();
    form.layout(&mut layout);
    assert_eq!(layout, args[1..]);
    assert!(
        serde_json::from_value::<Form>(json!({
            "machines":[{"host":"10.0.0.1","path":"/tmp"}]
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<Preparation>(json!({
            "machines":[{"host":"10.0.0.1:8080"}]
        }))
        .is_err()
    );
}
