//! The browser and CLI share the same typed operations and result envelope.
use super::Console;
use axum::{
    Json,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use pctl_control::{
    agent,
    command::envelope,
    error::{Error, Result},
    events,
    flags::RoleFlags,
    http::{Reply, fail, invalid, receive, reply},
    lifecycle::{self, Action},
    machine, machine_list, management,
    model::{Layout, MachineSpec, Settings, validate_name},
    node, package, runtime,
    store::Store,
    template,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn ident(s: &str) -> bool {
    validate_name(s).is_ok()
}

impl Console {
    async fn call(self, run: impl FnOnce(&Store) -> Result<Value> + Send + 'static) -> Reply {
        let Ok(permit) = self.clients.try_acquire_owned() else {
            return fail(StatusCode::TOO_MANY_REQUESTS, "Console is busy");
        };
        // Keep the operation and its permit alive even if the browser disconnects.
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            envelope(run(&self.store))
        })
        .await
        {
            Ok(data) => reply(data),
            Err(_) => fail(StatusCode::INTERNAL_SERVER_ERROR, "Management task failed"),
        }
    }
}

pub async fn packages(State(app): State<Console>) -> Reply {
    app.call(|store| Ok(json!({"packages": package::list(store)?})))
        .await
}

pub async fn templates(State(app): State<Console>) -> Reply {
    app.call(|store| template::run(store, template::Command::List))
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    name: String,
    roles: Option<Vec<template::Roles>>,
    flags: Option<RoleFlags>,
}

pub async fn template_action(
    State(app): State<Console>,
    Path(action): Path<String>,
    Json(Template { name, roles, flags }): Json<Template>,
) -> Reply {
    let command = match (action.as_str(), roles) {
        ("create", Some(roles)) => template::Command::Create {
            name,
            roles,
            flags: flags.unwrap_or_default(),
        },
        ("delete", None) if flags.is_none() => template::Command::Delete { name },
        _ => return invalid(),
    };
    app.call(move |store| template::run(store, command)).await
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
    let Ok(permit) = app.uploads.clone().try_acquire_owned() else {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            "Another upload is in progress",
        );
    };
    let file = match receive(&app.store.home, headers, body).await {
        Ok(file) => file,
        Err(error) => return error,
    };
    app.call(move |store| {
        let _permit = permit;
        Ok(json!(package::import(store, &upload.name, file)?))
    })
    .await
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Source {
    Url { url: String },
    Remote { host: String, path: String },
}

pub async fn import(State(app): State<Console>, Json(source): Json<Source>) -> Reply {
    let Ok(permit) = app.uploads.clone().try_acquire_owned() else {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            "Another upload is in progress",
        );
    };
    app.call(move |store| {
        let _permit = permit;
        let package = match source {
            Source::Url { url } => package::download(store, &url),
            Source::Remote { host, path } => package::remote(store, &host, &path),
        }?;
        Ok(json!(package))
    })
    .await
}

pub async fn version(State(app): State<Console>) -> Reply {
    let monitoring = app.monitoring;
    app.call(move |store| {
        let mut data = super::version(store)?;
        data["monitoring"] = json!(monitoring);
        Ok(data)
    })
    .await
}

pub async fn list(State(app): State<Console>) -> Reply {
    app.call(management::list).await
}

pub async fn show(State(app): State<Console>, Path(name): Path<String>) -> Reply {
    if !ident(&name) {
        return invalid();
    }
    app.call(move |store| lifecycle::view(store, &store.get(&name)?, true))
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MachineQuery {
    machine_id: Option<String>,
}

pub async fn metrics(
    State(app): State<Console>,
    Path(name): Path<String>,
    Query(query): Query<MachineQuery>,
) -> Reply {
    app.call(move |store| node::metrics(store, &name, query.machine_id.as_deref()))
        .await
}

pub async fn daemon_upgrades(
    State(app): State<Console>,
    Path(name): Path<String>,
    Query(query): Query<MachineQuery>,
) -> Reply {
    app.call(move |store| agent::upgrades(store, &name, query.machine_id.as_deref()))
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Upgrade {
    machine_ids: Vec<String>,
    confirm: Option<String>,
}

pub async fn upgrade_daemons(
    State(app): State<Console>,
    Path(name): Path<String>,
    Json(upgrade): Json<Upgrade>,
) -> Reply {
    app.call(move |store| {
        let machines = machine::upgrade(
            store,
            &name,
            &upgrade.machine_ids,
            upgrade.confirm.as_deref(),
        )?;
        Ok(json!({"machines": machines}))
    })
    .await
}

pub async fn events(
    State(app): State<Console>,
    Path(name): Path<String>,
    query: std::result::Result<Query<events::Query>, axum::extract::rejection::QueryRejection>,
) -> Reply {
    let Ok(Query(query)) = query else {
        return reply(envelope(Err(Error::Invalid("Invalid event query".into()))));
    };
    app.call(move |store| events::list(store, &name, query))
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    limit: Option<usize>,
    cursor: Option<String>,
}

pub async fn operations(
    State(app): State<Console>,
    Path(name): Path<String>,
    Query(page): Query<Page>,
) -> Reply {
    if !ident(&name) {
        return invalid();
    }
    app.call(move |store| management::operations(store, &name, page.limit, page.cursor.as_deref()))
        .await
}

pub async fn operation(
    State(app): State<Console>,
    Path((name, id)): Path<(String, String)>,
) -> Reply {
    if !ident(&name) {
        return invalid();
    }
    app.call(move |store| management::operation(store, &name, &id))
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Preparation {
    machines: Vec<MachineSpec>,
    confirm: Option<String>,
}

/// Preview never resolves hosts or opens an SSH connection.
pub async fn preview(Json(values): Json<Vec<String>>) -> Reply {
    let data = match machine_list::expand(&values) {
        Ok(list) => json!(list),
        Err((index, issue)) => json!({"index":index,"issue":issue}),
    };
    reply(envelope(Ok(data)))
}

pub async fn prepare(State(app): State<Console>, Json(plan): Json<Preparation>) -> Reply {
    app.call(move |store| management::prepare(store, &plan.machines, plan.confirm.as_deref()))
        .await
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Form {
    name: String,
    package: Option<String>,
    machines: Vec<MachineSpec>,
    placements: BTreeMap<String, String>,
    tracing: Option<bool>,
    template_flags: Option<RoleFlags>,
    flags: Option<RoleFlags>,
    yamas: Option<usize>,
    asuras: Option<usize>,
    onis: Option<usize>,
    ports: BTreeMap<String, u16>,
    confirm: Option<String>,
}

impl Form {
    fn settings(self) -> Result<Settings> {
        Ok(Settings {
            tracing: self.tracing,
            template_flags: self.template_flags,
            flags: self.flags,
            package: self.package,
            layout: Layout::resolve(
                &self.machines,
                self.placements,
                self.yamas,
                self.asuras,
                self.onis,
                self.ports,
            )?,
        })
    }
}

pub async fn create(State(app): State<Console>, Json(mut form): Json<Form>) -> Reply {
    if !ident(&form.name) {
        return invalid();
    }
    let name = std::mem::take(&mut form.name);
    let confirm = form.confirm.take();
    app.call(move |store| {
        management::configure(store, &name, form.settings()?, None, confirm.as_deref())
    })
    .await
}

pub async fn cluster_action(
    State(app): State<Console>,
    Path((name, action)): Path<(String, String)>,
    Json(mut form): Json<Form>,
) -> Reply {
    if !ident(&name)
        || (action != "edit" && (form.flags.is_some() || form.template_flags.is_some()))
    {
        return invalid();
    }
    let confirm = form.confirm.take();
    app.call(move |store| {
        let confirm = confirm.as_deref();
        let run = |action| lifecycle::run(store, &name, action, None, confirm);
        match action.as_str() {
            "copy" if ident(&form.name) => management::copy(store, &name, &form.name, confirm),
            "edit" => management::configure(store, &name, form.settings()?, Some(&name), confirm),
            "scale" if form.tracing.is_none() && form.package.is_none() && form.name.is_empty() => {
                lifecycle::scale(store, &name, form.settings()?.layout, confirm)
            }
            "delete" => lifecycle::delete(store, &name, confirm),
            "deploy" => run(Action::Deploy),
            "start" => run(Action::Start),
            "stop" => run(Action::Stop),
            _ => Err(Error::Invalid("Invalid cluster action or options".into())),
        }
    })
    .await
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
    Json(PoolForm {
        name,
        replicas,
        split_keys,
    }): Json<PoolForm>,
) -> Reply {
    if !ident(&cluster) || !ident(&name) {
        return invalid();
    }
    app.call(move |store| management::create_pool(store, &cluster, &name, replicas, &split_keys))
        .await
}

pub async fn list_pools(State(app): State<Console>, Path(cluster): Path<String>) -> Reply {
    if !ident(&cluster) {
        return invalid();
    }
    app.call(move |store| management::list_pools(store, &cluster))
        .await
}

pub async fn show_pool(
    State(app): State<Console>,
    Path((cluster, name)): Path<(String, String)>,
) -> Reply {
    if !ident(&cluster) || !ident(&name) {
        return invalid();
    }
    app.call(move |store| management::show_pool(store, &cluster, &name))
        .await
}

pub async fn instance_action(
    State(app): State<Console>,
    Path((name, id, action)): Path<(String, String, String)>,
    Json(form): Json<Form>,
) -> Reply {
    if !ident(&name) || !ident(&id) {
        return invalid();
    }
    let operation = match action.as_str() {
        "start" => Action::Start,
        "stop" => Action::Stop,
        "restart" => Action::Restart,
        _ => return invalid(),
    };
    app.call(move |store| {
        lifecycle::run(store, &name, operation, Some(&id), form.confirm.as_deref())
    })
    .await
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

pub async fn flags(State(app): State<Console>, Path((name, id)): Path<(String, String)>) -> Reply {
    if !ident(&name) || !ident(&id) {
        return invalid();
    }
    app.call(move |store| runtime::run(store, &name, &id, None))
        .await
}

pub async fn set_flag(
    State(app): State<Console>,
    Path((name, id)): Path<(String, String)>,
    Json(change): Json<FlagChange>,
) -> Reply {
    if !ident(&name) || !ident(&id) || !ident(&change.name) {
        return invalid();
    }
    let change = runtime::Change {
        name: change.name,
        value: change.value,
        persist: change.persist,
        pid: Some(change.pid),
        expected: Some(change.expected),
    };
    app.call(move |store| runtime::run(store, &name, &id, Some(change)))
        .await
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
    let stdout = match opts.source.as_deref() {
        None | Some("service") => false,
        Some("stdout") => true,
        _ => return invalid(),
    };
    app.call(move |store| {
        lifecycle::logs(
            &store.get(&name)?,
            &id,
            stdout,
            opts.tail.unwrap_or(200).into(),
        )
    })
    .await
}

#[test]
fn edit_preserves_explicit_false_and_omits_unspecified_settings() {
    let form: Form = serde_json::from_value(json!({
        "tracing": false,
        "ports": {"asura-1": 8501}
    }))
    .unwrap();
    let settings = form.settings().unwrap();
    assert_eq!(settings.tracing, Some(false));
    assert!(settings.flags.is_none() && settings.package.is_none());
    assert_eq!(settings.layout.ports["asura-1"], 8501);
}

#[test]
fn role_flags_keep_template_values_separate_and_allow_resetting_overrides() {
    let form: Form = serde_json::from_value(json!({
        "template_flags": {"asura": {"pain_asura_log_level": "warn"}},
        "flags": {}
    }))
    .unwrap();
    let settings = form.settings().unwrap();
    assert_eq!(
        settings.template_flags.unwrap()[&pctl_control::model::Role::Asura]["pain_asura_log_level"],
        "warn"
    );
    assert!(settings.flags.unwrap().is_empty());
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
        "placements":{"asura-4":"10.0.0.1"}, "yamas":3, "asuras":4,
        "ports":{"asura-4":0}, "package":"default",
    }))
    .unwrap();
    let settings = form.settings().unwrap();
    assert_eq!(settings.package.as_deref(), Some("default"));
    let layout = settings.layout;
    assert_eq!(layout.machines[0].host.to_string(), "10.0.0.3");
    assert_eq!(layout.machines[1].pctl_port, Some(8080));
    assert_eq!(layout.machines[1].host, layout.placements["asura-4"]);
    assert_eq!(layout.yamas, Some(3));
    assert_eq!(layout.asuras, Some(4));
    assert_eq!(layout.ports["asura-4"], 0);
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
