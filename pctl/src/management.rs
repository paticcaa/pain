//! Catalog operations shared by the CLI and Rinne. Neither invokes the other.
use crate::error::{Error, Result};
use crate::model::{self, MachineSpec, Settings, default_ip};
use crate::store::Store;
use crate::{agent, core, events, lifecycle, machine};
use serde_json::{Value, json};
use std::path::Path;

pub fn version(store: &Store, program: &str, version: &str) -> Result<Value> {
    let release = core::release(&store.core);
    Ok(json!({
        (program): version, "build": agent::digest(Path::new("/proc/self/exe"))?,
        "core": release.as_ref().ok().and_then(Option::as_ref),
        "core_error": release.as_ref().err().map(Error::detail),
        "default_host": default_ip(), "home": store.home,
    }))
}

pub fn prepare(store: &Store, specs: &[MachineSpec], confirm: Option<&str>) -> Result<Value> {
    let machines = MachineSpec::resolve_list(specs)?;
    let rows = machine::prepare(store, &machines, "prepare", None, confirm)?;
    Ok(json!({"machines": rows}))
}

pub fn list(store: &Store) -> Result<Value> {
    let mut rows = Vec::new();
    let mut unavailable = Vec::new();
    for name in store.names()? {
        match store
            .get(&name)
            .and_then(|entry| lifecycle::view(store, &entry, false))
        {
            Ok(view) => rows.push(view),
            Err(err) => unavailable.push(json!({"name": name, "error": err.detail()})),
        }
    }
    Ok(json!({"clusters": rows, "unavailable": unavailable}))
}

pub fn operations(
    store: &Store,
    name: &str,
    limit: Option<usize>,
    cursor: Option<&str>,
) -> Result<Value> {
    let entry = store.get(name)?;
    store.progress(&entry)?;
    store
        .catalog
        .operations(&entry.config.deployment_id, limit.unwrap_or(25), cursor)
}

pub fn operation(store: &Store, name: &str, id: &str) -> Result<Value> {
    let entry = store.get(name)?;
    store.progress(&entry)?;
    Ok(json!(
        store.catalog.operation(&entry.config.deployment_id, id)?
    ))
}

pub fn configure(
    store: &Store,
    name: &str,
    settings: Settings,
    source: Option<&str>,
    confirm: Option<&str>,
) -> Result<Value> {
    lifecycle::view(
        store,
        &store.configure(name, settings, source, confirm)?,
        true,
    )
}

pub fn copy(store: &Store, source: &str, name: &str, confirm: Option<&str>) -> Result<Value> {
    if source == name {
        return Err(Error::Conflict("Choose a different cluster name".into()));
    }
    configure(store, name, Settings::default(), Some(source), confirm)
}

pub fn list_pools(store: &Store, cluster: &str) -> Result<Value> {
    let entry = store.get(cluster)?;
    lifecycle::require_yama(&entry)?;
    Ok(json!({"pools": core::topology(&entry)?.pools}))
}

pub fn show_pool(store: &Store, cluster: &str, name: &str) -> Result<Value> {
    model::validate_name(name)?;
    let entry = store.get(cluster)?;
    lifecycle::require_yama(&entry)?;
    Ok(json!(core::get_pool(&entry, name)?))
}

pub fn create_pool(
    store: &Store,
    cluster: &str,
    name: &str,
    replicas: Option<u32>,
    split_keys: &[String],
) -> Result<Value> {
    model::validate_name(name)?;
    let (entry, _guard) = store.exclusive(cluster)?;
    lifecycle::require_yama(&entry)?;
    let result = core::create_pool(&entry, name, replicas, split_keys);
    events::record(
        &entry,
        if result.is_ok() { "success" } else { "error" },
        json!({"kind":"pool", "pool":name,"error":result.as_ref().err().map(ToString::to_string)}),
    );
    Ok(json!(result?))
}
