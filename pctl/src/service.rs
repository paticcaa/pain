//! Lifecycle shared by the two independently managed pctl processes.
use crate::error::{Error, Result};
use crate::model::check_ip;
use crate::process;
use crate::store::{Store, ensure_directory, read_json, write_json};
use clap::{Args, Subcommand};
use rinne::Service;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::File;
use std::net::SocketAddrV4;
use std::path::Path;
use std::process::Command;

#[derive(Subcommand)]
pub enum Action<T: Args> {
    Start(T),
    Status,
    Stop,
    #[command(hide = true)]
    Serve,
}

#[derive(Serialize, Deserialize, PartialEq)]
pub struct Settings {
    pub listen: SocketAddrV4,
    #[serde(flatten)]
    pub service: Service,
}

impl Settings {
    pub fn is_agent(&self, addr: SocketAddrV4, id: &str) -> bool {
        self.listen == addr
            && matches!(&self.service, Service::Agent { manager_id } if manager_id == id)
    }
}

pub trait Start: Args {
    const NAME: &'static str;
    fn settings(&self, store: &Store, saved: Option<&Settings>, running: bool) -> Result<Settings>;
    fn started(&self, _url: &str) {}
}

pub fn check_address(store: &Store, addr: SocketAddrV4, running: bool) -> Result<()> {
    check_ip(*addr.ip())?;
    if addr.port() < 1024
        || (!running && !crate::store::available(*addr.ip(), addr.port()))
        || store.reserved_ports(None)?.contains(&addr)
    {
        return Err(Error::Conflict(format!(
            "Service address {addr} is reserved or unavailable"
        )));
    }
    Ok(())
}

pub fn spawn(store: &Store, binary: &Path, settings: &Settings) -> Result<()> {
    let name = settings.service.command();
    let dir = store.home.join(name);
    let mut child = Command::new(binary);
    child
        .env("PCTL_HOME", &store.home)
        .env("PCTL_CORE_DIR", &store.core)
        .args([name, "serve"]);
    process::spawn(&dir, &mut child)?;
    process::wait_healthy(&dir, binary, settings.listen)
}

pub fn run<T: Start>(store: &Store, cmd: Action<T>) -> Result<Value> {
    let name = T::NAME;
    let dir = store.home.join(name);
    ensure_directory(&dir)?;
    let path = dir.join("settings.json");
    let binary = std::env::current_exe()?;
    let load = || -> Result<Option<Settings>> {
        let saved: Option<Settings> = read_json(&path)?;
        if let Some(s) = &saved
            && s.service.command() != name
        {
            return Err(Error::Conflict(format!(
                "Wrong service in {}",
                path.display()
            )));
        }
        Ok(saved)
    };
    if matches!(cmd, Action::Serve) {
        let config = load()?.ok_or_else(|| Error::Invalid(format!("Run pctl {name} start")))?;
        check_ip(*config.listen.ip())?;
        // Only remote agents advertise the executable digest.
        let build = match config.service {
            Service::Agent { .. } => crate::agent::build()?,
            _ => String::new(),
        };
        rinne::serve(
            config.listen,
            store.home.clone(),
            store.core.clone(),
            config.service,
            build,
            env!("CARGO_PKG_VERSION"),
        )?;
        return Ok(Value::Null);
    }

    // Concurrent deployments in one catalog share a single startup.
    let guard = File::open(&dir)?;
    guard.lock()?;
    let mut running = process::inspect_service(&store.home, &binary, name)?;
    if matches!(cmd, Action::Stop) {
        process::stop_inspected(&dir, running)?;
        return Ok(json!({"running": false}));
    }
    if matches!(cmd, Action::Status) && running.is_none() {
        return Ok(json!({"running": false}));
    }
    let missing =
        format!("Missing {name}/settings.json. Run pctl {name} stop before starting again.");
    let mut saved = load()?;
    if let Action::Start(options) = &cmd {
        // Serialize choosing a home as a manager or a worker across both commands.
        let home = File::open(&store.home)?;
        home.lock()?;
        if running.is_some() && saved.is_none() {
            return Err(Error::Conflict(missing));
        }
        let config = options.settings(store, saved.as_ref(), running.is_some())?;
        if running.is_some() {
            if saved.as_ref() != Some(&config) {
                return Err(Error::Conflict(format!(
                    "Stop pctl {name} before changing its settings"
                )));
            }
        } else {
            check_address(store, config.listen, false)?;
            write_json(&path, &config)?;
            drop(home);
            if matches!(config.service, Service::Web { .. }) {
                store.refresh_targets()?;
            }
            spawn(store, &binary, &config)?;
            saved = Some(config);
            running = process::inspect(&dir, &binary)?;
        }
    }

    let task = running.ok_or_else(|| Error::Failed(format!("pctl {name} exited")))?;
    let Some(config) = saved else {
        return Ok(json!({"running": true, "pid": task.pid, "warning": missing}));
    };
    let url = format!("http://{}", config.listen);
    let healthy = process::healthy(config.listen);
    if let Action::Start(options) = &cmd {
        if !healthy {
            return Err(Error::Failed(format!("pctl {name} is unhealthy at {url}")));
        }
        options.started(&url);
    }
    let mut data = serde_json::to_value(&config.service)?;
    data["running"] = json!(true);
    data["pid"] = json!(task.pid);
    data["url"] = json!(url);
    data["healthy"] = json!(healthy);
    data["authentication"] = json!(false);
    Ok(data)
}
