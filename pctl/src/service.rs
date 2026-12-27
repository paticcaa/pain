//! Lifecycle shared by the two independently managed pctl processes.
use crate::error::{Error, Result};
use crate::model::check_ip;
use crate::store::{Store, ensure_directory, read_json, write_json};
use crate::{host, process};
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::File;
use std::net::{SocketAddrV4, TcpListener};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Identity {
    pub manager_id: String,
    pub machine_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case")]
pub enum Service {
    Web { monitoring: bool },
    Daemon(Identity),
}

impl Service {
    pub fn command(&self) -> &'static str {
        match self {
            Self::Web { .. } => "web",
            Self::Daemon(_) => "daemon",
        }
    }

    pub fn identity(&self) -> Option<&Identity> {
        match self {
            Self::Web { .. } => None,
            Self::Daemon(id) => Some(id),
        }
    }
}

#[derive(Subcommand)]
pub enum Action<T: Args> {
    /// Start the service or reuse an existing healthy process.
    Start(T),
    /// Show the local service status without starting it.
    Status,
    /// Stop the service and leave Pain instances running.
    Stop,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct Settings {
    pub listen: SocketAddrV4,
    #[serde(flatten)]
    pub service: Service,
}

impl Settings {
    pub fn daemon(&self, addr: SocketAddrV4, manager: &str) -> Option<&Identity> {
        match &self.service {
            Service::Daemon(id) if self.listen == addr && id.manager_id == manager => Some(id),
            _ => None,
        }
    }
}

pub trait Start: Args {
    const NAME: &'static str;
    fn binary() -> Result<PathBuf>;
    fn settings(&self, store: &Store, saved: Option<&Settings>, running: bool) -> Result<Settings>;
    fn started(&self, _url: &str) {}
}

pub fn check_address(store: &Store, addr: SocketAddrV4, running: bool) -> Result<()> {
    check_ip(*addr.ip())?;
    if addr.port() < 1024
        || (!running && !crate::store::available(*addr.ip(), addr.port()))
        || store.worker_ports(None)?.contains(&addr)
        || (store.home.join("catalog-id.json").try_exists()?
            && store.catalog.ports(None)?.contains(&addr))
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
        .arg("serve");
    let result = process::spawn(&dir, &mut child)
        .and_then(|_| process::wait_healthy(&dir, binary, settings.listen, "/health"));
    if result.is_err()
        && settings.service.identity().is_some()
        && process::inspect(&dir, binary)?.is_none()
    {
        // The child logs the bind error. Check for a competing daemon here
        // as well so both CLI and SSH callers can report the conflict.
        host::claim()?;
    }
    result
}

pub(crate) fn load(path: &Path, name: &str) -> Result<Option<Settings>> {
    let saved: Option<Settings> = read_json(path)?;
    if let Some(s) = &saved
        && s.service.command() != name
    {
        return Err(Error::Conflict(format!(
            "Wrong service in {}",
            path.display()
        )));
    }
    Ok(saved)
}

/// Each executable accepts settings only for its own service.
pub fn listen(store: &Store, name: &str) -> Result<(TcpListener, Settings)> {
    let path = store.home.join(name).join("settings.json");
    let config =
        load(&path, name)?.ok_or_else(|| Error::Invalid(format!("Run pctl {name} start")))?;
    check_ip(*config.listen.ip())?;
    Ok((TcpListener::bind(config.listen)?, config))
}

pub fn run<T: Start>(store: &Store, cmd: Action<T>) -> Result<Value> {
    let name = T::NAME;
    let dir = store.home.join(name);
    ensure_directory(&dir)?;
    let path = dir.join("settings.json");
    let binary = T::binary()?;
    // Concurrent deployments in one catalog share a single startup.
    let guard = File::open(&dir)?;
    guard.lock()?;
    let mut running = process::inspect_service(&store.home, &binary, name)?;
    if matches!(cmd, Action::Stop) {
        process::stop_inspected(&dir, running)?;
        return Ok(json!({"running": false}));
    }
    let missing =
        format!("Missing {name}/settings.json. Run pctl {name} stop before starting again.");
    let mut saved = load(&path, name)?;
    if matches!(cmd, Action::Status) && running.is_none() {
        let mut data = json!({"running": false});
        if let Some(config) = saved
            && let Some(id) = config.service.identity()
        {
            host::verify(&store.home, Some(&config))?;
            data["manager_id"] = json!(id.manager_id);
            data["machine_id"] = json!(id.machine_id);
        }
        return Ok(data);
    }
    if let Action::Start(options) = &cmd {
        // Serialize catalog ownership and daemon registration across commands.
        let home = File::open(&store.home)?;
        home.lock()?;
        if running.is_some() && saved.is_none() {
            return Err(Error::Conflict(missing));
        }
        if running.is_none() && !binary.is_file() {
            return Err(Error::NotFound(format!(
                "Missing executable: {}",
                binary.display()
            )));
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
            if let Err(error) = spawn(store, &binary, &config) {
                if saved.is_none()
                    && config.service.identity().is_some()
                    && host::verify(&store.home, Some(&config)).is_err()
                {
                    std::fs::remove_file(&path)?;
                }
                return Err(error);
            }
            saved = Some(config);
            running = process::inspect(&dir, &binary)?;
        }
    }

    let task = running.ok_or_else(|| Error::Failed(format!("pctl {name} exited")))?;
    let Some(config) = saved else {
        return Ok(json!({"running": true, "pid": task.pid, "warning": missing}));
    };
    if config.service.identity().is_some() {
        host::verify(&store.home, Some(&config))?;
    }
    let url = format!("http://{}", config.listen);
    let healthy = process::healthy(config.listen);
    if let Action::Start(options) = &cmd {
        if !healthy {
            return Err(Error::Failed(format!("pctl {name} is unhealthy at {url}")));
        }
        options.started(&url);
    }
    let mut data = serde_json::to_value(&config.service)?;
    if config.service.identity().is_some()
        && let Some(endpoint) = crate::events::otlp::endpoint(&store.home)
    {
        data["otlp_endpoint"] = json!(endpoint);
    }
    data["running"] = json!(true);
    data["pid"] = json!(task.pid);
    data["url"] = json!(url);
    data["healthy"] = json!(healthy);
    data["authentication"] = json!(false);
    Ok(data)
}
