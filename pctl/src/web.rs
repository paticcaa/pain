use crate::error::{Error, Result};
use crate::model::{check_ip, default_ip};
use crate::process;
use crate::store::{Store, ensure_directory, lock, read_json, write_json};
use clap::Subcommand;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::net::SocketAddrV4;
use std::path::Path;
use std::process::{Command, Stdio};

#[derive(Subcommand)]
pub enum WebCommand {
    Start {
        #[arg(long)]
        listen: Option<SocketAddrV4>,
        /// Run a worker for this Rinne manager (private IPv4:PORT).
        #[arg(long, conflicts_with_all = ["monitoring", "open"])]
        manager: Option<SocketAddrV4>,
        #[arg(long)]
        open: bool,
        /// Show links to the optional monitoring stack.
        #[arg(long)]
        monitoring: bool,
    },
    Status,
    Stop,
    #[command(hide = true)]
    Serve,
}

#[derive(Serialize, Deserialize)]
pub struct Settings {
    pub listen: SocketAddrV4,
    pub manager: Option<SocketAddrV4>,
    pub monitoring: bool,
}

fn default_listen() -> SocketAddrV4 {
    SocketAddrV4::new(default_ip(), 8080)
}

pub fn check_address(
    store: &Store,
    addr: SocketAddrV4,
    manager: Option<SocketAddrV4>,
    running: bool,
) -> Result<()> {
    check_ip(*addr.ip())?;
    if let Some(owner) = manager
        && (owner == addr
            || owner.port() < 1024
            || !(owner.ip().is_private() || owner.ip().is_loopback()))
    {
        return Err(Error::Invalid(
            "Expected a distinct private manager address and port".into(),
        ));
    }
    if addr.port() < 1024
        || (!running && !crate::store::available(*addr.ip(), addr.port()))
        || store.reserved_ports(None)?.contains(&addr)
    {
        return Err(Error::Conflict(format!(
            "Console address {addr} is reserved or unavailable"
        )));
    }
    Ok(())
}

pub fn spawn(store: &Store, binary: &Path, addr: SocketAddrV4) -> Result<()> {
    let dir = store.home.join("web");
    let mut child = Command::new(binary);
    child
        .env("PCTL_HOME", &store.home)
        .env("PCTL_CORE_DIR", &store.core)
        .args(["web", "serve"]);
    process::spawn(&dir, &mut child)?;
    process::wait_healthy(&dir, binary, addr)
}

// CLI deployments use the same address even while Rinne is stopped.
pub fn manager_address(home: &Path) -> Result<SocketAddrV4> {
    match read_json::<Settings>(&home.join("web/settings.json"))? {
        Some(settings) if settings.manager.is_some() => Err(Error::Conflict(
            "A worker cannot manage other machines".into(),
        )),
        Some(settings) => Ok(settings.listen),
        None => Ok(default_listen()),
    }
}

pub fn run(store: &Store, cmd: WebCommand) -> Result<Value> {
    let dir = store.home.join("web");
    ensure_directory(&dir)?;
    let path = dir.join("settings.json");
    let binary = std::env::current_exe()?;
    if matches!(cmd, WebCommand::Serve) {
        let config: Settings =
            read_json(&path)?.ok_or_else(|| Error::Invalid("Run pctl web start".into()))?;
        check_ip(*config.listen.ip())?;
        rinne::serve(
            config.listen,
            store.home.clone(),
            store.core.clone(),
            config.monitoring,
            config.manager,
            crate::agent::build()?,
            env!("CARGO_PKG_VERSION"),
        )?;
        return Ok(Value::Null);
    }
    let _guard = lock(&dir)?;
    let mut running = process::inspect_web(&store.home, &binary)?;
    if matches!(cmd, WebCommand::Stop) {
        process::stop_inspected(&dir, running)?;
        return Ok(json!({"running": false}));
    }
    if matches!(cmd, WebCommand::Status) && running.is_none() {
        return Ok(json!({"running": false}));
    }
    let mut saved: Option<Settings> = read_json(&path)?;
    let missing = "Missing web/settings.json. Run pctl web stop before starting again.";
    let mut open_browser = false;
    if let WebCommand::Start {
        listen,
        manager,
        open,
        monitoring,
    } = cmd
    {
        if let Some(old) = &saved
            && manager.is_some()
            && manager != old.manager
        {
            return Err(Error::Conflict(
                "This home already belongs to another manager".into(),
            ));
        }
        let manager = manager.or_else(|| saved.as_ref()?.manager);
        if manager.is_some() && (open || monitoring) {
            return Err(Error::Invalid(
                "A worker has no console or monitoring links".into(),
            ));
        }
        open_browser = open;
        if running.is_some() {
            let config = saved
                .as_ref()
                .ok_or_else(|| Error::Conflict(missing.into()))?;
            if listen.is_some_and(|addr| addr != config.listen)
                || (monitoring && !config.monitoring)
            {
                return Err(Error::Conflict(format!(
                    "Console is already running on {}. Stop it before changing settings.",
                    config.listen
                )));
            }
        } else {
            let addr = listen
                .or_else(|| saved.map(|s| s.listen))
                .unwrap_or_else(default_listen);
            check_address(store, addr, manager, false)?;
            if manager.is_none() {
                store.refresh_targets()?;
            }
            let config = Settings {
                listen: addr,
                manager,
                monitoring,
            };
            write_json(&path, &config)?;
            saved = Some(config);
            spawn(store, &binary, addr)?;
            running = process::inspect(&dir, &binary)?;
        }
    }
    let task = running.ok_or_else(|| Error::Failed("Console exited".into()))?;
    let Some(config) = saved else {
        return Ok(json!({"running":true, "pid":task.pid, "warning":missing}));
    };
    let url = format!("http://{}", config.listen);
    if open_browser {
        let _ = Command::new("xdg-open")
            .arg(&url)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
    }
    Ok(
        json!({"running": true, "pid": task.pid, "url": url, "healthy": process::healthy(config.listen),
        "manager": config.manager,
        "monitoring": config.monitoring, "authentication": false}),
    )
}
