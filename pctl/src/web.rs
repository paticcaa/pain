use crate::error::{Error, Result};
use crate::model::{check_ip, default_ip};
use crate::process;
use crate::store::{Store, ensure_directory, lock, read_json, write_json};
use clap::Subcommand;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::net::SocketAddrV4;
use std::process::{Command, Stdio};

#[derive(Subcommand)]
pub enum WebCommand {
    Start {
        #[arg(long)]
        listen: Option<SocketAddrV4>,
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
struct Settings {
    listen: SocketAddrV4,
    monitoring: bool,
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
        pain_web::serve(
            config.listen,
            store.home.clone(),
            store.core.clone(),
            config.monitoring,
        )?;
        return Ok(Value::Null);
    }
    let _guard = lock(&dir)?;
    if matches!(cmd, WebCommand::Stop) {
        process::stop(&dir, &binary)?;
        return Ok(json!({"running": false}));
    }
    let running = process::inspect(&dir, &binary)?;
    let mut open_browser = false;
    match cmd {
        WebCommand::Start {
            listen,
            open,
            monitoring,
        } => {
            open_browser = open;
            if running.is_some() {
                let config: Settings = read_json(&path)?
                    .ok_or_else(|| Error::Failed("Missing console settings".into()))?;
                if listen.is_some_and(|addr| addr != config.listen)
                    || (monitoring && !config.monitoring)
                {
                    return Err(Error::Conflict(format!(
                        "Console is already running on {}. Stop it before changing settings.",
                        config.listen
                    )));
                }
            } else {
                let addr = listen.unwrap_or_else(|| SocketAddrV4::new(default_ip(), 8080));
                check_ip(*addr.ip())?;
                if addr.port() < 1024
                    || !crate::store::available(*addr.ip(), addr.port())
                    || store
                        .readable()?
                        .iter()
                        .any(|c| c.config.instances.iter().any(|i| i.port == addr.port()))
                {
                    return Err(Error::Conflict(format!(
                        "Console address {addr} is reserved or unavailable"
                    )));
                }
                store.refresh_targets()?;
                write_json(
                    &path,
                    &Settings {
                        listen: addr,
                        monitoring,
                    },
                )?;
                let mut child = Command::new(&binary);
                child
                    .env("PCTL_HOME", &store.home)
                    .env("PCTL_CORE_DIR", &store.core)
                    .args(["web", "serve"]);
                process::spawn(&dir, &mut child)?;
                process::wait_healthy(&dir, &binary, addr)?;
            }
        }
        WebCommand::Status if running.is_none() => return Ok(json!({"running": false})),
        _ => {}
    }
    let config: Settings =
        read_json(&path)?.ok_or_else(|| Error::Failed("Missing web address".into()))?;
    let task =
        process::inspect(&dir, &binary)?.ok_or_else(|| Error::Failed("Console exited".into()))?;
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
        "monitoring": config.monitoring, "authentication": false}),
    )
}
