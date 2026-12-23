//! Probe remote pctl before installing, restarting or upgrading an agent.
//! The normal path uses one HTTP check. SSH is limited to the auto-install
//! directory and never used for status polling or reading logs.
use crate::error::{Error, Impact, Result, confirm};
use crate::store::{Entry, Store, ensure_directory, lock, read_json, write_json};
use crate::{events, node, process, service};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fmt;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub fn build() -> Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut File::open("/proc/self/exe")?, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

#[derive(Debug, Serialize)]
pub struct Upgrade {
    manager_id: String,
    version: &'static str,
    build: String,
    agents: Vec<Agent>,
}

impl fmt::Display for Upgrade {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Upgrade remote pctl to {} ({:.12}) for {} and restart the affected agents",
            self.version, self.build, self.manager_id
        )?;
        for a in &self.agents {
            write!(
                f,
                "\n  {}  {} ({:.12})",
                a.addr,
                a.version.as_deref().unwrap_or("stopped"),
                a.build
            )?;
        }
        write!(
            f,
            "\nKeep the old program and settings in the agent's backups/ directory"
        )
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct Agent {
    addr: SocketAddrV4,
    version: Option<String>,
    build: String,
    running: bool,
    snapshot: String,
}

#[derive(Serialize, Deserialize)]
pub struct Install {
    addr: SocketAddrV4,
    manager_id: String,
    previous: Option<Agent>,
}

fn conflict(addr: SocketAddrV4) -> Error {
    Error::Conflict(format!(
        "Cannot verify pctl ownership on {addr}. Check its manager and installation directory."
    ))
}

// Only read metadata during discovery. No temporary uploads or changes before
// approval. Never upload or move deployments as part of an agent upgrade.
const INVENTORY: &str = r#"
set -eu
export LC_ALL=C
test ! -L "$dir"
if test ! -e "$dir"; then exit 0; fi
cd "$dir"
test "$(pwd -P)" = "$dir"
for f in pctl daemon web nodes clusters machines catalog-id.json; do test ! -L "$f" || exit 1; done
for f in clusters/*/cluster.toml; do test ! -e "$f" || exit 1; done
test ! -e machines || exit 1
test ! -e web/settings.json && test ! -e web/pid.json && test ! -e catalog-id.json || exit 1
if test ! -e pctl && test ! -e daemon && test ! -e nodes; then exit 0; fi
test -f pctl && test -x pctl || exit 1
test -f daemon/settings.json && test ! -L daemon/settings.json || exit 1
test ! -L daemon/pid.json
sha256sum < pctl
printf '\0'
cat daemon/settings.json
if test -e daemon/pid.json; then
    test -f daemon/pid.json
    printf '\0'
    cat daemon/pid.json
fi
"#;

fn directory(addr: SocketAddrV4) -> String {
    format!("dir=\"$HOME/deployment/pain/agents/{addr}\"\n")
}

// A refused connection can be a new machine or a stopped installation.
// Every other response must identify a pctl before we consider using SSH.
struct LiveAgent {
    build: String,
    version: String,
}

fn service(addr: SocketAddrV4, manager: &str) -> Result<Option<LiveAgent>> {
    let http = node::http(10);
    let mut response = match http.get(format!("http://{addr}/health")).call() {
        Ok(response) => response,
        Err(ureq::Error::Io(e)) if e.kind() == ErrorKind::ConnectionRefused => return Ok(None),
        Err(e) => return Err(Error::Failed(format!("Cannot reach pctl {addr}: {e}"))),
    };
    let ok = response.body_mut().with_config().limit(8).read_to_vec();
    if response.status() != 200 || ok.as_deref().ok() != Some(b"OK") {
        return Err(conflict(addr));
    }
    let header = |key: &str| response.headers().get(key).and_then(|h| h.to_str().ok());
    if header("x-pctl-service") != Some("agent") {
        return Err(conflict(addr));
    }
    let owner = header("x-pctl-manager-id").ok_or_else(|| conflict(addr))?;
    if owner != manager {
        return Err(Error::Conflict(format!(
            "pctl {addr} belongs to {owner}. Choose an agent of {manager}."
        )));
    }
    Ok(Some(LiveAgent {
        build: header("x-pctl-build")
            .ok_or_else(|| conflict(addr))?
            .to_owned(),
        version: header("x-pctl-version")
            .ok_or_else(|| conflict(addr))?
            .to_owned(),
    }))
}

pub fn probe(addr: SocketAddrV4, manager: &str, target: &str) -> Result<Option<Install>> {
    let live = service(addr, manager)?;
    if live.as_ref().is_some_and(|s| s.build == target) {
        return Ok(None);
    }
    let output = node::ssh(&addr.ip().to_string())
        .arg(directory(addr) + INVENTORY)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| Error::Failed(format!("Cannot inspect pctl {addr} over SSH: {e}")))?;
    if !output.status.success() {
        return Err(Error::Conflict(format!(
            "Cannot inspect the agent directory on {addr}. Check passwordless SSH and the existing installation. {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let mut install = Install {
        addr,
        manager_id: manager.to_owned(),
        previous: None,
    };
    if output.stdout.is_empty() {
        return if live.is_some() {
            Err(conflict(addr))
        } else {
            Ok(Some(install))
        };
    }
    let mut fields = output.stdout.split(|&b| b == 0);
    let hash = std::str::from_utf8(fields.next().unwrap_or_default())
        .ok()
        .and_then(|s| s.split_whitespace().next())
        .unwrap_or("");
    let saved: service::Settings =
        serde_json::from_slice(fields.next().ok_or_else(|| conflict(addr))?)?;
    if hash.len() != 64
        || !hash.bytes().all(|b| b.is_ascii_hexdigit())
        || live
            .as_ref()
            .is_some_and(|s| s.build != hash || fields.next().is_none())
        || !saved.is_agent(addr, manager)
    {
        return Err(conflict(addr));
    }
    install.previous = Some(Agent {
        addr,
        running: live.is_some(),
        version: live.map(|s| s.version),
        build: hash.to_owned(),
        snapshot: format!("{:x}", Sha256::digest(&output.stdout)),
    });
    Ok(Some(install))
}

pub fn approve(
    plans: &[Result<Option<Install>>],
    manager: &str,
    target: &str,
    request: impl Serialize,
    confirmation: Option<&str>,
) -> Result<()> {
    let agents: Vec<_> = plans
        .iter()
        .filter_map(|plan| plan.as_ref().ok()?.as_ref()?.previous.as_ref())
        .filter(|a| a.build != target)
        .cloned()
        .collect();
    if !agents.is_empty() {
        let upgrade = Upgrade {
            manager_id: manager.to_owned(),
            version: env!("CARGO_PKG_VERSION"),
            build: target.to_owned(),
            agents,
        };
        // Recompute consent from the full request and the exact remote inventory.
        let data = serde_json::to_vec(&(request, &upgrade))?;
        let token = format!("{:x}", Sha256::digest(data));
        confirm(confirmation, &token[..20], Impact::UpgradeAgents(upgrade))?;
    } else if confirmation.is_some() {
        return Err(Error::Conflict(
            "Agent inventory changed. Retry without the old confirmation.".into(),
        ));
    }
    Ok(())
}

impl Install {
    pub fn apply(&self, target: &str, entry: Option<&Entry>) -> Result<Option<PathBuf>> {
        let result = send(self, target).and_then(|data| {
            let live = service(self.addr, &self.manager_id)?;
            if live.is_none_or(|s| s.build != target) {
                return Err(conflict(self.addr));
            }
            Ok(data["backup"].as_str().map(PathBuf::from))
        });
        if let (Some(entry), Some(old)) = (entry, &self.previous)
            && old.build != target
        {
            events::record(
                entry,
                if result.is_ok() { "success" } else { "error" },
                json!({"kind":"agent_upgrade","agent":self.addr,"build":target,
                       "previous":old.build,
                       "backup":result.as_ref().ok(),
                       "error": result.as_ref().err().map(ToString::to_string)}),
            );
        }
        result
    }
}

fn send(install: &Install, target: &str) -> Result<Value> {
    let Install {
        addr,
        manager_id,
        previous,
    } = install;
    let mut script = String::from("set -eu\numask 077\n") + &directory(*addr);
    let mut ssh = node::ssh(&addr.ip().to_string());
    if previous.as_ref().is_some_and(|old| old.build == target) {
        // An already installed, stopped worker only needs a restart.
        script += &format!(
            r#"cd "$dir"
test "$(pwd -P)" = "$dir"
test ! -L pctl
test "$(sha256sum < pctl | cut -d' ' -f1)" = {target}
exec ./pctl --home "$dir" --json daemon start --listen {addr} --manager-id {manager_id}"#
        );
        ssh.stdin(Stdio::null());
    } else {
        let plan = serde_json::to_string(install)?.replace('\'', "'\\''");
        script += &format!(
            r#"mkdir -p "$dir"
cd "$dir"
test "$(pwd -P)" = "$dir"
tmp=$(mktemp .pctl.XXXXXXXX)
trap 'rm -f "$tmp"' EXIT
cat > "$tmp"
test "$(sha256sum < "$tmp" | cut -d' ' -f1)" = {target}
chmod 700 "$tmp"
./"$tmp" --home "$dir" --json install-agent '{plan}'"#
        );
        ssh.stdin(File::open("/proc/self/exe")?);
    }
    let output = ssh.arg(script).output()?;
    let response: Value = serde_json::from_slice(&output.stdout).unwrap_or_default();
    if !output.status.success() || response["ok"] != true {
        let detail = response["error"]["message"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| String::from_utf8_lossy(&output.stderr).trim().to_owned());
        let message = format!("Cannot prepare pctl {addr}. {detail}");
        return Err(match response["error"]["code"].as_str() {
            Some("conflict") => Error::Conflict(message),
            Some("invalid_argument") => Error::Invalid(message),
            _ => Error::Failed(message),
        });
    }
    Ok(response["data"].clone())
}

fn verify_previous(home: &Path, old: &Agent, manager: &str) -> Result<Option<process::Process>> {
    let addr = old.addr;
    let binary = home.join("pctl");
    let settings = home.join("daemon/settings.json");
    let saved: service::Settings = read_json(&settings)?.ok_or_else(|| conflict(addr))?;
    if !saved.is_agent(addr, manager) {
        return Err(conflict(addr));
    }
    let task = process::inspect_service(home, &binary, "daemon")?;
    if task.is_some() != old.running {
        return Err(conflict(addr));
    }
    if let Some(task) = &task {
        let exe = fs::read_link(format!("/proc/{}/exe", task.pid))?;
        if exe != binary || !process::healthy(addr) {
            return Err(conflict(addr));
        }
    }
    Ok(task)
}

// Runs from the verified, staged executable. Keep the locks through the
// handoff so no daemon command or worker reservation can race the final check.
pub fn install(store: &Store, plan: &str) -> Result<Value> {
    let Install {
        addr,
        manager_id,
        previous,
    } = serde_json::from_str(plan)?;
    let home = &store.home;
    let staged = std::env::current_exe()?;
    if staged.parent() != Some(home)
        || !staged
            .file_name()
            .is_some_and(|s| s.as_encoded_bytes().starts_with(b".pctl."))
        || !home.ends_with(format!("deployment/pain/agents/{addr}"))
    {
        return Err(conflict(addr));
    }
    let _home = lock(home)?;
    let _catalog = lock(&store.directory())?;
    let binary = home.join("pctl");
    let daemon_dir = home.join("daemon");
    let settings = daemon_dir.join("settings.json");
    let _daemon = if previous.is_some() {
        Some(lock(&daemon_dir)?)
    } else {
        None
    };
    let inventory = Command::new("sh")
        .args(["-c", INVENTORY])
        .env("dir", home)
        .output()?;
    if !inventory.status.success()
        || match &previous {
            None => !inventory.stdout.is_empty(),
            Some(old) => {
                old.addr != addr
                    || old.snapshot != format!("{:x}", Sha256::digest(&inventory.stdout))
            }
        }
    {
        return Err(Error::Conflict(format!(
            "Agent {addr} changed during confirmation. Retry the operation."
        )));
    }
    service::check_address(store, addr, previous.as_ref().is_some_and(|p| p.running))?;
    let _new_daemon = if previous.is_none() {
        fs::create_dir(&daemon_dir)?;
        Some(lock(&daemon_dir)?)
    } else {
        None
    };
    let backup = if let Some(old) = &previous {
        let task = verify_previous(home, old, &manager_id)?;
        let backups = home.join("backups");
        ensure_directory(&backups)?;
        let backup = tempfile::Builder::new()
            .prefix("upgrade-")
            .tempdir_in(&backups)?
            .keep();
        fs::hard_link(&binary, backup.join("pctl"))?;
        fs::hard_link(&settings, backup.join("settings.json"))?;
        process::stop_inspected(&daemon_dir, task)?;
        Some(backup)
    } else {
        None
    };
    let config = service::Settings {
        listen: addr,
        service: rinne::Service::Agent { manager_id },
    };
    let activate = || -> Result<()> {
        fs::rename(&staged, &binary)?;
        write_json(&settings, &config)?;
        service::spawn(store, &binary, &config)
    };
    if let Err(error) = activate() {
        let rollback = || -> Result<()> {
            process::stop(&daemon_dir, &binary)?;
            if let Some(dir) = &backup {
                fs::rename(dir.join("settings.json"), &settings)?;
                fs::rename(dir.join("pctl"), &binary)?;
                if previous.as_ref().is_some_and(|p| p.running) {
                    service::spawn(store, &binary, &config)?;
                }
            } else {
                // A failed first install must not strand a partially installed
                // program that looks like an unrelated server on the next try.
                if binary.try_exists()? {
                    fs::rename(&binary, &staged)?;
                }
                fs::remove_dir_all(&daemon_dir)?;
            }
            Ok(())
        };
        rollback().map_err(|e| {
            Error::Failed(format!(
                "Agent update failed: {error}. Rollback failed: {e}. Backup: {backup:?}"
            ))
        })?;
        return Err(error);
    }
    Ok(json!({"backup":backup}))
}
