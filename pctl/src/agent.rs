//! Probe the remote daemon before installing, restarting or upgrading an agent.
//! The normal path uses one HTTP check. SSH is limited to the auto-install
//! directory and never used for status polling or reading logs.
use crate::error::{Error, Impact, Result, confirm};
use crate::store::{Entry, Store, ensure_directory, lock, read_json, write_json};
use crate::{daemon, events, host, node, process, service};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fmt;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub fn digest(path: &Path) -> Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut File::open(path)?, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

#[derive(Debug, Serialize)]
pub struct Upgrade {
    manager_id: String,
    version: String,
    build: String,
    agents: Vec<Agent>,
}

impl fmt::Display for Upgrade {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Upgrade remote pctl-daemon to {} ({:.12}) for {} and restart the affected agents",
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
    machine_id: String,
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
        "Cannot verify pctl-daemon ownership on {addr}. Check its manager and installation directory."
    )).on_machine(addr.ip(), "identity")
}

fn local_manager(addr: SocketAddrV4) -> Error {
    Error::Conflict(format!(
        "pctl-daemon {addr} is this manager. Select the local machine without a pctl port."
    ))
    .on_machine(addr.ip(), "registered")
}

const DIRECTORY: &str = r#"
set -eu
account=$(getent passwd "$(id -u)" | cut -d: -f6)
case "$account" in /*) ;; *) exit 1 ;; esac
dir="$account/deployment/pain/machine/agent"
"#;

// Only read metadata during discovery. No temporary uploads or changes before
// approval. Never upload or move deployments as part of an agent upgrade.
const INVENTORY: &str = r#"
set -eu
export LC_ALL=C
root=${dir%/*}
owner="$root/owner.json"
test ! -L "$root" && test ! -L "$owner" && test ! -L "$dir" || exit 1
if test -e "$owner"; then
    test -f "$owner"
    cat "$owner"
    printf '\0%s\0' "$dir"
fi
if test ! -e "$dir"; then exit 0; fi
cd "$dir"
test "$(pwd -P)" = "$dir"
for f in pctl-daemon daemon web nodes clusters machines catalog-id.json; do test ! -L "$f" || exit 1; done
for f in clusters/* pctl.sqlite3 pctl.toml nodes/*/cluster.toml; do test ! -e "$f" && test ! -L "$f" || exit 1; done
test ! -e machines || exit 1
test ! -e web/settings.json && test ! -e web/pid.json && test ! -e catalog-id.json || exit 1
if test ! -e pctl-daemon && test ! -e daemon && test ! -e nodes; then exit 0; fi
test -f pctl-daemon && test -x pctl-daemon || exit 1
test -f "$owner"
test -f daemon/settings.json && test ! -L daemon/settings.json || exit 1
test ! -L daemon/pid.json
sha256sum < pctl-daemon
printf '\0'
cat daemon/settings.json
if test -e daemon/pid.json; then
    test -f daemon/pid.json
    printf '\0'
    cat daemon/pid.json
fi
"#;

// A refused connection can be a new machine or a stopped installation.
// Every other response must identify a daemon before we consider using SSH.
struct LiveAgent {
    machine_id: String,
    build: String,
    version: String,
}

fn service(http: &ureq::Agent, addr: SocketAddrV4, manager: &str) -> Result<Option<LiveAgent>> {
    let mut response = match http.get(format!("http://{addr}/health")).call() {
        Ok(response) => response,
        Err(ureq::Error::Io(e)) if e.kind() == ErrorKind::ConnectionRefused => return Ok(None),
        Err(e) => {
            return Err(
                Error::Failed(format!("Cannot reach pctl-daemon {addr}: {e}"))
                    .on_machine(addr.ip(), "unreachable"),
            );
        }
    };
    let ok = response.body_mut().with_config().limit(8).read_to_vec();
    let header = |key: &str| response.headers().get(key).and_then(|h| h.to_str().ok());
    let is_daemon = header("x-pctl-service") == Some("daemon");
    if !is_daemon && header("x-pctl-version").is_none() {
        return Err(Error::Conflict(format!(
            "Another service is listening on {addr}. Check the pctl-daemon address and port."
        ))
        .on_machine(addr.ip(), "occupied"));
    }
    if !is_daemon || response.status() != 200 || ok.as_deref().ok() != Some(b"OK") {
        return Err(conflict(addr));
    }
    let owner = header("x-pctl-manager-id").ok_or_else(|| conflict(addr))?;
    daemon::validate_id(owner).map_err(|_| conflict(addr))?;
    if owner != manager {
        return Err(Error::Conflict(format!(
            "pctl-daemon {addr} belongs to {owner}. Check the deployment account and manager."
        ))
        .on_machine(addr.ip(), "owner"));
    }
    let machine_id = header("x-pctl-machine-id").ok_or_else(|| conflict(addr))?;
    daemon::validate_id(machine_id).map_err(|_| conflict(addr))?;
    Ok(Some(LiveAgent {
        machine_id: machine_id.to_owned(),
        build: header("x-pctl-build")
            .ok_or_else(|| conflict(addr))?
            .to_owned(),
        version: header("x-pctl-version")
            .ok_or_else(|| conflict(addr))?
            .to_owned(),
    }))
}

/// Dashboard polling must never run SSH inventory or start a stopped daemon.
pub fn upgrades(store: &Store, cluster: &str, machine_id: Option<&str>) -> Result<Value> {
    let entry = store.get(cluster)?;
    let manager = daemon::manager_id(&store.home)?;
    let target = digest(&daemon::binary()?)?;
    let http = node::http(1);
    let machines = entry.config.machines.iter().filter_map(|node| {
        let addr = node.machine.remote()?;
        machine_id
            .is_none_or(|id| node.machine_id == id)
            .then_some((addr, &node.machine_id))
    });
    let candidates = crate::machine::parallel(16, machines, |(addr, id)| {
        let live = service(&http, addr, &manager).ok()??;
        (live.machine_id == *id && live.build != target).then_some(id)
    });
    Ok(json!({"machine_ids":candidates.into_iter().flatten().collect::<Vec<_>>() }))
}

pub enum Plan {
    Ready(String),
    Install(Install),
}

pub fn probe(addr: SocketAddrV4, manager: &str, local: Option<&str>, target: &str) -> Result<Plan> {
    let live = service(&node::http(10), addr, manager)?;
    if live
        .as_ref()
        .is_some_and(|s| Some(s.machine_id.as_str()) == local)
    {
        return Err(local_manager(addr));
    }
    if let Some(agent) = &live
        && agent.build == target
    {
        return Ok(Plan::Ready(agent.machine_id.clone()));
    }
    let output = node::ssh(&addr.ip().to_string())
        .arg(format!("{DIRECTORY}{INVENTORY}"))
        .stdin(Stdio::null())
        .output()
        .map_err(|e| {
            Error::Failed(format!("Cannot inspect pctl-daemon {addr} over SSH: {e}"))
                .on_machine(addr.ip(), "ssh")
        })?;
    if !output.status.success() {
        let detail = String::from_utf8_lossy(&output.stderr);
        let (issue, message) = if output.status.code() == Some(255) {
            (
                "ssh",
                format!("Cannot connect to {addr} over SSH. {}", detail.trim()),
            )
        } else {
            (
                "directory",
                format!(
                    "Cannot safely use ~/deployment/pain/machine/agent on {addr}. Check the existing installation and permissions. {}",
                    detail.trim()
                ),
            )
        };
        return Err(Error::Conflict(message).on_machine(addr.ip(), issue));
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
            Ok(Plan::Install(install))
        };
    }
    let mut fields = output.stdout.split(|&b| b == 0);
    let owner: host::Owner =
        serde_json::from_slice(fields.next().unwrap_or_default()).map_err(|_| conflict(addr))?;
    match &owner.settings.service {
        service::Service::Daemon(id) if Some(id.machine_id.as_str()) == local => {
            return Err(local_manager(addr));
        }
        service::Service::Daemon(id)
            if id.manager_id == manager && owner.settings.listen != addr =>
        {
            return Err(Error::Conflict(format!(
                "Machine {addr} is already registered at {}. Use the registered address.",
                owner.settings.listen
            ))
            .on_machine(addr.ip(), "registered"));
        }
        _ => {}
    }
    if fields.next() != Some(owner.home.as_os_str().as_encoded_bytes()) {
        return Err(conflict(addr));
    }
    let hash = std::str::from_utf8(fields.next().unwrap_or_default())
        .ok()
        .and_then(|s| s.split_whitespace().next())
        .unwrap_or("");
    let saved: service::Settings =
        serde_json::from_slice(fields.next().ok_or_else(|| conflict(addr))?)
            .map_err(|_| conflict(addr))?;
    let id = saved.daemon(addr, manager).ok_or_else(|| conflict(addr))?;
    daemon::validate_id(&id.machine_id).map_err(|_| conflict(addr))?;
    if hash.len() != 64
        || !hash.bytes().all(|b| b.is_ascii_hexdigit())
        || owner.settings != saved
        || live.as_ref().is_some_and(|s| {
            s.build != hash || s.machine_id != id.machine_id || fields.next().is_none()
        })
    {
        return Err(conflict(addr));
    }
    install.previous = Some(Agent {
        addr,
        machine_id: id.machine_id.clone(),
        running: live.is_some(),
        version: live.map(|s| s.version),
        build: hash.to_owned(),
        snapshot: format!("{:x}", Sha256::digest(&output.stdout)),
    });
    Ok(Plan::Install(install))
}

pub fn approve(
    plans: &[Result<Plan>],
    manager: &str,
    target: &str,
    request: impl Serialize,
    confirmation: Option<&str>,
) -> Result<()> {
    let agents: Vec<_> = plans
        .iter()
        .filter_map(|plan| match plan.as_ref().ok()? {
            Plan::Ready(_) => None,
            Plan::Install(install) => install.previous.as_ref(),
        })
        .filter(|a| a.build != target)
        .cloned()
        .collect();
    if !agents.is_empty() {
        // The daemon can be distributed independently of this CLI.
        let info = Command::new(daemon::binary()?)
            .args(["--json", "version"])
            .output()?;
        let data: Value = serde_json::from_slice(&info.stdout)?;
        if !info.status.success() || data["data"]["build"] != target {
            return Err(Error::Conflict(
                "The target daemon changed. Retry preparation.".into(),
            ));
        }
        let upgrade = Upgrade {
            manager_id: manager.to_owned(),
            version: serde_json::from_value(data["data"]["version"].clone())?,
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

impl Plan {
    pub(crate) fn running_upgrade(&self, target: &str) -> bool {
        matches!(self, Self::Install(install) if install.previous.as_ref()
            .is_some_and(|a| a.running && a.build != target))
    }

    pub fn machine_id(&self) -> Option<&str> {
        match self {
            Self::Ready(id) => Some(id),
            Self::Install(install) => install.previous.as_ref().map(|old| old.machine_id.as_str()),
        }
    }

    pub fn apply(
        self,
        store: &Store,
        target: &str,
        entry: Option<&Entry>,
    ) -> Result<(String, Option<PathBuf>)> {
        match self {
            Self::Ready(id) => Ok((id, None)),
            Self::Install(install) => install.apply(store, target, entry),
        }
    }
}

impl Install {
    fn apply(
        &self,
        store: &Store,
        target: &str,
        entry: Option<&Entry>,
    ) -> Result<(String, Option<PathBuf>)> {
        let result = send(self, target).and_then(|data| {
            let live = service(&node::http(10), self.addr, &self.manager_id)?
                .ok_or_else(|| conflict(self.addr))?;
            if live.build != target
                || data["machine_id"] != live.machine_id
                || self
                    .previous
                    .as_ref()
                    .is_some_and(|old| old.machine_id != live.machine_id)
            {
                return Err(conflict(self.addr));
            }
            Ok((live.machine_id, data["backup"].as_str().map(PathBuf::from)))
        });
        if let (Some(entry), Some(old)) = (entry, &self.previous)
            && old.build != target
        {
            events::record(
                store,
                entry,
                events::Event {
                    attributes: json!({"build":target, "previous":old.build,
                    "backup":result.as_ref().ok().map(|(_, backup)| backup)}),
                    ..events::Event::result(
                        "agent_upgrade",
                        &self.addr.to_string(),
                        result.as_ref().err(),
                    )
                },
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
    let mut script = format!("{DIRECTORY}umask 077\n");
    let mut ssh = node::ssh(&addr.ip().to_string());
    if let Some(old) = previous.as_ref().filter(|old| old.build == target) {
        // Recheck both the binary and the machine identity before restarting.
        script += &format!(
            r#"test "$( ( {INVENTORY} ) | sha256sum | cut -d' ' -f1)" = {snapshot}
cd "$dir"
exec ./pctl-daemon --home "$dir" --json start --listen {addr} --manager-id {manager_id}"#,
            snapshot = old.snapshot
        );
        ssh.stdin(Stdio::null());
    } else {
        let plan = serde_json::to_string(install)?.replace('\'', "'\\''");
        script += &format!(
            r#"mkdir -p "$dir"
cd "$dir"
test "$(pwd -P)" = "$dir"
tmp=$(mktemp .pctl-daemon.XXXXXXXX)
trap 'rm -f "$tmp"' EXIT
cat > "$tmp"
test "$(sha256sum < "$tmp" | cut -d' ' -f1)" = {target}
chmod 700 "$tmp"
./"$tmp" --home "$dir" --json install-agent '{plan}'"#
        );
        ssh.stdin(File::open(daemon::binary()?)?);
    }
    let output = ssh.arg(script).output()?;
    let response: Value = serde_json::from_slice(&output.stdout).unwrap_or_default();
    if !output.status.success() || response["ok"] != true {
        let detail = response["error"]["message"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| String::from_utf8_lossy(&output.stderr).trim().to_owned());
        let message = format!("Cannot prepare pctl-daemon {addr}. {detail}");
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
    let binary = home.join(daemon::BINARY);
    let settings = home.join("daemon/settings.json");
    let saved: service::Settings = read_json(&settings)?.ok_or_else(|| conflict(addr))?;
    host::verify(home, Some(&saved))?;
    if saved
        .daemon(addr, manager)
        .is_none_or(|id| id.machine_id != old.machine_id)
    {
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
            .is_some_and(|s| s.as_encoded_bytes().starts_with(b".pctl-daemon."))
        || *home != host::directory()?.join("agent")
    {
        return Err(conflict(addr));
    }
    let _home = lock(home)?;
    let _catalog = lock(&store.directory())?;
    let binary = home.join(daemon::BINARY);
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
        host::verify(home, None)?;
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
        fs::hard_link(&binary, backup.join(daemon::BINARY))?;
        fs::hard_link(&settings, backup.join("settings.json"))?;
        process::stop_inspected(&daemon_dir, task)?;
        Some(backup)
    } else {
        None
    };
    let machine_id = match &previous {
        Some(old) => old.machine_id.clone(),
        None => crate::store::new_id()?,
    };
    let config = service::Settings {
        listen: addr,
        service: service::Service::Daemon(service::Identity {
            manager_id,
            machine_id: machine_id.clone(),
        }),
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
                fs::rename(dir.join(daemon::BINARY), &binary)?;
                if previous.as_ref().is_some_and(|p| p.running) {
                    service::spawn(store, &binary, &config)?;
                }
            } else if host::verify(home, Some(&config)).is_err() {
                // Once both sockets were bound, keep the registered install for a retry.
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
    Ok(json!({"backup":backup,"machine_id":machine_id}))
}
