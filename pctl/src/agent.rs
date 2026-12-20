//! Prepare remote pctl only for explicit deploy, start and expansion requests.
//! The normal path uses one HTTP check. SSH is limited to the auto-install
//! directory and never used for status polling or reading logs.
use crate::error::{Error, Impact, Result, confirm};
use crate::model::{Cluster, validate_name};
use crate::store::{Entry, Store, ensure_directory, lock, read_json, write_json};
use crate::{events, lifecycle, node, process, web};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::net::SocketAddrV4;
use std::path::Path;
use std::process::{Command, Stdio};

pub fn build() -> Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut File::open("/proc/self/exe")?, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

#[derive(Debug, Serialize)]
pub struct Upgrade {
    manager: SocketAddrV4,
    version: &'static str,
    build: String,
    agents: Vec<Agent>,
}

impl fmt::Display for Upgrade {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Upgrade remote pctl to {} ({:.12}) for {} and restart the affected agents",
            self.version, self.build, self.manager
        )?;
        for a in &self.agents {
            write!(
                f,
                "\n  {}  {} ({:.12})",
                a.addr,
                a.version.as_deref().unwrap_or("legacy"),
                a.build
            )?;
            if !a.archive.is_empty() {
                write!(
                    f,
                    "  archive stopped deployment(s) {}",
                    a.archive.join(", ")
                )?;
            }
        }
        write!(
            f,
            "\nKeep the old program and archived data in the agent's backups/ directory"
        )
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct Agent {
    addr: SocketAddrV4,
    version: Option<String>,
    build: String,
    running: bool,
    legacy: bool,
    archive: Vec<String>,
    snapshot: String,
}

#[derive(Serialize, Deserialize)]
struct Install {
    addr: SocketAddrV4,
    manager: SocketAddrV4,
    previous: Option<Agent>,
}

fn conflict(addr: SocketAddrV4) -> Error {
    Error::Conflict(format!(
        "Cannot verify pctl ownership on {addr}. Check its manager and installation directory."
    ))
}

// Only read metadata during discovery. No temporary uploads or changes before
// approval. A NUL separator keeps paths and TOML/JSON content independent.
const INVENTORY: &str = r#"
set -eu
export LC_ALL=C
test ! -L "$dir"
if test ! -e "$dir"; then exit 0; fi
cd "$dir"
test "$(pwd -P)" = "$dir"
for f in pctl web nodes clusters; do test ! -L "$f" || exit 1; done
for f in clusters/*/cluster.toml; do test ! -e "$f" || exit 1; done
if test ! -e pctl && test ! -e web && test ! -e nodes; then exit 0; fi
test -f pctl && test -x pctl || exit 1
sha256sum < pctl
for f in web/settings.json web/pid.json nodes/*/cluster.toml; do
    test ! -L "$f" || exit 1
    test -e "$f" || continue
    test -f "$f" && test ! -L "$(dirname "$f")" || exit 1
    printf '\0%s\0' "$f"
    cat "$f"
done
"#;

fn directory(addr: SocketAddrV4) -> String {
    format!("dir=\"$HOME/deployment/pain/agents/{addr}\"\n")
}

// A refused connection can be a new machine or a stopped installation.
// Every other response must identify a pctl before we consider using SSH.
#[derive(Default)]
struct Service {
    build: Option<String>,
    version: Option<String>,
    legacy: bool,
}

fn service(addr: SocketAddrV4, manager: SocketAddrV4) -> Result<Option<Service>> {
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
    let owner = format!("http://{manager}");
    let header = |key: &str| response.headers().get(key).and_then(|h| h.to_str().ok());
    if let Some(hash) = header("x-pctl-build") {
        match header("x-pctl-manager") {
            Some(value) if value == owner => {}
            Some("standalone") => {
                return Err(Error::Conflict(format!(
                    "pctl {addr} is a standalone console. Choose a worker of {manager}."
                )));
            }
            Some(value) => {
                return Err(Error::Conflict(format!(
                    "pctl {addr} belongs to {value}. Choose a worker of {manager}."
                )));
            }
            None => return Err(conflict(addr)),
        }
        return Ok(Some(Service {
            build: Some(hash.to_owned()),
            version: header("x-pctl-version").map(str::to_owned),
            legacy: false,
        }));
    }
    // Before build headers were introduced a worker redirected to its manager.
    let get = |path: &str| {
        http.get(format!("http://{addr}/{path}"))
            .call()
            .map_err(|_| conflict(addr))
    };
    let root = get("")?;
    if root.status() == 302
        && root.headers().get("location").and_then(|v| v.to_str().ok()) == Some(&owner)
    {
        return Ok(Some(Service::default()));
    }
    if root.status() != 200 {
        return Err(conflict(addr));
    }
    // Pre-ownership versions exposed the old console. Check the advertised
    // auto-install directory here, then verify its contents and process on disk.
    let mut response = get("api/v1/version")?;
    if response.status() != 200 {
        return Err(conflict(addr));
    }
    let bytes = response
        .body_mut()
        .with_config()
        .limit(16384)
        .read_to_vec()
        .map_err(|_| conflict(addr))?;
    let data: Value = serde_json::from_slice(&bytes).map_err(|_| conflict(addr))?;
    let version = data["data"]["pctl"]
        .as_str()
        .ok_or_else(|| conflict(addr))?;
    let home = data["data"]["home"]
        .as_str()
        .ok_or_else(|| conflict(addr))?;
    if data["ok"] != true || !Path::new(home).ends_with(format!("deployment/pain/agents/{addr}")) {
        return Err(conflict(addr));
    }
    Ok(Some(Service {
        version: Some(version.to_owned()),
        legacy: true,
        build: None,
    }))
}

fn probe(
    addr: SocketAddrV4,
    manager: SocketAddrV4,
    target: &str,
    config: &Cluster,
) -> Result<Option<Install>> {
    let service = service(addr, manager)?;
    if service.as_ref().and_then(|s| s.build.as_deref()) == Some(target) {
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
        manager,
        previous: None,
    };
    if output.stdout.is_empty() {
        return if service.is_some() {
            Err(conflict(addr))
        } else {
            Ok(Some(install))
        };
    }
    install.previous = Some(inspect(
        addr,
        manager,
        target,
        config,
        service,
        &output.stdout,
    )?);
    Ok(Some(install))
}

fn inspect(
    addr: SocketAddrV4,
    manager: SocketAddrV4,
    target: &str,
    config: &Cluster,
    service: Option<Service>,
    inventory: &[u8],
) -> Result<Agent> {
    let running = service.is_some();
    let service = service.unwrap_or_default();
    let mut fields = inventory.split(|&b| b == 0);
    let hash = std::str::from_utf8(fields.next().unwrap_or_default())
        .ok()
        .and_then(|s| s.split_whitespace().next())
        .unwrap_or("");
    if hash.len() != 64
        || !hash.bytes().all(|b| b.is_ascii_hexdigit())
        || service.build.as_ref().is_some_and(|v| v != hash)
    {
        return Err(conflict(addr));
    }
    let mut settings = Value::Null;
    let mut archive = Vec::new();
    let mut other = false;
    let mut has_pid = false;
    while let Some(path) = fields.next() {
        let bytes = fields.next().ok_or_else(|| conflict(addr))?;
        match path {
            b"web/settings.json" => settings = serde_json::from_slice(bytes)?,
            b"web/pid.json" => has_pid = true,
            _ => {
                let old: Cluster =
                    toml::from_str(std::str::from_utf8(bytes).map_err(|_| conflict(addr))?)?;
                old.validate(&old.name)?;
                if path != format!("nodes/{}/cluster.toml", old.deployment_id).as_bytes() {
                    return Err(conflict(addr));
                }
                if old.deployment_id != config.deployment_id {
                    if old.name == config.name
                        && old.instances.iter().any(|i| {
                            old.remote(i) == Some(addr)
                                && config
                                    .instances
                                    .iter()
                                    .any(|n| config.endpoint(n) == old.endpoint(i))
                        })
                    {
                        archive.push(old.deployment_id);
                    } else {
                        other = true;
                    }
                }
            }
        }
    }
    // Explicit null means a standalone manager. Only pre-ownership versions
    // omitted the field entirely. Never adopt a different manager's worker.
    let legacy = settings.get("manager").is_none();
    if settings["listen"] != addr.to_string()
        || settings["monitoring"] != false
        || (running && (!has_pid || service.legacy != legacy))
        || (legacy && (other || hash == target))
        || (!legacy && settings["manager"] != manager.to_string())
    {
        return Err(conflict(addr));
    }
    if !legacy {
        // A modern worker can be shared with other live clusters.
        archive.clear();
    }
    Ok(Agent {
        addr,
        version: service.version,
        build: hash.to_owned(),
        running,
        legacy,
        archive,
        snapshot: format!("{:x}", Sha256::digest(inventory)),
    })
}

pub fn ensure(
    entry: &Entry,
    machines: &BTreeSet<SocketAddrV4>,
    action: &str,
    confirmation: Option<&str>,
) -> Result<()> {
    if machines.is_empty() {
        return Ok(());
    }
    let manager = web::manager_address(entry.home())?;
    let target = build()?;
    let mut pending = Vec::new();
    for &addr in machines {
        if let Some(install) = probe(addr, manager, &target, &entry.config)? {
            pending.push(install);
        }
    }
    let agents: Vec<_> = pending
        .iter()
        .filter_map(|i| i.previous.as_ref())
        .filter(|a| a.build != target)
        .cloned()
        .collect();
    if !agents.is_empty() {
        let upgrade = Upgrade {
            manager,
            version: env!("CARGO_PKG_VERSION"),
            build: target.clone(),
            agents,
        };
        // Bind consent to the requested operation, layout and exact remote
        // inventory. Recompute it on retry instead of trusting a client flag.
        let data = serde_json::to_vec(&(action, &entry.config, &upgrade))?;
        let token = format!("{:x}", Sha256::digest(data));
        confirm(confirmation, &token[..20], Impact::UpgradeAgents(upgrade))?;
    } else if confirmation.is_some() {
        return Err(Error::Conflict(
            "Agent inventory changed. Retry without the old confirmation.".into(),
        ));
    }
    for install in pending {
        let result = send(&install, &target);
        if let Some(old) = &install.previous
            && old.build != target
        {
            events::record(
                entry,
                if result.is_ok() { "success" } else { "error" },
                json!({"kind":"agent_upgrade","agent":install.addr,"build":target,
                       "previous":old.build, "archive":old.archive,
                       "backup":result.as_ref().ok().and_then(|v|v.get("backup")),
                       "error": result.as_ref().err().map(ToString::to_string)}),
            );
        }
        result?;
    }
    Ok(())
}

fn send(install: &Install, target: &str) -> Result<Value> {
    let Install {
        addr,
        manager,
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
exec ./pctl --home "$dir" --json web start --listen {addr} --manager {manager}"#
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

// Keep the deployment locks until the handoff or rollback completes.
fn verify_previous(
    home: &Path,
    old: &Agent,
    manager: SocketAddrV4,
    locks: &mut Vec<File>,
) -> Result<Option<process::Process>> {
    let addr = old.addr;
    let binary = home.join("pctl");
    let settings = home.join("web/settings.json");
    let nodes = home.join("nodes");
    let saved: Value = read_json(&settings)?.ok_or_else(|| conflict(addr))?;
    if saved["listen"] != addr.to_string()
        || if old.legacy {
            saved.get("manager").is_some()
        } else {
            saved["manager"] != manager.to_string() || !old.archive.is_empty()
        }
    {
        return Err(conflict(addr));
    }
    let task = process::inspect_web(home, &binary)?;
    if task.is_some() != old.running {
        return Err(conflict(addr));
    }
    if let Some(task) = &task {
        let exe = fs::read_link(format!("/proc/{}/exe", task.pid))?;
        if exe != binary || !process::healthy(addr) {
            return Err(conflict(addr));
        }
    }
    for id in &old.archive {
        validate_name(id)?;
        let dir = nodes.join(id);
        locks.push(lock(&dir)?);
        let entry = Entry::read(dir)?;
        if entry.config.deployment_id != *id {
            return Err(conflict(addr));
        }
        for i in entry
            .config
            .instances
            .iter()
            .filter(|i| entry.config.remote(i) == Some(addr))
        {
            lifecycle::require_stopped(&entry, i)?;
            if !crate::store::available(*addr.ip(), i.port) {
                return Err(Error::Conflict(format!(
                    "{} is still in use. Cannot archive {id}",
                    entry.config.endpoint(i)
                )));
            }
        }
    }
    Ok(task)
}

// Runs from the verified, staged executable. Keep both locks through the
// handoff so no web command or worker reservation can race the final check.
pub fn install(store: &Store, plan: &str) -> Result<Value> {
    let Install {
        addr,
        manager,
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
    let _catalog = lock(&store.directory())?;
    let binary = home.join("pctl");
    let web_dir = home.join("web");
    let settings = web_dir.join("settings.json");
    let nodes = home.join("nodes");
    let _web = if previous.is_some() {
        Some(lock(&web_dir)?)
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
    web::check_address(
        store,
        addr,
        Some(manager),
        previous.as_ref().is_some_and(|p| p.running),
    )?;
    let _new_web = if previous.is_none() {
        fs::create_dir(&web_dir)?;
        Some(lock(&web_dir)?)
    } else {
        None
    };
    let mut locks = Vec::new();
    let mut moved = Vec::new();
    let backup = if let Some(old) = &previous {
        let task = verify_previous(home, old, manager, &mut locks)?;
        let backups = home.join("backups");
        ensure_directory(&backups)?;
        let backup = tempfile::Builder::new()
            .prefix("upgrade-")
            .tempdir_in(&backups)?
            .keep();
        fs::hard_link(&binary, backup.join("pctl"))?;
        fs::hard_link(&settings, backup.join("settings.json"))?;
        fs::create_dir(backup.join("nodes"))?;
        process::stop_inspected(&web_dir, task)?;
        Some(backup)
    } else {
        None
    };
    let mut activate = || -> Result<()> {
        if let (Some(old), Some(dest)) = (&previous, &backup) {
            for id in &old.archive {
                let from = nodes.join(id);
                let to = dest.join("nodes").join(id);
                fs::rename(&from, &to)?;
                moved.push((from, to));
            }
        }
        fs::rename(&staged, &binary)?;
        write_json(
            &settings,
            &web::Settings {
                listen: addr,
                manager: Some(manager),
                monitoring: false,
            },
        )?;
        web::spawn(store, &binary, addr)
    };
    if let Err(error) = activate() {
        let rollback = || -> Result<()> {
            process::stop(&web_dir, &binary)?;
            if let Some(dir) = &backup {
                for (from, to) in moved.iter().rev() {
                    fs::rename(to, from)?;
                }
                fs::rename(dir.join("settings.json"), &settings)?;
                fs::rename(dir.join("pctl"), &binary)?;
                if previous.as_ref().is_some_and(|p| p.running) {
                    web::spawn(store, &binary, addr)?;
                }
            } else {
                // A failed first install must not strand a partially installed
                // program that looks like an unrelated server on the next try.
                if binary.try_exists()? {
                    fs::rename(&binary, &staged)?;
                }
                fs::remove_dir_all(&web_dir)?;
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
