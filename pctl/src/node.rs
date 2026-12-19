//! The coordinator owns topology and membership. Each pctl worker handles only
//! its own processes, under a separate directory for each deployment.
use crate::error::{Error, Result};
use crate::model::{Cluster, Instance, Status, validate_name};
use crate::store::{Entry, Store, ensure_directory, lock};
use crate::{core, lifecycle, package, process};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{ErrorKind, Seek};
use std::net::SocketAddrV4;
use std::process::Command;
use std::time::Duration;

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Check {
        config: Box<Cluster>,
        save: bool,
    },
    Install,
    Status,
    Start {
        id: String,
    },
    Stop {
        id: String,
    },
    Logs {
        id: String,
        stdout: bool,
        lines: usize,
    },
    Delete,
}

/// Only an explicit deployment or expansion may bootstrap a worker. The
/// remote command is fixed. Its only inputs are a validated IPv4 socket
/// address and the size of the manager that is already running here.
fn bootstrap(addr: SocketAddrV4) -> Result<()> {
    let binary = File::open("/proc/self/exe")?;
    let script = format!(
        r#"set -eu
umask 077
dir="$HOME/deployment/pain/agents/{addr}"
mkdir -p "$dir"
cd "$dir"
tmp=$(mktemp .pctl.XXXXXXXX)
trap 'rm -f "$tmp"' EXIT
cat > "$tmp"
test "$(wc -c < "$tmp")" -eq {size}
chmod 700 "$tmp"
mv -f "$tmp" pctl
./pctl --home "$dir" --json web start --listen {addr}"#,
        size = binary.metadata()?.len()
    );
    let output = Command::new("ssh")
        .args([
            "-T",
            "-oBatchMode=yes",
            "-oConnectTimeout=5",
            "-oStrictHostKeyChecking=accept-new",
            "-oForwardAgent=no",
            "-oClearAllForwardings=yes",
            "-oServerAliveInterval=10",
            "-oServerAliveCountMax=2",
            "--",
        ])
        .arg(addr.ip().to_string())
        .arg(script)
        .stdin(binary)
        .output()
        .map_err(|e| Error::Failed(format!("Cannot start SSH to install pctl on {addr}: {e}")))?;
    if !output.status.success() {
        let detail = serde_json::from_slice::<Value>(&output.stdout)
            .ok()
            .and_then(|v| v["error"]["message"].as_str().map(String::from))
            .unwrap_or_else(|| String::from_utf8_lossy(&output.stderr).trim().to_owned());
        return Err(Error::Failed(format!(
            "Cannot start pctl on {addr}. Check passwordless SSH from the manager to {} and the pctl port. {detail}",
            addr.ip()
        )));
    }
    Ok(())
}

fn request(addr: SocketAddrV4, key: &str, op: Operation, file: Option<&File>) -> Result<Value> {
    let timeout = match op {
        Operation::Install => 600,
        Operation::Start { .. } | Operation::Stop { .. } => 45,
        _ => 10,
    };
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_connect(Some(Duration::from_secs(3)))
        .timeout_global(Some(Duration::from_secs(timeout)))
        .build()
        .into();
    let origin = format!("http://{addr}");
    let path = if file.is_some() { "core" } else { "action" };
    let req = || {
        agent
            .post(format!("{origin}/api/v1/nodes/{key}/{path}"))
            .header("Origin", &origin)
            .header("X-Pctl", "1")
    };
    let failure = |err: ureq::Error| Error::Failed(format!("pctl {addr}: {err}"));
    let mut response = match file {
        Some(file) => req()
            .header("Content-Type", "application/octet-stream")
            .send(file),
        None => {
            let body = serde_json::to_vec(&op)?;
            let send = || {
                req()
                    .header("Content-Type", "application/json")
                    .send(&body[..])
            };
            match send() {
                // Never try to replace a running, incompatible service, or
                // install anything when polling status or viewing logs.
                Err(ureq::Error::Io(e))
                    if e.kind() == ErrorKind::ConnectionRefused
                        && matches!(op, Operation::Check { save: false, .. }) =>
                {
                    bootstrap(addr)?;
                    send()
                }
                result => result,
            }
        }
    }
    .map_err(failure)?;
    let bytes = response
        .body_mut()
        .with_config()
        .limit(4 * 1024 * 1024)
        .read_to_vec()
        .map_err(failure)?;
    let mut result: Value = serde_json::from_slice(&bytes).map_err(|_| {
        Error::Failed(format!(
            "Invalid pctl response from {addr} ({})",
            response.status()
        ))
    })?;
    if result["api_version"] != crate::model::API_VERSION || result["ok"] != true {
        let error = &result["error"];
        let detail = format!(
            "pctl {addr}: {}",
            error["message"]
                .as_str()
                .unwrap_or("Incompatible pctl response")
        );
        return Err(match error["code"].as_str() {
            Some("conflict") => Error::Conflict(detail),
            Some("invalid_argument") => Error::Invalid(detail),
            Some("not_found") => Error::NotFound(detail),
            _ => Error::Failed(detail),
        });
    }
    Ok(result["data"].take())
}

pub fn call(entry: &Entry, addr: SocketAddrV4, op: Operation) -> Result<Value> {
    request(addr, &entry.config.deployment_id, op, None)
}

pub fn machines(entry: &Entry, instances: &[Instance]) -> BTreeSet<SocketAddrV4> {
    instances
        .iter()
        .filter_map(|i| entry.config.remote(i))
        .collect()
}

pub fn statuses(entry: &Entry, addr: SocketAddrV4) -> Result<Vec<Status>> {
    Ok(serde_json::from_value(call(
        entry,
        addr,
        Operation::Status,
    )?)?)
}

pub fn prepare(entry: &Entry, instances: &[Instance], save: bool) -> Result<()> {
    let mut bundle = None;
    for addr in machines(entry, instances) {
        let mut release = call(
            entry,
            addr,
            Operation::Check {
                config: Box::new(entry.config.clone()),
                save,
            },
        )?;
        if !save {
            continue;
        }
        if release.is_null() {
            let file = match &mut bundle {
                Some(file) => file,
                None => bundle.insert(package::bundle(entry)?),
            };
            file.rewind()?;
            release = request(
                addr,
                &entry.config.deployment_id,
                Operation::Install,
                Some(file),
            )?;
        }
        if core::check_release(&entry.bin())? != serde_json::from_value(release)? {
            return Err(Error::Conflict(format!("Different Pain release on {addr}")));
        }
    }
    Ok(())
}

fn assigned(config: &Cluster, addr: SocketAddrV4) -> impl Iterator<Item = &Instance> {
    config
        .instances
        .iter()
        .filter(move |i| config.remote(i) == Some(addr))
}

fn check(store: &Store, entry: &Entry, addr: SocketAddrV4, previous: Option<&Entry>) -> Result<()> {
    let config = &entry.config;
    config.validate(&config.name)?;
    if assigned(config, addr).next().is_none() {
        return Err(Error::Invalid(format!("No processes assigned to {addr}")));
    }
    if let Some(old) = previous
        && (old.config.name != config.name
            || old.config.yama() != config.yama()
            || old.config.package != config.package
            || old.config.tracing != config.tracing
            || !config.machines.starts_with(&old.config.machines)
            || assigned(&old.config, addr).any(|i| !config.instances.contains(i)))
    {
        return Err(Error::Conflict(
            "Deployed machine assignments cannot change".into(),
        ));
    }
    let reserved = store.reserved_ports(Some(config))?;
    for i in assigned(config, addr) {
        let exists = previous.is_some_and(|e| e.config.instances.contains(i));
        let dir = entry.work(i);
        if dir.is_symlink() || (!exists && dir.try_exists()?) {
            return Err(Error::Conflict(format!(
                "Unexpected directory for {}",
                i.id
            )));
        }
        if reserved.contains(&config.endpoint(i))
            || (process::inspect(&dir, &entry.bin().join(i.role.binary()))?.is_none()
                && !crate::store::available(*addr.ip(), i.port))
        {
            return Err(Error::Conflict(format!(
                "Port {} for {} is occupied",
                i.port, i.id
            )));
        }
    }
    Ok(())
}

/// Worker operations never invoke the coordinator or access other machines.
pub fn run(store: &Store, addr: SocketAddrV4, key: &str, op: Operation) -> Result<Value> {
    validate_name(key)?;
    let root = store.home.join("nodes");
    ensure_directory(&root)?;
    let dir = root.join(key);
    if dir.is_symlink() {
        return Err(Error::Invalid("Unexpected worker directory link".into()));
    }
    let _catalog = if matches!(op, Operation::Check { .. } | Operation::Delete) {
        Some(lock(&store.directory())?)
    } else {
        None
    };
    let _guard = if dir.is_dir() && !matches!(op, Operation::Status | Operation::Logs { .. }) {
        Some(lock(&dir)?)
    } else {
        None
    };
    let previous = if dir.join("cluster.toml").try_exists()? {
        let entry = Entry::read(dir.clone())?;
        if entry.config.deployment_id != key || assigned(&entry.config, addr).next().is_none() {
            return Err(Error::Conflict(
                "Worker deployment identity mismatch".into(),
            ));
        }
        Some(entry)
    } else {
        None
    };
    if let Operation::Check { config, save } = op {
        if config.deployment_id != key {
            return Err(Error::Invalid("Invalid deployment ID".into()));
        }
        let entry = Entry {
            dir,
            config: *config,
        };
        check(store, &entry, addr, previous.as_ref())?;
        if save {
            ensure_directory(&entry.dir)?;
            entry.save_config()?;
        }
        return Ok(json!(core::release(&entry.bin())?));
    }
    let Some(entry) = previous else {
        return match op {
            Operation::Status => Ok(json!([])),
            Operation::Delete => Ok(Value::Null),
            _ => Err(Error::NotFound(format!("Unknown deployment {key}"))),
        };
    };
    let instance = |id: &str| {
        assigned(&entry.config, addr)
            .find(|i| i.id == id)
            .ok_or_else(|| Error::NotFound(format!("Unknown instance {id} on {addr}")))
    };
    match op {
        Operation::Install => return Ok(json!(package::install_bundle(&entry)?)),
        Operation::Status => {
            return Ok(json!(
                assigned(&entry.config, addr)
                    .map(|i| lifecycle::local_status(&entry, i))
                    .collect::<Vec<_>>()
            ));
        }
        Operation::Start { id } => {
            core::check_release(&entry.bin())?;
            lifecycle::start_local(&entry, instance(&id)?)?;
        }
        Operation::Stop { id } => lifecycle::stop_local(&entry, instance(&id)?)?,
        Operation::Logs { id, stdout, lines } => {
            return lifecycle::local_logs(&entry, instance(&id)?, stdout, lines);
        }
        Operation::Delete => {
            for i in assigned(&entry.config, addr) {
                lifecycle::require_stopped(&entry, i)?;
            }
            fs::remove_dir_all(&entry.dir)?;
        }
        Operation::Check { .. } => unreachable!(),
    }
    Ok(Value::Null)
}
