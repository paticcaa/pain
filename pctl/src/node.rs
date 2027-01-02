//! The coordinator owns topology and membership. Each pctl worker handles only
//! its own processes, under a separate directory for each deployment.
use crate::error::{Error, Result};
use crate::model::{Cluster, Instance, Node, Status, validate_name};
use crate::store::{Entry, Store, ensure_directory, lock};
use crate::{core, lifecycle, package, process};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Seek;
use std::net::SocketAddrV4;
use std::num::NonZeroU32;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Check {
        config: Box<Cluster>,
        save: bool,
    },
    // Only the binary upload route can supply an archive.
    #[serde(skip)]
    Install(File),
    Status,
    Start {
        id: String,
        revision: i64,
        bootstrap: bool,
        node_id: Option<NonZeroU32>,
    },
    Stop {
        id: String,
    },
    Flags {
        id: String,
        change: Option<crate::runtime::Change>,
    },
    Logs {
        id: String,
        stdout: bool,
        lines: usize,
    },
    Delete,
}

pub(crate) fn ssh(host: &str) -> Command {
    let mut cmd = Command::new("ssh");
    cmd.args([
        "-T",
        "-oBatchMode=yes",
        "-oConnectTimeout=5",
        "-oStrictHostKeyChecking=accept-new",
        "-oForwardAgent=no",
        "-oClearAllForwardings=yes",
        "-oServerAliveInterval=10",
        "-oServerAliveCountMax=2",
        "--",
        host,
    ]);
    cmd
}

pub(crate) fn http(timeout: u64) -> ureq::Agent {
    ureq::Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_connect(Some(Duration::from_secs(timeout.min(3))))
        .timeout_global(Some(Duration::from_secs(timeout)))
        .build()
        .into()
}

pub(crate) fn call(entry: &Entry, index: usize, op: Operation) -> Result<Value> {
    let key = &entry.config.deployment_id;
    let manager = crate::daemon::manager_id(entry.home())?;
    let target = &entry.config.machines[index];
    let addr = crate::machine::endpoint(entry.home(), target, &manager)?;
    let machine = &target.machine_id;
    let timeout = match op {
        Operation::Install(_) | Operation::Check { save: true, .. } => 600,
        Operation::Start { .. } | Operation::Stop { .. } => 45,
        _ => 10,
    };
    post(
        &http(timeout),
        addr,
        &manager,
        machine,
        Request::Node(key, op),
    )
}

enum Request<'a> {
    Node(&'a str, Operation),
    Report(&'static str),
}

fn report(
    agent: &ureq::Agent,
    home: &Path,
    manager: &str,
    target: &Node,
    path: &'static str,
) -> Result<Value> {
    let addr = crate::machine::endpoint(home, target, manager)?;
    let machine = &target.machine_id;
    let data = post(agent, addr, manager, machine, Request::Report(path))?;
    if data["machine_id"] != *machine || data["manager_id"] != manager {
        return Err(Error::Conflict(format!(
            "Unexpected report source at {addr}"
        )));
    }
    Ok(data)
}

pub(crate) fn drain(
    agent: &ureq::Agent,
    home: &Path,
    manager: &str,
    target: &Node,
) -> Result<Value> {
    Ok(report(agent, home, manager, target, "events/drain")?["events"].take())
}

/// Only request history for the selected machine. Hosts without any assigned roles
/// also have a registered daemon, but no deployment directory on that daemon.
pub fn metrics(store: &Store, name: &str, machine_id: Option<&str>) -> Result<Value> {
    let entry = store.get(name)?;
    let manager = crate::daemon::manager_id(&store.home)?;
    let agent = http(1);
    let targets = entry
        .config
        .machines
        .iter()
        .filter(|node| machine_id.is_none_or(|id| node.machine_id == id));
    let path = if machine_id.is_some() {
        "metrics/history"
    } else {
        "metrics/current"
    };
    let rows = crate::machine::parallel(16, targets, |node| {
        let metrics = report(&agent, &store.home, &manager, node, path)
            .map(|mut data| data["metrics"].take())
            .unwrap_or(Value::Null);
        (node.machine_id.clone(), metrics)
    });
    if rows.is_empty() {
        return Err(Error::NotFound("Unknown machine in this cluster".into()));
    }
    Ok(Value::Object(rows.into_iter().collect()))
}

fn post(
    agent: &ureq::Agent,
    addr: SocketAddrV4,
    manager: &str,
    machine: &str,
    request: Request<'_>,
) -> Result<Value> {
    let req = |path: &str| {
        agent
            .post(format!("http://{addr}/api/v1/nodes/{path}"))
            .header("X-Pctl-Manager-Id", manager)
            .header("X-Pctl-Machine-Id", machine)
            .header("X-Pctl", "1")
    };
    let limit = match request {
        Request::Report(_) => 256 * 1024,
        Request::Node(..) => 4 * 1024 * 1024,
    };
    let failure = |err: ureq::Error| Error::Failed(format!("pctl-daemon {addr}: {err}"));
    let mut response = match request {
        Request::Report(path) => req(path).send_empty(),
        Request::Node(key, Operation::Install(file)) => req(&format!("{key}/core"))
            .header("Content-Type", "application/octet-stream")
            .send(&file),
        Request::Node(key, op) => {
            let body = serde_json::to_vec(&op)?;
            req(&format!("{key}/action"))
                .header("Content-Type", "application/json")
                .send(&body[..])
        }
    }
    .map_err(failure)?;
    if response.status().as_u16() == 403 {
        return Err(Error::Conflict(format!(
            "pctl-daemon {addr} does not match machine {machine} and manager {manager}"
        )));
    }
    let bytes = response
        .body_mut()
        .with_config()
        .limit(limit)
        .read_to_vec()
        .map_err(failure)?;
    let mut result: Value = serde_json::from_slice(&bytes).map_err(|_| {
        Error::Failed(format!(
            "Invalid pctl-daemon response from {addr} ({})",
            response.status()
        ))
    })?;
    if result["api_version"] != crate::model::API_VERSION {
        return Err(Error::Failed(format!(
            "Incompatible pctl-daemon API on {addr}"
        )));
    }
    if result["ok"] != true {
        let error = &result["error"];
        let (Some(code), Some(message)) = (error["code"].as_str(), error["message"].as_str())
        else {
            return Err(Error::Failed(format!(
                "Invalid pctl-daemon error from {addr}"
            )));
        };
        if let Some(output) = error["output"].as_str() {
            return Err(Error::Startup {
                message: format!("pctl-daemon {addr}: {message}"),
                output: output.to_owned(),
            });
        }
        return Err(Error::Node {
            address: addr,
            code: code.to_owned(),
            message: message.to_owned(),
        });
    }
    Ok(result["data"].take())
}

pub(crate) fn machines(instances: &[Instance]) -> BTreeSet<usize> {
    instances.iter().map(|i| i.machine).collect()
}

pub(crate) fn statuses(entry: &Entry, index: usize) -> Result<Vec<Status>> {
    Ok(serde_json::from_value(call(
        entry,
        index,
        Operation::Status,
    )?)?)
}

pub(crate) fn preflight(entry: &Entry, instances: &[Instance]) -> Result<()> {
    for index in machines(instances) {
        call(
            entry,
            index,
            Operation::Check {
                config: Box::new(entry.config.clone()),
                save: false,
            },
        )?;
    }
    Ok(())
}

pub(crate) fn distribute(entry: &Entry, instances: &[Instance]) -> Result<()> {
    let expected = core::check_pinned(entry)?;
    let mut bundle = None;
    for index in machines(instances) {
        let mut release = call(
            entry,
            index,
            Operation::Check {
                config: Box::new(entry.config.clone()),
                save: true,
            },
        )?;
        if release.is_null() {
            let file = match &mut bundle {
                Some(file) => file,
                None => bundle.insert(package::bundle(entry)?),
            };
            file.rewind()?;
            release = call(entry, index, Operation::Install(file.try_clone()?))?;
        }
        if expected != serde_json::from_value(release)? {
            return Err(Error::Conflict(format!(
                "Different Pain release on {}",
                entry.config.machines[index].machine.host
            )));
        }
    }
    Ok(())
}

fn assignment(config: &Cluster, machine_id: &str) -> Result<usize> {
    let index = config
        .machines
        .iter()
        .position(|node| node.machine_id == machine_id)
        .ok_or_else(|| Error::Conflict("Deployment is assigned to another machine".into()))?;
    if assigned(config, index).next().is_none() {
        return Err(Error::Invalid(format!(
            "No processes assigned to {machine_id}"
        )));
    }
    Ok(index)
}

fn assigned(config: &Cluster, index: usize) -> impl Iterator<Item = &Instance> {
    config.instances.iter().filter(move |i| i.machine == index)
}

fn check(store: &Store, entry: &Entry, index: usize, previous: Option<&Entry>) -> Result<()> {
    let config = &entry.config;
    let host = config.machines[index].machine.host;
    crate::model::check_ip(host)?;
    if let Some(old) = previous
        && (config.revision < old.config.revision
            || (config.revision == old.config.revision && *config != old.config)
            || old.config.name != config.name
            || old.config.cluster_id != config.cluster_id
            || old.config.yama_peers() != config.yama_peers()
            || old.config.package != config.package
            || old.config.tracing != config.tracing
            || old.config.template_flags != config.template_flags
            || old.config.flags != config.flags
            || !config.machines.starts_with(&old.config.machines)
            || assigned(&old.config, index).any(|old| {
                config
                    .instance(&old.id)
                    .ok()
                    .is_none_or(|new| !new.same_binding(old))
            }))
    {
        return Err(Error::Conflict(
            "Deployed machine assignments cannot change".into(),
        ));
    }
    let reserved = store.worker_ports(Some(config))?;
    for i in assigned(config, index) {
        let exists =
            previous.is_some_and(|e| e.config.instances.iter().any(|old| old.same_binding(i)));
        let dir = entry.work(i);
        if dir.is_symlink() || (!exists && dir.try_exists()?) {
            return Err(Error::Conflict(format!(
                "Unexpected directory for {}",
                i.id
            )));
        }
        if reserved.contains(&config.endpoint(i))
            || (process::inspect(&dir, &entry.bin().join(i.role.binary()))?.is_none()
                && !crate::store::available(host, i.port))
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
pub fn run(store: &Store, machine_id: &str, key: &str, op: Operation) -> Result<Value> {
    validate_name(key)?;
    let root = store.home.join("nodes");
    ensure_directory(&root)?;
    let dir = root.join(key);
    if dir.is_symlink() {
        return Err(Error::Invalid("Unexpected worker directory link".into()));
    }
    let _catalog = if matches!(op, Operation::Check { .. } | Operation::Delete) {
        Some(lock(&root)?)
    } else {
        None
    };
    let _guard = if dir.is_dir() && !matches!(op, Operation::Status | Operation::Logs { .. }) {
        Some(lock(&dir)?)
    } else {
        None
    };
    let previous = if dir.join("cluster.json").try_exists()? {
        let entry = Entry::read(dir.clone())?;
        if entry.config.deployment_id != key {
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
            phase: crate::store::Phase::Draft,
            pinned: None,
        };
        entry.config.validate(&entry.config.name)?;
        let index = assignment(&entry.config, machine_id)?;
        check(store, &entry, index, previous.as_ref())?;
        if save {
            ensure_directory(&entry.dir)?;
            if entry.config.machines[index].machine.remote().is_none() {
                core::install_local(&entry, store)?;
            }
            entry.save_snapshot()?;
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
    let index = assignment(&entry.config, machine_id)?;
    let instance = |id: &str| {
        assigned(&entry.config, index)
            .find(|i| i.id == id)
            .ok_or_else(|| Error::NotFound(format!("Unknown instance {id} on {machine_id}")))
    };
    match op {
        Operation::Install(file) => return Ok(json!(package::install_bundle(&entry, file)?)),
        Operation::Status => {
            let rows = crate::machine::parallel(8, assigned(&entry.config, index), |i| {
                lifecycle::local_status(&entry, i)
            });
            return Ok(json!(rows));
        }
        Operation::Start {
            id,
            revision,
            bootstrap,
            node_id,
        } => {
            if entry.config.revision != revision {
                return Err(Error::Conflict(
                    "Refresh the node configuration before starting".into(),
                ));
            }
            core::check_release(&entry.bin())?;
            lifecycle::start_local(&entry, instance(&id)?, bootstrap, node_id)?;
        }
        Operation::Stop { id } => lifecycle::stop_local(&entry, instance(&id)?)?,
        Operation::Flags { id, change } => {
            return crate::runtime::local(&entry, instance(&id)?, change.as_ref());
        }
        Operation::Logs { id, stdout, lines } => {
            return lifecycle::local_logs(&entry, instance(&id)?, stdout, lines);
        }
        Operation::Delete => {
            for i in assigned(&entry.config, index) {
                lifecycle::require_stopped(&entry, i)?;
            }
            fs::remove_dir_all(&entry.dir)?;
        }
        Operation::Check { .. } => unreachable!(),
    }
    Ok(Value::Null)
}
