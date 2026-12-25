//! Prepare machines independently of cluster IDs, role placement and core packages.
use crate::error::{Error, Result};
use crate::model::{Machine, Node, check_ip, now_ms, validate_machines};
use crate::store::{Entry, Store, ensure_directory, read_json, write_json};
use crate::{agent, daemon};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File};
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};

#[derive(Deserialize, Serialize)]
struct Registration {
    machine_id: String,
    machine: Machine,
    prepared_ms: u64,
}

fn registration(root: &Path, machine: Machine) -> Result<Option<Registration>> {
    let path = root.join(machine.host.to_string()).join("prepared.json");
    let saved: Option<Registration> = read_json(&path)?;
    if let Some(item) = &saved {
        daemon::validate_id(&item.machine_id)?;
        if item.machine != machine {
            let hint = match item.machine.remote() {
                Some(addr) => format!("Use the existing agent at {addr}."),
                None => "Select the local machine without a pctl port.".into(),
            };
            return Err(
                Error::Conflict(format!("{} is already registered. {hint}", machine.host))
                    .on_machine(machine.host, "registered"),
            );
        }
    }
    Ok(saved)
}

fn verify(node: &Node, registered: Option<&str>) -> Result<()> {
    if registered != Some(&node.machine_id) {
        return Err(Error::Conflict(format!(
            "Missing or changed machine registration for {}. Restore the original registration.",
            node.machine.host
        )));
    }
    Ok(())
}

/// Resolve the control address separately from the Pain service address.
pub fn endpoint(home: &Path, node: &Node, manager: &str) -> Result<SocketAddrV4> {
    let registered = registration(&home.join("machines"), node.machine)?;
    verify(node, registered.as_ref().map(|r| r.machine_id.as_str()))?;
    if let Some(addr) = node.machine.remote() {
        return Ok(addr);
    }
    let saved = daemon::settings(home)?
        .ok_or_else(|| Error::Conflict("Missing local daemon settings".into()))?;
    if saved
        .daemon(saved.listen, manager)
        .is_none_or(|id| id.machine_id != node.machine_id)
    {
        return Err(Error::Conflict("Local daemon identity changed".into()));
    }
    Ok(saved.listen)
}

fn registered_hosts(root: &Path) -> Result<HashMap<String, Machine>> {
    let mut seen = HashMap::new();
    for item in fs::read_dir(root)? {
        let path = item?.path().join("prepared.json");
        if let Some(saved) = read_json::<Registration>(&path)? {
            check_host(&mut seen, &saved.machine_id, saved.machine)?;
        }
    }
    Ok(seen)
}

fn check_host(seen: &mut HashMap<String, Machine>, id: &str, machine: Machine) -> Result<()> {
    if let Some(other) = seen.get(id)
        && *other != machine
    {
        return Err(Error::Conflict(format!(
            "Machine {id} is already registered at {}. Use the registered address.",
            other.host
        ))
        .on_machine(machine.host, "registered"));
    }
    seen.insert(id.to_owned(), machine);
    Ok(())
}

pub fn has_registrations(store: &Store, local_only: bool) -> Result<bool> {
    let root = store.home.join("machines");
    if root.try_exists()? {
        for item in fs::read_dir(root)? {
            if read_json::<Registration>(&item?.path().join("prepared.json"))?
                .is_some_and(|r| !local_only || r.machine.remote().is_none())
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

#[derive(Debug, Serialize)]
pub struct Outcome {
    #[serde(flatten)]
    machine: Machine,
    #[serde(skip_serializing_if = "Option::is_none")]
    machine_id: Option<String>,
    ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    issue: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    backup: Option<PathBuf>,
}

pub fn bindings(rows: Vec<Outcome>) -> Result<Vec<Node>> {
    rows.into_iter()
        .map(|row| {
            let machine_id = row.machine_id.ok_or_else(|| {
                Error::Conflict(format!("Unprepared machine {}", row.machine.host))
            })?;
            Ok(Node {
                machine: row.machine,
                machine_id,
            })
        })
        .collect()
}

// Bound concurrent probes, transfers and instance health checks. Join in input order so a slow host
// cannot change the order used by templates or upgrade confirmations.
pub(crate) fn parallel<T: Send, U: Send>(
    limit: usize,
    items: impl IntoIterator<Item = T>,
    run: impl Fn(T) -> U + Sync,
) -> Vec<U> {
    let mut items = items.into_iter();
    let run = &run;
    let mut results = Vec::new();
    std::thread::scope(|scope| {
        loop {
            let jobs: Vec<_> = items
                .by_ref()
                .take(limit)
                .map(|item| scope.spawn(move || run(item)))
                .collect();
            if jobs.is_empty() {
                break;
            }
            results.extend(
                jobs.into_iter()
                    .map(|job| job.join().expect("machine worker panicked")),
            );
        }
    });
    results
}

pub fn prepare(
    store: &Store,
    machines: &[Machine],
    request: impl Serialize,
    entry: Option<&Entry>,
    confirmation: Option<&str>,
) -> Result<Vec<Outcome>> {
    validate_machines(machines)?;
    daemon::check_catalog(&store.home)?;
    let reserved = store.reserved_ports(None)?;
    let root = store.home.join("machines");
    ensure_directory(&root)?;
    let directory = |m: Machine| root.join(m.host.to_string());

    // Lock overlapping batches in address order. Never hold the catalog lock
    // while contacting remote machines.
    let mut ordered = machines.to_vec();
    ordered.sort_by_key(|m| m.host);
    let mut guards = Vec::new();
    let mut expected = HashMap::new();
    for machine in ordered {
        match machine.remote() {
            None => check_ip(machine.host).map_err(|e| e.on_machine(machine.host, "local"))?,
            Some(addr) if reserved.contains(&addr) => {
                return Err(Error::Conflict(format!("Agent address {addr} is reserved"))
                    .on_machine(machine.host, "reserved"));
            }
            Some(_) => {}
        }
        let dir = directory(machine);
        ensure_directory(&dir)?;
        let guard = File::open(dir)?;
        guard.lock()?;
        guards.push(guard);
        expected.insert(
            machine.host,
            registration(&root, machine)?.map(|item| item.machine_id),
        );
    }

    // Losing prepared.json must not turn an assigned address into a fresh
    // installation, even for an independent machine prepare request.
    for cluster in store.readable()? {
        for node in &cluster.config.machines {
            if let Some(saved) = expected.get(&node.machine.host) {
                verify(node, saved.as_deref())?;
            }
        }
    }
    let manager = daemon::catalog(store)?;
    if machines.iter().any(|m| m.remote().is_none()) {
        daemon::ensure(store)?;
    }
    let saved = daemon::settings(&store.home)?;
    let local = saved
        .as_ref()
        .and_then(|s| s.service.identity())
        .map(|id| id.machine_id.as_str());
    let build = if machines.iter().any(|m| m.remote().is_some()) {
        agent::digest(&daemon::binary()?)?
    } else {
        String::new()
    };
    let mut plans = parallel(4, machines, |machine| match machine.remote() {
        Some(addr) => agent::probe(addr, &manager, local, &build),
        None => local
            .map(|id| agent::Plan::Ready(id.to_owned()))
            .ok_or_else(|| Error::Conflict("Missing local daemon settings".into())),
    });
    let mut seen = registered_hosts(&root)?;
    for (&machine, result) in machines.iter().zip(&mut plans) {
        let Ok(plan) = result else { continue };
        if let Some(id) = &expected[&machine.host]
            && plan.machine_id() != Some(id)
        {
            *result = Err(Error::Conflict(format!(
                "Missing or changed identity at {}. Restore the original registration.",
                machine.host
            ))
            .on_machine(machine.host, "identity"));
        } else if let Some(id) = plan.machine_id()
            && let Err(e) = check_host(&mut seen, id, machine)
        {
            *result = Err(e);
        }
    }
    agent::approve(&plans, &manager, &build, (request, machines), confirmation)?;
    let results = parallel(4, plans, |plan| plan?.apply(&build, entry));
    // Different addresses can refer to one machine. Serialize just the final
    // uniqueness check and publication across concurrent batches.
    let registry = File::open(&root)?;
    registry.lock()?;
    let mut seen = registered_hosts(&root)?;
    let mut failure = None;
    let mut rows = Vec::new();
    for (&machine, result) in machines.iter().zip(results) {
        let mut row = Outcome {
            machine,
            machine_id: None,
            ready: result.is_ok(),
            error: None,
            issue: None,
            backup: None,
        };
        let result = result.and_then(|(machine_id, backup)| {
            check_host(&mut seen, &machine_id, machine)?;
            let item = Registration {
                machine,
                machine_id,
                prepared_ms: now_ms(),
            };
            write_json(&directory(machine).join("prepared.json"), &item)?;
            Ok((item.machine_id, backup))
        });
        match result {
            Ok((id, backup)) => {
                row.machine_id = Some(id);
                row.backup = backup;
            }
            Err(e) => {
                row.ready = false;
                row.error = Some(e.to_string());
                if let Error::Machine { issue, .. } = &e {
                    row.issue = Some(issue);
                }
                failure.get_or_insert(e);
            }
        }
        rows.push(row);
    }
    if let Some(source) = failure {
        return Err(Error::Preparation {
            source: Box::new(source),
            machines: rows,
        });
    }
    Ok(rows)
}
