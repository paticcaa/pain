//! Prepare machines independently of cluster IDs, role placement and core packages.
use crate::error::{Error, Result};
use crate::model::{Machine, Node, check_ip, validate_machines};
use crate::store::{Entry, Phase, Store, ensure_directory};
use crate::{agent, daemon};
use serde::Serialize;
use std::collections::HashMap;
use std::fs::File;
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};

/// Resolve the control address separately from the Pain service address.
pub fn endpoint(home: &Path, node: &Node, manager: &str) -> Result<SocketAddrV4> {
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
    plan(store, machines, request, confirmation)?.apply(store, entry)
}

/// Upgrade only the selected running agents. Do not bootstrap a replacement
/// machine or restart a stopped daemon if the inventory has changed.
pub fn upgrade(
    store: &Store,
    name: &str,
    ids: &[String],
    confirmation: Option<&str>,
) -> Result<Vec<Outcome>> {
    let (entry, _guard) = store.exclusive(name)?;
    if entry.phase != Phase::Installed {
        return Err(Error::Conflict("Deploy this cluster first".into()));
    }
    let machines: Vec<_> = entry
        .config
        .machines
        .iter()
        .filter(|node| node.machine.remote().is_some() && ids.contains(&node.machine_id))
        .map(|node| node.machine)
        .collect();
    if machines.len() != ids.len() || machines.is_empty() {
        return Err(Error::Invalid(
            "Select distinct remote machines in this cluster".into(),
        ));
    }
    let batch = inspect(store, &machines)?;
    for plan in &batch.plans {
        let plan = plan
            .as_ref()
            .map_err(|error| Error::Conflict(error.to_string()))?;
        if !plan.running_upgrade(&batch.build) {
            return Err(Error::Conflict(
                "Daemon inventory changed. Refresh the machine list.".into(),
            ));
        }
    }
    batch.approve(("upgrade", &entry.config.deployment_id), confirmation)?;
    batch.apply(store, Some(&entry))
}

// Retain the machine locks between approval and execution. A confirmation
// preview drops the locks without opening a lifecycle operation.
pub(crate) struct Preparation {
    _guards: Vec<File>,
    machines: Vec<Machine>,
    plans: Vec<Result<agent::Plan>>,
    manager: String,
    build: String,
}

pub(crate) fn plan(
    store: &Store,
    machines: &[Machine],
    request: impl Serialize,
    confirmation: Option<&str>,
) -> Result<Preparation> {
    let batch = inspect(store, machines)?;
    batch.approve(request, confirmation)?;
    Ok(batch)
}

fn inspect(store: &Store, machines: &[Machine]) -> Result<Preparation> {
    validate_machines(machines)?;
    daemon::check_catalog(&store.home)?;
    let manager = store.catalog.manager()?;
    let reserved = store.reserved_ports(None)?;
    let root = store.home.join("machines");
    ensure_directory(&root)?;
    let directory = |m: Machine| root.join(m.host.to_string());

    // Lock overlapping batches in address order. Never hold the catalog lock
    // while contacting remote machines.
    let mut ordered = machines.to_vec();
    ordered.sort_by_key(|m| m.host);
    let mut guards = Vec::new();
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
    }
    let mut seen = store.catalog.machines()?;
    let expected: HashMap<_, _> = seen
        .iter()
        .map(|(id, &machine)| (machine.host, (id.clone(), machine)))
        .collect();
    for machine in machines {
        if let Some((_, saved)) = expected.get(&machine.host)
            && saved != machine
        {
            let hint = match saved.remote() {
                Some(addr) => format!("Use the existing agent at {addr}."),
                None => "Select the local machine without a pctl port.".into(),
            };
            return Err(
                Error::Conflict(format!("{} is already registered. {hint}", saved.host))
                    .on_machine(saved.host, "registered"),
            );
        }
    }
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
    for (&machine, result) in machines.iter().zip(&mut plans) {
        let Ok(plan) = result else { continue };
        if let Some((id, _)) = expected.get(&machine.host)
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
    Ok(Preparation {
        _guards: guards,
        machines: machines.to_vec(),
        plans,
        manager,
        build,
    })
}

impl Preparation {
    fn approve(&self, request: impl Serialize, confirmation: Option<&str>) -> Result<()> {
        agent::approve(
            &self.plans,
            &self.manager,
            &self.build,
            (request, &self.machines),
            confirmation,
        )
    }

    pub fn apply(self, store: &Store, entry: Option<&Entry>) -> Result<Vec<Outcome>> {
        let results = parallel(4, self.plans, |plan| plan?.apply(store, &self.build, entry));
        let mut failure = None;
        let mut rows = Vec::new();
        for (&machine, result) in self.machines.iter().zip(results) {
            let mut row = Outcome {
                machine,
                machine_id: None,
                ready: result.is_ok(),
                error: None,
                issue: None,
                backup: None,
            };
            let result = result.and_then(|(machine_id, backup)| {
                store.catalog.register(&machine_id, machine)?;
                Ok((machine_id, backup))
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
}
