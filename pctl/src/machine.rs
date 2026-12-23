//! Prepare machines independently of cluster IDs, role placement and core packages.
use crate::error::{Error, Result};
use crate::model::{Machine, check_ip, now_ms, validate_machines};
use crate::store::{Entry, Store, ensure_directory, read_json, write_json};
use crate::{agent, daemon};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::path::PathBuf;

#[derive(Deserialize, Serialize)]
struct Registration {
    machine: Machine,
    prepared_ms: u64,
}

pub fn has_registrations(store: &Store) -> Result<bool> {
    let root = store.home.join("machines");
    if root.try_exists()? {
        for item in fs::read_dir(root)? {
            if item?.path().join("prepared.json").try_exists()? {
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
    ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    backup: Option<PathBuf>,
}

// Bound concurrent probes and transfers. Join in input order so a slow host
// cannot change the order used by templates or upgrade confirmations.
fn parallel<T: Send, U: Send>(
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
                .take(4)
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
    if daemon::is_agent(&store.home)? {
        return Err(Error::Conflict("An agent cannot manage machines".into()));
    }
    let reserved = store.reserved_ports(None)?;
    let root = store.home.join("machines");
    ensure_directory(&root)?;
    let directory = |m: Machine| root.join(m.host.to_string());
    let record = |m| directory(m).join("prepared.json");

    // Lock overlapping batches in address order. Never hold the catalog lock
    // while contacting remote machines.
    let mut ordered = machines.to_vec();
    ordered.sort_by_key(|m| m.host);
    let mut guards = Vec::new();
    for machine in ordered {
        match machine.remote() {
            None => check_ip(machine.host)?,
            Some(addr) if reserved.contains(&addr) => {
                return Err(Error::Conflict(format!("Agent address {addr} is reserved")));
            }
            Some(_) => {}
        }
        let dir = directory(machine);
        ensure_directory(&dir)?;
        let guard = File::open(dir)?;
        guard.lock()?;
        guards.push(guard);
        if let Some(saved) = read_json::<Registration>(&record(machine))?
            && saved.machine != machine
        {
            return Err(Error::Conflict(format!(
                "{} already has a different deployment mode or pctl port",
                machine.host
            )));
        }
    }

    daemon::ensure(store)?;
    let manager = daemon::manager_id(&store.home)?;
    let build = if machines.iter().any(|m| m.remote().is_some()) {
        agent::build()?
    } else {
        String::new()
    };
    let plans = parallel(machines, |machine| match machine.remote() {
        Some(addr) => agent::probe(addr, &manager, &build),
        None => Ok(None),
    });
    agent::approve(&plans, &manager, &build, (request, machines), confirmation)?;
    let results = parallel(machines.iter().copied().zip(plans), |(machine, plan)| {
        let backup = match plan? {
            Some(install) => install.apply(&build, entry)?,
            None => None,
        };
        write_json(
            &record(machine),
            &Registration {
                machine,
                prepared_ms: now_ms(),
            },
        )?;
        Ok::<_, Error>(backup)
    });
    let mut failure = None;
    let mut rows = Vec::new();
    for (&machine, result) in machines.iter().zip(results) {
        let mut row = Outcome {
            machine,
            ready: result.is_ok(),
            error: None,
            backup: None,
        };
        match result {
            Ok(backup) => row.backup = backup,
            Err(e) => {
                row.error = Some(e.to_string());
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
