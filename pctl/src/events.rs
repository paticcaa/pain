//! A bounded timeline per managed cluster. Polling records transitions, not
//! samples. A running operation is projected from the catalog until it ends.
use crate::error::Result;
use crate::model::{Health, OperationDetail, TimedStep, now_ms};
use crate::store::{Entry, Store, read_json, write_json};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::os::unix::fs::OpenOptionsExt;

const LIMIT: usize = 500;

#[derive(Default, Serialize, Deserialize)]
struct History {
    sequence: u64,
    observed: BTreeMap<String, (Health, Option<bool>)>,
    events: VecDeque<Value>,
}

impl History {
    fn read(entry: &Entry) -> Result<Self> {
        Ok(read_json(&entry.dir.join("events.json"))?.unwrap_or_default())
    }

    fn push(&mut self, time: u64, level: &str, mut event: Value) {
        self.sequence += 1;
        event["id"] = json!(self.sequence);
        event["time_ms"] = json!(time);
        event["level"] = json!(level);
        // Steps are collected at completion. An agent upgrade can already
        // have been recorded between two of them.
        let index = self
            .events
            .partition_point(|e| e["time_ms"].as_u64().is_some_and(|t| t > time));
        self.events.insert(index, event);
        self.events.truncate(LIMIT);
    }

    fn operation(&mut self, detail: &OperationDetail) {
        let op = &detail.summary;
        let event = |kind: &str| {
            json!({
                "kind": kind, "operation_id": op.operation_id,
                "action": op.action, "instance": op.instance
            })
        };
        let target = |step: &TimedStep| json!({"kind":step.kind, "instance":step.instance});
        self.push(op.started_at_ms, "info", event("begin"));
        for step in &detail.steps {
            let mut item = event("step");
            item["step"] = target(step);
            self.push(
                step.finished_at_ms.unwrap_or(step.started_at_ms),
                if step.status == "succeeded" {
                    "success"
                } else {
                    "info"
                },
                item,
            );
        }
        if let Some(end) = op.finished_at_ms {
            let mut item = event("finish");
            item["status"] = json!(op.status);
            item["step_count"] = json!(detail.steps.len());
            let success = op.status == "succeeded";
            if !success && let Some(last) = detail.steps.last() {
                item["step"] = target(last);
            }
            self.push(end, if success { "success" } else { "error" }, item);
        }
        // The command accounts for the expected transitions. Establish a fresh
        // baseline at the next idle observation.
        self.observed.clear();
    }
}

// Observation and command writers can run in different CLI processes. Keep
// this short lock separate from the potentially long-running deployment lock.
fn update_locked(entry: &Entry, change: impl FnOnce(&mut History) -> bool) -> Result<()> {
    let guard = File::options()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(entry.dir.join("events.lock"))?;
    guard.lock()?;
    let mut history = History::read(entry)?;
    if change(&mut history) {
        write_json(&entry.dir.join("events.json"), &history)?;
    }
    Ok(())
}

// A damaged history must not prevent a stop, hide a failed launch or report
// that an already committed configuration change failed. Reads still report it.
fn update(entry: &Entry, change: impl FnOnce(&mut History) -> bool) {
    if let Err(error) = update_locked(entry, change) {
        eprintln!("Cannot update events for {}: {error}", entry.config.name);
    }
}

pub fn record(entry: &Entry, level: &str, event: Value) {
    update(entry, |history| {
        history.push(now_ms(), level, event);
        true
    })
}

pub(crate) fn finish(store: &Store, entry: &Entry, id: &str) {
    match store.catalog.operation(&entry.config.deployment_id, id) {
        Ok(op) => update(entry, |history| {
            history.operation(&op);
            true
        }),
        Err(error) => eprintln!("Cannot summarize operation {id}: {error}"),
    }
}

pub fn observe(entry: &Entry, states: BTreeMap<String, (Health, Option<bool>)>) {
    update(entry, |history| history.observe(states))
}

impl History {
    fn observe(&mut self, states: BTreeMap<String, (Health, Option<bool>)>) -> bool {
        if self.observed == states {
            return false;
        }
        let time = now_ms();
        for (id, &(health, online)) in &states {
            let Some(&(old, previous)) = self.observed.get(id) else {
                continue;
            };
            if health != old {
                let level = match health {
                    Health::Running => "success",
                    Health::Stopped => "info",
                    Health::Unknown => "warning",
                    Health::Exited | Health::Unhealthy => "error",
                };
                self.push(
                    time,
                    level,
                    json!({"kind":"health","instance":id,"health":health}),
                );
            } else if let (Some(was), Some(is)) = (previous, online)
                && was != is
            {
                self.push(
                    time,
                    if is { "success" } else { "warning" },
                    json!({"kind":"heartbeat","instance":id,"online":is}),
                );
            }
        }
        self.observed = states;
        true
    }
}

pub fn list(store: &Store, entry: &Entry) -> Result<Value> {
    let current = store.progress(entry)?;
    let mut history = History::read(entry)?;
    if let Some(op) = current.filter(|op| op.status == "running")
        && !history
            .events
            .iter()
            .any(|e| e["operation_id"] == op.operation_id)
    {
        history.operation(
            &store
                .catalog
                .operation(&entry.config.deployment_id, &op.operation_id)?,
        );
    }
    Ok(json!({"events":history.events}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_observations_only_log_changes() {
        let mut history = History::default();
        for (health, online) in [
            (Health::Running, true),
            (Health::Running, true),
            (Health::Running, false),
            (Health::Running, false),
            (Health::Unknown, false),
            (Health::Running, true),
        ] {
            history.observe(BTreeMap::from([(
                "asura-1".to_owned(),
                (health, Some(online)),
            )]));
        }
        let events = history.events;
        assert_eq!(events.len(), 3);
        assert_eq!(events[0]["health"], "running");
        assert_eq!(events[1]["level"], "warning");
        assert_eq!(events[2]["kind"], "heartbeat");
    }

    #[test]
    fn completed_steps_do_not_move_upgrades_before_deployment() {
        let mut history = History::default();
        history.push(20, "success", json!({"kind":"agent_upgrade"}));
        history.push(10, "info", json!({"kind":"begin"}));
        history.push(30, "success", json!({"kind":"finish"}));
        let events: Vec<_> = history
            .events
            .iter()
            .map(|e| e["kind"].as_str().unwrap())
            .collect();
        assert_eq!(events, ["finish", "agent_upgrade", "begin"]);
    }

    #[test]
    fn recent_events_are_bounded_and_ordered_even_with_matching_times() {
        let mut history = History::default();
        for _ in 0..LIMIT + 10 {
            history.push(123, "info", json!({"kind":"create"}));
        }
        assert_eq!(history.events.len(), LIMIT);
        assert_eq!(history.events.front().unwrap()["id"], LIMIT + 10);
        assert_eq!(history.events.back().unwrap()["id"], 11);
    }
}
