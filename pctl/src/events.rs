//! Best-effort control-plane events. Actions and their detailed results are
//! committed separately, so losing a notification cannot change the outcome.
pub mod otlp;
mod query;
mod relay;

use crate::error::{Error, Result};
use crate::model::{Health, OperationDetail, TimedStep, now_ms, validate_name};
use crate::store::{Entry, Store};
pub use query::Query;
pub use relay::collect;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(crate) struct Event<'a> {
    pub time_ms: i64,
    pub level: &'a str,
    pub kind: &'a str,
    pub source: &'a str,
    pub instance: Option<&'a str>,
    pub object: Option<&'a str>,
    pub operation_id: Option<&'a str>,
    pub trace_id: Option<&'a str>,
    pub span_id: Option<&'a str>,
    pub attributes: Value,
    pub error: Option<&'a str>,
}

impl<'a> Event<'a> {
    pub fn new(kind: &'a str, level: &'a str, object: &'a str) -> Self {
        Self {
            time_ms: now_ms() as i64,
            level,
            kind,
            source: "pctl",
            instance: None,
            object: Some(object),
            operation_id: None,
            trace_id: None,
            span_id: None,
            attributes: json!({}),
            error: None,
        }
    }

    // Store stable codes only. Raw diagnostics can include arguments or output.
    pub fn result(kind: &'a str, object: &'a str, error: Option<&'a Error>) -> Self {
        let level = if error.is_some() { "error" } else { "success" };
        Self {
            error: error.map(Error::code),
            ..Self::new(kind, level, object)
        }
    }
}

pub fn list(store: &Store, name: &str, query: Query) -> Result<Value> {
    validate_name(name)?;
    store.catalog.events(name, query)
}

fn report(entry: &Entry, result: Result<()>) {
    if let Err(error) = result {
        eprintln!("Cannot record events for {}: {error}", entry.config.name);
    }
}

pub(crate) fn record(store: &Store, entry: &Entry, event: Event<'_>) {
    report(
        entry,
        store
            .catalog
            .append_events(&entry.config.deployment_id, &[event], None),
    );
}

fn summary<'a>(name: &'a str, detail: &'a OperationDetail) -> Vec<Event<'a>> {
    let op = &detail.summary;
    let mut batch = Vec::with_capacity(detail.steps.len() + 1);
    let target = |step: &TimedStep| json!({"kind":step.kind, "instance":step.instance});
    for step in &detail.steps {
        let instance = step.instance.as_deref().or(op.instance.as_deref());
        let level = if step.status == "succeeded" {
            "success"
        } else {
            "info"
        };
        batch.push(Event {
            time_ms: step.finished_at_ms.unwrap_or(step.started_at_ms) as i64,
            instance,
            operation_id: Some(&op.operation_id),
            attributes: json!({"action":op.action, "step":target(step)}),
            ..Event::new("step", level, instance.unwrap_or(name))
        });
    }
    let success = op.status == "succeeded";
    let failed_step = detail.steps.last().filter(|_| !success);
    let instance = op
        .instance
        .as_deref()
        .or_else(|| failed_step?.instance.as_deref());
    let mut attributes =
        json!({"action":op.action, "status":op.status, "step_count":detail.steps.len()});
    if let Some(step) = failed_step {
        attributes["step"] = target(step);
    }
    batch.push(Event {
        time_ms: op.finished_at_ms.unwrap_or(op.started_at_ms) as i64,
        instance,
        operation_id: Some(&op.operation_id),
        attributes,
        error: op.error_code.as_deref(),
        ..Event::new(
            "finish",
            if success { "success" } else { "error" },
            instance.unwrap_or(name),
        )
    });
    batch
}

pub(crate) fn finish(store: &Store, entry: &Entry, id: &str) {
    let deployment = &entry.config.deployment_id;
    report(
        entry,
        store.catalog.operation(deployment, id).and_then(|op| {
            store
                .catalog
                .append_events(deployment, &summary(&entry.config.name, &op), None)
        }),
    );
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default)]
struct Observation {
    operation: Option<String>,
    health: BTreeMap<String, Health>,
}

// A completed command establishes a new process health baseline. Only Yama
// knows whether a heartbeat expired between two polls.
impl Observation {
    fn changes(&self, previous: &Self) -> Vec<Event<'_>> {
        let mut events = Vec::new();
        if previous.operation != self.operation {
            return events;
        }
        for (id, &health) in &self.health {
            let Some(&old) = previous.health.get(id) else {
                continue;
            };
            if health != old {
                let level = match health {
                    Health::Running => "success",
                    Health::Stopped => "info",
                    Health::Unknown => "warning",
                    Health::Exited | Health::Unhealthy => "error",
                };
                events.push(Event {
                    instance: Some(id),
                    attributes: json!({"health":health}),
                    ..Event::new("health", level, id)
                });
            }
        }
        events
    }
}

pub(crate) fn observe(
    store: &Store,
    entry: &Entry,
    operation: Option<&str>,
    health: BTreeMap<String, Health>,
) {
    let deployment = &entry.config.deployment_id;
    let current = Observation {
        operation: operation.map(str::to_owned),
        health,
    };
    report(
        entry,
        store.catalog.observed(deployment).and_then(|before| {
            let after = serde_json::to_string(&current)?;
            if before == after {
                return Ok(());
            }
            let batch = current.changes(&serde_json::from_str(&before)?);
            store
                .catalog
                .append_events(deployment, &batch, Some((&before, &after)))
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observations_report_transitions_once_and_reset_after_a_command() {
        let observe = |op: &str, health| Observation {
            operation: Some(op.to_owned()),
            health: BTreeMap::from([("oni-1".into(), health)]),
        };
        let running = observe("start", Health::Running);
        let unknown = observe("start", Health::Unknown);
        let stopped = observe("stop", Health::Stopped);
        assert!(running.changes(&Observation::default()).is_empty());
        assert!(running.changes(&running).is_empty());
        let lost = unknown.changes(&running);
        assert_eq!(lost.len(), 1);
        assert_eq!(lost[0].kind, "health");
        assert_eq!(lost[0].attributes["health"], "unknown");
        assert_eq!(running.changes(&unknown)[0].level, "success");
        assert!(stopped.changes(&running).is_empty());
    }
}
