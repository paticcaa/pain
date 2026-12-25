//! Change one validated brpc flag on the machine that owns the process.
//! Only explicit, verified persistent changes affect subsequent starts.
use crate::error::{Error, Result};
use crate::flags::{self, Spec};
use crate::model::Instance;
use crate::store::{Entry, Phase, Store};
use crate::{core, events, node, process};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::net::SocketAddrV4;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub name: String,
    pub value: String,
    pub persist: bool,
    pub pid: Option<u32>,
    pub expected: Option<String>,
}

pub fn run(store: &Store, cluster: &str, id: &str, change: Option<Change>) -> Result<Value> {
    let (entry, _guard) = store.exclusive(cluster)?;
    let instance = entry.config.instance(id)?;
    if entry.phase != Phase::Installed {
        return Err(Error::Conflict("Deploy this cluster first".into()));
    }
    let result = update(store, &entry, instance, change.as_ref());
    if let Some(change) = change {
        events::record(
            store,
            &entry,
            events::Event {
                instance: Some(id),
                attributes: json!({"flag":change.name,"persist":change.persist}),
                ..events::Event::result("flag", id, result.as_ref().err())
            },
        );
    }
    result
}

fn update(
    store: &Store,
    entry: &Entry,
    instance: &Instance,
    change: Option<&Change>,
) -> Result<Value> {
    let send = |change| {
        node::call(
            entry,
            instance.machine,
            node::Operation::Flags {
                id: instance.id.clone(),
                change,
            },
        )
    };
    let mut reply = send(change.cloned())?;
    let previous = reply.as_object_mut().and_then(|v| v.remove("previous"));
    let Some(change) = change.filter(|c| c.persist) else {
        return Ok(reply);
    };
    let pid = serde_json::from_value(reply["pid"].clone())?;
    let previous: String = serde_json::from_value(
        previous.ok_or_else(|| Error::Failed("Missing previous flag value".into()))?,
    )?;
    let mut next = instance.clone();
    set_override(entry, &mut next, change);
    let result = if next == *instance {
        Ok(())
    } else {
        store.catalog.overrides(&entry.config, &next)
    };
    // A dropped commit reply is ambiguous. Re-read before attempting
    // compensation. The daemon checks both the PID and current value.
    let saved = store.get(&entry.config.name)?;
    if let Err(error) = result {
        if saved.config == entry.config && previous != change.value {
            send(Some(Change {
                name: change.name.clone(),
                value: previous,
                persist: false,
                pid: Some(pid),
                expected: Some(change.value.clone()),
            }))
            .map_err(|rollback| {
                Error::Failed(format!(
                    "Saving the flag failed: {error}. Reverting failed: {rollback}"
                ))
            })?;
        }
        if saved.config.deployment_id != entry.config.deployment_id
            || saved.config.revision != entry.config.revision + 1
            || saved.config.instance(&instance.id)? != &next
        {
            return Err(error);
        }
    }
    // Repeating a persisted change also repairs an earlier failed sync.
    node::distribute(&saved, std::slice::from_ref(&next)).map_err(|e| {
        Error::Failed(format!(
            "Flag saved, but daemon configuration sync failed: {e}"
        ))
    })?;
    Ok(reply)
}

fn set_override(entry: &Entry, instance: &mut Instance, change: &Change) {
    let defaults = flags::resolve(
        instance.role,
        &entry.config.template_flags,
        &entry.config.flags,
    );
    if defaults.get(&change.name) == Some(&change.value) {
        instance.overrides.remove(&change.name);
    } else {
        instance
            .overrides
            .insert(change.name.clone(), change.value.clone());
    }
}

#[derive(Debug)]
struct Live {
    value: String,
    reloadable: bool,
}

// With console=1 brpc returns "name (R) | value (default:...) | help | file".
// Parse only the exact, bounded list of flags requested from the local process.
fn parse(text: &str, specs: &[Spec]) -> Result<BTreeMap<String, Live>> {
    let mut result = BTreeMap::new();
    for line in text.lines() {
        let Some((field, rest)) = line.split_once(" | ") else {
            continue;
        };
        let name = field.strip_suffix(" (R)").unwrap_or(field);
        let Some(spec) = specs.iter().find(|s| s.name == name) else {
            continue;
        };
        let Some((raw, _)) = rest.split_once(" | ") else {
            continue;
        };
        let value = raw.split_once(" (default:").map_or(raw, |(value, _)| value);
        if spec.validate(value).is_err() || result.contains_key(name) {
            return Err(Error::Failed(format!("Invalid brpc response for {name}")));
        }
        result.insert(
            name.to_owned(),
            Live {
                value: value.to_owned(),
                reloadable: name != field,
            },
        );
    }
    if result.len() != specs.len() {
        return Err(Error::Failed("Incomplete brpc flag response".into()));
    }
    Ok(result)
}

fn request(addr: SocketAddrV4, path: &str) -> Result<String> {
    let failure = |e: ureq::Error| Error::Failed(format!("brpc flags on {addr}: {e}"));
    let mut response = node::http(3)
        .get(format!("http://{addr}/flags/{path}"))
        .call()
        .map_err(failure)?;
    if !response.status().is_success() {
        return Err(Error::Failed(format!(
            "brpc flags on {addr}: {}",
            response.status()
        )));
    }
    response
        .body_mut()
        .with_config()
        .limit(64 * 1024)
        .read_to_string()
        .map_err(failure)
}

fn read(addr: SocketAddrV4, specs: &[Spec]) -> Result<BTreeMap<String, Live>> {
    let names = specs.iter().map(|s| s.name).collect::<Vec<_>>().join(",");
    parse(&request(addr, &format!("{names}?console=1"))?, specs)
}

fn apply(addr: SocketAddrV4, spec: &Spec, value: &str) -> Result<()> {
    // Names and values come from the runtime catalog, never from free text.
    spec.validate(value)?;
    request(addr, &format!("{}?console=1&setvalue={value}", spec.name))?;
    let actual = read(addr, std::slice::from_ref(spec))?;
    if actual[spec.name].value != value {
        return Err(Error::Failed(format!(
            "Could not verify {} on {addr}",
            spec.name
        )));
    }
    Ok(())
}

pub(crate) fn local(entry: &Entry, instance: &Instance, change: Option<&Change>) -> Result<Value> {
    core::check_release(&entry.bin())?;
    let role = instance.role;
    let specs: Vec<_> = flags::specs(role)
        .into_iter()
        .filter(|s| s.runtime)
        .collect();
    let requested = change
        .map(|c| {
            let spec = specs.iter().find(|s| s.name == c.name).ok_or_else(|| {
                Error::Invalid(format!(
                    "Not a runtime flag for {}: {}",
                    role.binary(),
                    c.name
                ))
            })?;
            spec.validate(&c.value)?;
            Ok::<_, Error>((spec, c))
        })
        .transpose()?;
    let dir = entry.work(instance);
    let task = process::inspect(&dir, &entry.bin().join(role.binary()))?
        .ok_or_else(|| Error::Conflict(format!("{} is not running", instance.id)))?;
    let addr = entry.config.endpoint(instance);
    let defaults = flags::resolve(role, &entry.config.template_flags, &entry.config.flags);
    let mut next = instance.clone();
    let mut previous = None;
    let mut live = read(addr, &specs)?;
    if let Some((spec, change)) = requested {
        let name = spec.name;
        let current = &live[name];
        if !current.reloadable {
            return Err(Error::Conflict(format!("This core cannot reload {name}")));
        }
        if change.pid.is_some_and(|p| p != task.pid)
            || change
                .expected
                .as_ref()
                .is_some_and(|v| *v != current.value)
        {
            return Err(Error::Conflict(
                "Process or value changed. Refresh and retry.".into(),
            ));
        }
        if current.value != change.value {
            apply(addr, spec, &change.value)?;
        }
        if change.persist {
            previous = Some(current.value.clone());
            set_override(entry, &mut next, change);
        }
        live.get_mut(name).unwrap().value.clone_from(&change.value);
    }
    let flags: Vec<_> = specs.iter().map(|s| {
        let name = s.name;
        let current = &live[name];
        json!({"name":name, "choices":s.choices, "reloadable":current.reloadable, "value":current.value,
               "role_value":defaults[name], "startup":next.overrides.get(name).unwrap_or(&defaults[name])})
    }).collect();
    Ok(json!({"instance":instance.id, "pid":task.pid, "flags":flags, "previous":previous}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Role;

    #[test]
    fn only_exact_reloadable_flags_are_writable() {
        let specs = flags::specs(Role::Asura);
        let level = &specs[..1];
        let row =
            "pain_asura_log_level (R) | info (default:debug) | Log level | src/asura/main.cc\n";
        let values = parse(row, level).unwrap();
        assert!(values["pain_asura_log_level"].reloadable);
        assert_eq!(values["pain_asura_log_level"].value, "info");
        let old = parse("pain_asura_log_level | debug | Log level | main.cc", level).unwrap();
        assert!(!old["pain_asura_log_level"].reloadable);
        for bad in [
            String::new(),
            row.repeat(2),
            row.replace("(R)", "(R) (R)"),
            row.replace("info", "unknown"),
            row.replace("asura", "oni"),
        ] {
            assert!(parse(&bad, level).is_err());
        }
    }
}
