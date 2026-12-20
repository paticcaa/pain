//! Change one validated brpc flag on the machine that owns the process.
//! Only explicit, verified persistent changes affect subsequent starts.
use crate::error::{Error, Result};
use crate::flags::{self, Spec};
use crate::model::Instance;
use crate::store::{Entry, Store, write_json};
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
    if !entry.deployment()?.installed {
        return Err(Error::Conflict("Deploy this cluster first".into()));
    }
    let result = match entry.config.remote(instance) {
        Some(addr) => node::call(
            &entry,
            addr,
            node::Operation::Flags {
                id: id.to_owned(),
                change: change.clone(),
            },
        ),
        None => local(&entry, instance, change.as_ref()),
    };
    if let Some(change) = change {
        events::record(
            &entry,
            if result.is_ok() { "success" } else { "error" },
            json!({"kind":"flag", "instance":id, "flag":change.name, "persist":change.persist,
                   "error":result.as_ref().err().map(ToString::to_string)}),
        );
    }
    result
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

pub fn local(entry: &Entry, instance: &Instance, change: Option<&Change>) -> Result<Value> {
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
    let mut overrides = flags::instance_values(entry, instance)?;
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
            if change.value == defaults[name] {
                overrides.remove(name);
            } else {
                overrides.insert(name.to_owned(), change.value.clone());
            }
            if let Err(error) = write_json(&dir.join("flags.json"), &overrides) {
                if current.value != change.value
                    && let Err(rollback) = apply(addr, spec, &current.value)
                {
                    return Err(Error::Failed(format!(
                        "Saving {name} failed: {error}. Reverting failed: {rollback}"
                    )));
                }
                return Err(error);
            }
        }
        live.get_mut(name).unwrap().value.clone_from(&change.value);
    }
    let flags: Vec<_> = specs.iter().map(|s| {
        let name = s.name;
        let current = &live[name];
        json!({"name":name, "choices":s.choices, "reloadable":current.reloadable, "value":current.value,
               "role_value":defaults[name], "startup":overrides.get(name).unwrap_or(&defaults[name])})
    }).collect();
    Ok(json!({"instance":instance.id, "pid":task.pid, "flags":flags}))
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
