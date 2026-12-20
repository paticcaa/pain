//! The same role definitions drive template editing, startup argv and live
//! updates. Never accept arbitrary command-line switches, paths or endpoints.
use crate::error::{Error, Result};
use crate::model::{Instance, Role};
use crate::store::{Entry, read_json};
use serde::Serialize;
use std::collections::BTreeMap;

pub type Values = BTreeMap<String, String>;
pub type RoleFlags = BTreeMap<Role, Values>;

#[derive(Debug, Serialize)]
pub struct Spec {
    pub name: &'static str,
    pub default: &'static str,
    pub choices: &'static [&'static str],
    pub min: Option<i32>,
    pub runtime: bool,
}

const LEVELS: &[&str] = &["trace", "debug", "info", "warn", "error", "critical", "off"];
const BOOL: &[&str] = &["false", "true"];

impl Spec {
    fn choice(
        name: &'static str,
        default: &'static str,
        choices: &'static [&'static str],
        runtime: bool,
    ) -> Self {
        Self {
            name,
            default,
            choices,
            min: None,
            runtime,
        }
    }

    fn integer(name: &'static str, default: &'static str, min: i32) -> Self {
        Self {
            name,
            default,
            choices: &[],
            min: Some(min),
            runtime: false,
        }
    }

    pub fn validate(&self, value: &str) -> Result<()> {
        let valid = match self.min {
            // gflags also interprets leading-zero numbers as octal.
            Some(min) => value
                .parse::<i32>()
                .is_ok_and(|n| n >= min && n.to_string() == value),
            None => self.choices.contains(&value),
        };
        if !valid {
            return Err(Error::Invalid(format!("Invalid value for {}", self.name)));
        }
        Ok(())
    }
}

pub fn specs(role: Role) -> Vec<Spec> {
    let (level, idle) = match role {
        Role::Yama => ("pain_yama_log_level", "pain_yama_idle_timeout_s"),
        Role::Asura => ("pain_asura_log_level", "pain_asura_idle_timeout_s"),
        Role::Oni => ("pain_oni_log_level", "pain_oni_idle_timeout_s"),
    };
    let mut specs = vec![
        Spec::choice(level, "info", LEVELS, true),
        Spec::integer(idle, "-1", -1),
    ];
    if role == Role::Yama {
        specs.push(Spec::integer("pain_yama_heartbeat_timeout_ms", "5000", 1));
    } else {
        specs.push(Spec::integer(
            "pain_common_cluster_heartbeat_interval_ms",
            "1000",
            1,
        ));
    }
    match role {
        Role::Asura => specs.extend([
            Spec::integer("pain_asura_raft_election_timeout_ms", "5000", 1),
            Spec::integer("pain_asura_raft_snapshot_interval_s", "30", 0),
            Spec::choice("pain_asura_raft_disable_cli", "false", BOOL, false),
        ]),
        Role::Oni => specs.push(Spec::choice(
            "pain_oni_store",
            "memory://",
            &["memory://", "local://data"],
            false,
        )),
        Role::Yama => {}
    }
    specs.extend([
        Spec::choice(
            "pain_base_tracer_otlp_file_exporter_enable",
            "false",
            BOOL,
            false,
        ),
        Spec::choice("enable_rpcz", "false", BOOL, true),
        Spec::choice("log_connected", "false", BOOL, true),
        Spec::choice("log_connection_close", "false", BOOL, true),
    ]);
    specs
}

pub fn catalog() -> BTreeMap<Role, Vec<Spec>> {
    [Role::Yama, Role::Asura, Role::Oni]
        .map(|role| (role, specs(role)))
        .into()
}

fn validate_values(role: Role, values: &Values, runtime: bool) -> Result<()> {
    let specs = specs(role);
    for (name, value) in values {
        let spec = specs
            .iter()
            .find(|s| s.name == name && (!runtime || s.runtime))
            .ok_or_else(|| Error::Invalid(format!("Unsupported {} flag: {name}", role.binary())))?;
        spec.validate(value)?;
    }
    Ok(())
}

pub fn instance_values(entry: &Entry, instance: &Instance) -> Result<Values> {
    let path = entry.work(instance).join("flags.json");
    if path.is_symlink() {
        return Err(Error::Invalid("Unexpected instance flag file link".into()));
    }
    let flags = read_json(&path)?.unwrap_or_default();
    validate_values(instance.role, &flags, true)?;
    Ok(flags)
}

pub fn parse(input: &str) -> Result<RoleFlags> {
    serde_json::from_str(input).map_err(|e| Error::Invalid(format!("Invalid role flags: {e}")))
}

pub fn resolve(role: Role, template: &RoleFlags, overrides: &RoleFlags) -> Values {
    let mut flags: Values = specs(role)
        .iter()
        .map(|s| (s.name.into(), s.default.into()))
        .collect();
    for source in [template, overrides] {
        if let Some(values) = source.get(&role) {
            flags.extend(values.clone());
        }
    }
    flags
}

pub fn validate(template: &RoleFlags, overrides: &RoleFlags) -> Result<()> {
    for (&role, values) in template.iter().chain(overrides) {
        validate_values(role, values, false)?;
    }
    let timeout = resolve(Role::Yama, template, overrides)["pain_yama_heartbeat_timeout_ms"]
        .parse::<i32>()
        .unwrap();
    for role in [Role::Asura, Role::Oni] {
        let interval =
            resolve(role, template, overrides)["pain_common_cluster_heartbeat_interval_ms"]
                .parse::<i32>()
                .unwrap();
        if interval >= timeout {
            return Err(Error::Invalid(format!(
                "{}: pain_common_cluster_heartbeat_interval_ms must be less than pain_yama_heartbeat_timeout_ms",
                role.binary()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_choices_are_safe_for_their_declared_scope() {
        for (role, specs) in catalog() {
            let mut names = std::collections::HashSet::new();
            for spec in specs {
                assert!(names.insert(spec.name));
                assert!(
                    spec.name.starts_with("pain_")
                        || matches!(
                            spec.name,
                            "enable_rpcz" | "log_connected" | "log_connection_close"
                        )
                );
                spec.validate(spec.default).unwrap();
                assert_eq!(spec.min.is_some(), spec.choices.is_empty());
                for value in spec.choices {
                    spec.validate(value).unwrap();
                    if spec.runtime {
                        assert!(value.bytes().all(|b| b.is_ascii_alphanumeric()));
                    }
                }
                let flags = Values::from([(spec.name.to_string(), spec.default.to_string())]);
                assert_eq!(validate_values(role, &flags, true).is_ok(), spec.runtime);
            }
        }
    }
}
