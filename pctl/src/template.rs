//! Templates carry machine-relative role counts and role-wide gflags.
//! Addresses, ports, instance overrides and packages belong to deployments.
use crate::error::{Error, Result};
use crate::flags::{self, RoleFlags};
use crate::model::validate_counts;
use crate::store::{Store, lock, read_json, write_json};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub enum Command {
    List,
    Create {
        name: String,
        roles: Vec<Roles>,
        flags: RoleFlags,
    },
    Delete {
        name: String,
    },
}

#[derive(Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Roles {
    yama: u8,
    asura: u8,
    oni: u8,
}

#[derive(Serialize, Deserialize)]
struct Template {
    name: String,
    roles: Vec<Roles>,
    #[serde(default, skip_serializing_if = "RoleFlags::is_empty")]
    flags: RoleFlags,
}

pub fn run(store: &Store, command: Command) -> Result<Value> {
    let path = store.home.join("templates.json");
    let _guard = lock(&store.directory())?;
    let mut templates: Vec<Template> = read_json(&path)?.unwrap_or_default();
    match command {
        Command::List => {}
        Command::Create { name, roles, flags } => {
            if name.is_empty()
                || name.trim() != name
                || name.chars().count() > 48
                || name.chars().any(char::is_control)
            {
                return Err(Error::Invalid(
                    "Use a template name of 1–48 characters".into(),
                ));
            }
            if templates.iter().any(|t| t.name == name) {
                return Err(Error::Conflict(format!("Template already exists: {name}")));
            }
            if roles.len() > 96 {
                return Err(Error::Invalid(
                    "A template can use at most 96 machines".into(),
                ));
            }
            validate_counts(
                roles.iter().map(|r| usize::from(r.yama)).sum(),
                roles.iter().map(|r| usize::from(r.asura)).sum(),
                roles.iter().map(|r| usize::from(r.oni)).sum(),
            )?;
            flags::validate(&flags, &RoleFlags::new())?;
            templates.push(Template { name, roles, flags });
            write_json(&path, &templates)?;
        }
        Command::Delete { name } => {
            let pos = templates
                .iter()
                .position(|t| t.name == name)
                .ok_or_else(|| Error::NotFound(format!("Unknown template: {name}")))?;
            templates.remove(pos);
            write_json(&path, &templates)?;
        }
    }
    Ok(json!({"templates": templates, "flag_specs": flags::catalog()}))
}
