use super::{
    Catalog, invalid,
    sql::{Db, Row},
};
use crate::error::{Error, Result};
use crate::model::{Package, Release};
use crate::template::{Command, Template};

pub(super) fn package(row: Row) -> Result<Package> {
    Ok(Package {
        id: row.get("sha256")?,
        name: row.get("name")?,
        release: Release {
            version: row.get("version")?,
            management_api: row
                .get::<i32>("management_api")?
                .try_into()
                .map_err(|_| invalid())?,
        },
    })
}

impl Db {
    pub(super) fn package(&mut self, id: &str) -> Result<Option<Package>> {
        self.one(
            "SELECT sha256, name, version, management_api FROM packages WHERE sha256=?",
            &[&id],
            package,
        )
    }
}

impl Catalog {
    pub fn package(&self, id: &str) -> Result<Package> {
        self.read(|db| {
            db.package(id)?
                .ok_or_else(|| Error::NotFound(format!("Unknown package: {id}")))
        })
    }

    pub fn packages(&self) -> Result<Vec<Package>> {
        self.read(|db| {
            db.query(
                "SELECT sha256, name, version, management_api FROM packages ORDER BY name, sha256",
                &[],
                package,
            )
        })
    }

    pub fn publish(&self, package: Package) -> Result<Package> {
        self.write(|db| {
            if let Some(saved) = db.package(&package.id)? {
                if saved.release != package.release {
                    return Err(Error::Conflict("The package manifest changed".into()));
                }
                return Ok(saved);
            }
            db.exec(
                "INSERT INTO packages (sha256, name, version, management_api) VALUES (?, ?, ?, ?)",
                &[
                    &package.id,
                    &package.name,
                    &package.release.version,
                    &(package.release.management_api as i32),
                ],
            )?;
            Ok(package)
        })
    }

    pub fn templates(&self, command: Command) -> Result<Vec<Template>> {
        let access = match command {
            Command::List => super::Access::Read,
            _ => super::Access::Write,
        };
        self.transaction(access, |db| {
            match command {
                Command::List => {}
                Command::Create { name, roles, flags } => {
                    db.exec(
                        "INSERT INTO templates (name, roles_json, flags_json) VALUES (?, ?, ?)",
                        &[
                            &name,
                            &serde_json::to_string(&roles)?,
                            &serde_json::to_string(&flags)?,
                        ],
                    )?;
                }
                Command::Delete { name } => {
                    if db.exec("DELETE FROM templates WHERE name=?", &[&name])? != 1 {
                        return Err(Error::NotFound(format!("Unknown template: {name}")));
                    }
                }
            }
            db.query(
                "SELECT name, roles_json, flags_json FROM templates ORDER BY name",
                &[],
                |row| {
                    Ok(Template {
                        name: row.get("name")?,
                        roles: row.json("roles_json")?,
                        flags: row.json("flags_json")?,
                    })
                },
            )
        })
    }
}
