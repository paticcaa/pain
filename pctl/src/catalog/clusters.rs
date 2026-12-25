use super::{
    Catalog, invalid, machines, resources,
    sql::{Db, Row},
};
use crate::error::{Error, ErrorCode, Result};
use crate::model::{Cluster, Instance, Release, Role, SCHEMA_VERSION};
use crate::store::{Entry, Phase};
use std::path::{Path, PathBuf};

pub(super) fn changed() -> Error {
    Error::Conflict("Deployment or configuration changed. Refresh and retry.".into())
}

fn deployment(row: Row, dir: &Path) -> Result<Entry> {
    let pinned = match (
        row.get::<Option<String>>("pinned_version")?,
        row.get::<Option<i32>>("pinned_api")?,
    ) {
        (Some(version), Some(api)) => Some(Release {
            version,
            management_api: api.try_into().map_err(|_| invalid())?,
        }),
        (None, None) => None,
        _ => return Err(invalid()),
    };
    let phase = match row.get::<String>("phase")?.as_str() {
        "draft" if pinned.is_none() => Phase::Draft,
        "pinned" if pinned.is_some() => Phase::Pinned,
        "installed" if pinned.is_some() => Phase::Installed,
        "deleting" => Phase::Deleting,
        _ => return Err(invalid()),
    };
    let created_ms = u64::try_from(row.get::<i64>("created_ms")?).map_err(|_| invalid())?;
    let config = Cluster {
        schema: SCHEMA_VERSION,
        revision: row.get("revision")?,
        name: row.get("cluster_name")?,
        created_at: created_ms / 1000,
        deployment_id: row.get("deployment_id")?,
        cluster_id: row
            .get::<i64>("cluster_id")?
            .try_into()
            .map_err(|_| invalid())?,
        tracing: row.get::<i32>("tracing")? != 0,
        template_flags: row.json("template_flags_json")?,
        flags: row.json("flags_json")?,
        machines: vec![],
        instances: vec![],
        package: match row.get::<Option<String>>("package_sha256")? {
            Some(_) => Some(resources::package(row)?),
            None => None,
        },
    };
    Ok(Entry {
        dir: dir.to_owned(),
        config,
        phase,
        pinned,
    })
}

fn instance(row: Row) -> Result<Instance> {
    Ok(Instance {
        id: row.get("instance_id")?,
        role: match row.get::<String>("role_name")?.as_str() {
            "yama" => Role::Yama,
            "asura" => Role::Asura,
            "oni" => Role::Oni,
            _ => return Err(invalid()),
        },
        machine: row
            .get::<i32>("ordinal")?
            .try_into()
            .map_err(|_| invalid())?,
        port: row.get::<i32>("port")?.try_into().map_err(|_| invalid())?,
        overrides: row.json("overrides_json")?,
    })
}

impl Catalog {
    // Commit the sequence separately. A failed publish can leave a gap but
    // deleting a deployment must never make its ID available again.
    pub fn allocate(&self) -> Result<u32> {
        self.write(|db| {
            let last = db
                .one(
                    "SELECT last_cluster_id FROM catalog WHERE slot=1",
                    &[],
                    |r| r.get::<i64>("last_cluster_id"),
                )?
                .ok_or_else(invalid)?;
            if db
                .one(
                    "SELECT cluster_id FROM clusters WHERE cluster_id>? LIMIT 1",
                    &[&last],
                    |_| Ok(()),
                )?
                .is_some()
            {
                return Err(Error::Failed(
                    "Cluster ID sequence is behind the catalog".into(),
                ));
            }
            let next = u32::try_from(last)
                .map_err(|_| invalid())?
                .checked_add(1)
                .ok_or_else(|| {
                    Error::from_status(
                        ErrorCode::PainErrResourceExhausted as i32,
                        "Cluster IDs exhausted".into(),
                    )
                })?;
            db.exec(
                "UPDATE catalog SET last_cluster_id=? WHERE slot=1",
                &[&i64::from(next)],
            )?;
            Ok(next)
        })
    }

    pub fn names(&self) -> Result<Vec<String>> {
        self.read(|db| {
            db.query("SELECT name FROM clusters ORDER BY name", &[], |r| {
                r.get("name")
            })
        })
    }

    pub fn targets(&self) -> Result<Vec<serde_json::Value>> {
        self.read(|db| {
            db.query(
                "SELECT c.name, m.host, i.port, i.role_name, i.instance_id FROM clusters c
                 JOIN instances i ON i.deployment_id=c.deployment_id
                 JOIN machines m ON m.machine_id=i.machine_id
                 WHERE c.phase IN ('pinned','installed') ORDER BY c.name, i.ordinal",
                &[],
                |row| {
                    let host: std::net::Ipv4Addr =
                        row.get::<String>("host")?.parse().map_err(|_| invalid())?;
                    let port: i32 = row.get("port")?;
                    Ok(serde_json::json!({
                        "targets": [format!("{host}:{port}")],
                        "labels": { "cluster": row.get::<String>("name")?,
                                    "role": row.get::<String>("role_name")?,
                                    "process": row.get::<String>("instance_id")? }
                    }))
                },
            )
        })
    }

    pub fn get(&self, name: &str, dir: PathBuf) -> Result<Entry> {
        self.read(|db| {
            let mut entry = db
                .one(
                    "SELECT c.deployment_id, c.cluster_id, c.name AS cluster_name, c.revision,
                        c.created_ms, c.phase, c.tracing, c.package_sha256, c.pinned_version,
                        c.management_api AS pinned_api, c.template_flags_json, c.flags_json,
                        p.sha256, p.name, p.version, p.management_api
                 FROM clusters c LEFT JOIN packages p ON p.sha256=c.package_sha256
                 WHERE c.name=?",
                    &[&name],
                    |row| deployment(row, &dir),
                )?
                .ok_or_else(|| Error::NotFound(format!("Unknown cluster: {name}")))?;

            let id = &entry.config.deployment_id;
            entry.config.machines = db.query(
                "SELECT m.machine_id, m.host, m.pctl_port FROM cluster_machines cm
                 JOIN machines m ON m.machine_id=cm.machine_id
                 WHERE cm.deployment_id=? ORDER BY cm.ordinal",
                &[id],
                machines::node,
            )?;
            entry.config.instances = db.query(
                "SELECT i.instance_id, i.role_name, cm.ordinal, i.port, i.overrides_json
                 FROM instances i JOIN cluster_machines cm
                    ON cm.deployment_id=i.deployment_id AND cm.machine_id=i.machine_id
                 WHERE i.deployment_id=? ORDER BY i.ordinal",
                &[id],
                instance,
            )?;
            entry.config.validate(name)?;
            Ok(entry)
        })
    }

    pub fn save(&self, config: &Cluster) -> Result<()> {
        config.validate(&config.name)?;
        self.write(|db| db.save(config))
    }

    pub fn overrides(&self, config: &Cluster, instance: &Instance) -> Result<()> {
        crate::flags::validate_values(instance.role, &instance.overrides, true)?;
        self.write(|db| {
            let n = db.exec(
                "UPDATE clusters SET revision=revision+1
                WHERE deployment_id=? AND revision=? AND phase='installed'",
                &[&config.deployment_id, &config.revision],
            )?;
            if n != 1 {
                return Err(changed());
            }
            let n = db.exec(
                "UPDATE instances SET overrides_json=? WHERE deployment_id=? AND instance_id=?",
                &[
                    &serde_json::to_string(&instance.overrides)?,
                    &config.deployment_id,
                    &instance.id,
                ],
            )?;
            if n != 1 {
                return Err(changed());
            }
            Ok(())
        })
    }

    pub fn pin(&self, config: &Cluster, release: &Release) -> Result<()> {
        self.write(|db| {
            let n = db.exec(
                "UPDATE clusters SET phase='pinned', pinned_version=?, management_api=?
                WHERE deployment_id=? AND revision=? AND phase='draft'",
                &[
                    &release.version,
                    &(release.management_api as i32),
                    &config.deployment_id,
                    &config.revision,
                ],
            )?;
            if n != 1 {
                return Err(changed());
            }
            Ok(())
        })
    }

    pub fn transition(&self, config: &Cluster, phase: Phase) -> Result<()> {
        self.write(|db| db.transition(config, phase))
    }

    pub fn remove(&self, config: &Cluster) -> Result<()> {
        self.write(|db| {
            if db.exec(
                "DELETE FROM clusters WHERE deployment_id=? AND revision=? AND phase='deleting'",
                &[&config.deployment_id, &config.revision],
            )? != 1
            {
                return Err(changed());
            }
            Ok(())
        })
    }
}

impl Db {
    pub(super) fn transition(&mut self, config: &Cluster, phase: Phase) -> Result<()> {
        let sql = match phase {
            Phase::Installed => {
                "UPDATE clusters SET phase='installed' WHERE deployment_id=? AND revision=? AND phase='pinned'"
            }
            Phase::Deleting => {
                "UPDATE clusters SET phase='deleting' WHERE deployment_id=? AND revision=?"
            }
            _ => return Err(invalid()),
        };
        if self.exec(sql, &[&config.deployment_id, &config.revision])? != 1 {
            return Err(changed());
        }
        Ok(())
    }

    pub(super) fn save(&mut self, config: &Cluster) -> Result<()> {
        let id = &config.deployment_id;
        let package = config.package.as_ref().map(|p| p.id.as_str());
        let tracing = i32::from(config.tracing);
        let template = serde_json::to_string(&config.template_flags)?;
        let flags = serde_json::to_string(&config.flags)?;
        if config.revision == 1 {
            self.exec(
                "INSERT INTO clusters (deployment_id, cluster_id, name, revision, created_ms,
                        phase, tracing, package_sha256, template_flags_json, flags_json, observed_json)
                     VALUES (?, ?, ?, 1, ?, 'draft', ?, ?, ?, ?, '{}')",
                &[
                    id,
                    &i64::from(config.cluster_id),
                    &config.name,
                    &((config.created_at * 1000) as i64),
                    &tracing,
                    &package,
                    &template,
                    &flags,
                ],
            )?;
        } else {
            let n = self.exec(
                "UPDATE clusters SET revision=revision+1, tracing=?, package_sha256=?,
                        template_flags_json=?, flags_json=?
                     WHERE deployment_id=? AND revision=? AND phase IN ('draft','installed')",
                &[
                    &tracing,
                    &package,
                    &template,
                    &flags,
                    id,
                    &(config.revision - 1),
                ],
            )?;
            if n != 1 {
                return Err(changed());
            }
            // Cascades to instances. Rebuild the ordered layout and all
            // reservations in this transaction, including on a port swap.
            self.exec("DELETE FROM cluster_machines WHERE deployment_id=?", &[id])?;
        }
        self.layout(config)
    }

    fn layout(&mut self, config: &Cluster) -> Result<()> {
        let id = &config.deployment_id;
        for (index, node) in config.machines.iter().enumerate() {
            let machine = node.machine;
            let port = machine.pctl_port.map(i32::from).unwrap_or_default();
            let n = self.exec(
                "INSERT INTO cluster_machines (deployment_id, machine_id, ordinal)
                 SELECT ?, machine_id, ? FROM machines
                 WHERE machine_id=? AND host=? AND COALESCE(pctl_port,0)=?",
                &[
                    id,
                    &(index as i32),
                    &node.machine_id,
                    &machine.host.to_string(),
                    &port,
                ],
            )?;
            if n != 1 {
                return Err(changed());
            }
        }
        for (index, i) in config.instances.iter().enumerate() {
            self.exec(
                "INSERT INTO instances (deployment_id, instance_id, ordinal, role_name,
                        machine_id, port, overrides_json)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
                &[
                    id,
                    &i.id,
                    &(index as i32),
                    &i.role.binary(),
                    &config.machines[i.machine].machine_id,
                    &i32::from(i.port),
                    &serde_json::to_string(&i.overrides)?,
                ],
            )?;
        }
        Ok(())
    }
}
