use super::{Catalog, invalid, sql::Row};
use crate::daemon::validate_id;
use crate::error::{Error, Result};
use crate::model::{Machine, Node, now_ms};
use std::collections::HashMap;
use std::net::SocketAddrV4;

pub(super) fn node(r: Row) -> Result<Node> {
    let machine_id: String = r.get("machine_id")?;
    validate_id(&machine_id)?;
    Ok(Node {
        machine_id,
        machine: Machine {
            host: r.get::<String>("host")?.parse().map_err(|_| invalid())?,
            pctl_port: r
                .get::<Option<i32>>("pctl_port")?
                .map(u16::try_from)
                .transpose()
                .map_err(|_| invalid())?,
        },
    })
}

impl Catalog {
    pub fn machines(&self) -> Result<HashMap<String, Machine>> {
        self.read(|db| {
            Ok(db
                .query(
                    "SELECT machine_id, host, pctl_port FROM machines",
                    &[],
                    node,
                )?
                .into_iter()
                .map(|n| (n.machine_id, n.machine))
                .collect())
        })
    }

    pub fn has_local(&self) -> Result<bool> {
        self.read(|db| {
            Ok(db
                .one(
                    "SELECT machine_id FROM machines WHERE pctl_port IS NULL LIMIT 1",
                    &[],
                    |_| Ok(()),
                )?
                .is_some())
        })
    }

    // The management row is locked by write(). Concurrent preparations of
    // different addresses must still agree on exactly one binding per ID.
    pub fn register(&self, id: &str, machine: Machine) -> Result<()> {
        validate_id(id)?;
        let host = machine.host.to_string();
        let port = machine.pctl_port.map(i32::from);
        self.write(|db| {
            let ms = now_ms() as i64;
            let saved = db.one(
                "SELECT machine_id, host, pctl_port FROM machines WHERE machine_id=? OR host=?",
                &[&id, &host],
                node,
            )?;
            if let Some(old) = saved {
                if old.machine_id != id || old.machine != machine {
                    return Err(Error::Conflict(format!(
                        "Machine registration conflicts with {}",
                        old.machine.host
                    ))
                    .on_machine(host, "registered"));
                }
                db.exec(
                    "UPDATE machines SET prepared_ms=? WHERE machine_id=?",
                    &[&ms, &id],
                )?;
            } else {
                db.exec(
                    "INSERT INTO machines (machine_id, host, pctl_port, prepared_ms)
                     VALUES (?, ?, ?, ?)",
                    &[&id, &host, &port, &ms],
                )?;
            }
            Ok(())
        })
    }

    pub fn ports(&self, except: Option<&str>) -> Result<Vec<SocketAddrV4>> {
        self.read(|db| {
            db.query(
                "SELECT m.host, i.port FROM instances i JOIN machines m ON m.machine_id=i.machine_id
                 WHERE i.deployment_id<>?",
                &[&except.unwrap_or_default()],
                |r| {
                    let host = r.get::<String>("host")?.parse().map_err(|_| invalid())?;
                    let port = r.get::<i32>("port")?.try_into().map_err(|_| invalid())?;
                    Ok(SocketAddrV4::new(host, port))
                },
            )
        })
    }
}
