//! Event numbers are allocated by updating the deployment row. Its write
//! lock lasts until commit, so readers never checkpoint past an earlier batch.
use super::{
    Access, Catalog, Settings, machines,
    sql::{Bind, Db, Row},
};
use crate::error::{Error, Result};
use crate::events::{Event, Query};
use crate::model::{Node, now_ms};
use serde_json::{Value, json};

impl Catalog {
    // A daemon can host Yama for several deployments. Drain its queue once,
    // even while a deployment is pinned and not yet fully installed.
    pub fn event_sources(&self) -> Result<Vec<Node>> {
        self.read(|db| {
            db.query(
                "SELECT DISTINCT m.machine_id, m.host, m.pctl_port FROM instances i
                 JOIN machines m ON i.machine_id=m.machine_id
                 JOIN clusters c ON i.deployment_id=c.deployment_id
                 WHERE i.role_name='yama' AND c.phase IN ('pinned', 'installed')",
                &[],
                machines::node,
            )
        })
    }

    // Do not take a write lock on idle catalogs just to advance a clock.
    // Every expired deployment gets at most one short delete per sweep.
    pub fn expire_events(&self, now: i64) -> Result<()> {
        let cutoff = (now - Settings::load(&self.home)?.retention_ms()?).max(0);
        let expired = self.read(|db| {
            db.query(
                "SELECT deployment_id, events_from_ms FROM clusters c WHERE c.phase <> 'deleting'
                 AND EXISTS (SELECT 1 FROM events e WHERE e.deployment_id=c.deployment_id
                    AND e.received_ms < CASE WHEN c.events_from_ms>? THEN c.events_from_ms ELSE ? END)",
                &[&cutoff, &cutoff],
                |row| Ok((row.get::<String>("deployment_id")?, row.get::<i64>("events_from_ms")?)),
            )
        })?;
        for (deployment, previous) in expired {
            self.transaction(Access::Events, |db| {
                if previous < cutoff {
                    db.exec(
                        "UPDATE clusters SET events_from_ms=? WHERE deployment_id=? AND events_from_ms<?",
                        &[&cutoff, &deployment, &cutoff],
                    )?;
                }
                db.prune(&deployment, previous.max(cutoff))
            })?;
        }
        Ok(())
    }

    pub fn observed(&self, deployment: &str) -> Result<String> {
        self.read(|db| {
            db.one(
                "SELECT observed_json FROM clusters WHERE deployment_id=?",
                &[&deployment],
                |r| r.get("observed_json"),
            )?
            .ok_or_else(|| Error::NotFound("Deployment no longer exists".into()))
        })
    }

    pub fn append_events(
        &self,
        deployment: &str,
        batch: &[Event<'_>],
        observation: Option<(&str, &str)>,
    ) -> Result<()> {
        let retention = Settings::load(&self.home)?.retention_ms()?;
        self.transaction(Access::Events, |db| {
            // Another CLI or Rinne poll may have consumed the same transition.
            if let Some((old, new)) = observation
                && db.exec(
                    "UPDATE clusters SET observed_json=? WHERE deployment_id=?
                     AND observed_json=? AND phase='installed'",
                    &[&new, &deployment, &old],
                )? == 0
            {
                return Ok(());
            }
            db.append(deployment, batch, now_ms() as i64, retention)
        })
    }

    pub fn events(&self, name: &str, query: Query) -> Result<Value> {
        let retention = Settings::load(&self.home)?.retention_ms()?;
        self.read(|db| db.events(name, query, now_ms() as i64, retention))
    }
}

fn event(row: Row) -> Result<(i64, Value)> {
    let id: i64 = row.get("event_id")?;
    let mut data = json!({
        "id": id.to_string(),
        "time_ms": row.get::<i64>("time_ms")?,
        "received_ms": row.get::<i64>("received_ms")?,
        "level": row.get::<String>("level")?,
        "kind": row.get::<String>("kind")?,
        "source": row.get::<String>("source")?,
        "attributes": row.json::<Value>("attributes_json")?,
    });
    for key in [
        "instance",
        "object",
        "operation_id",
        "trace_id",
        "span_id",
        "error",
    ] {
        if let Some(value) = row.get::<Option<String>>(key)? {
            data[key] = Value::String(value);
        }
    }
    Ok((id, data))
}

impl Db {
    pub(super) fn append(
        &mut self,
        deployment: &str,
        batch: &[Event<'_>],
        now: i64,
        retention: i64,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let count = batch.len() as i64;
        let cutoff = (now - retention).max(0);
        if self.exec(
            "UPDATE clusters SET last_event_id=last_event_id+?,
                 events_from_ms=CASE WHEN events_from_ms<? THEN ? ELSE events_from_ms END
             WHERE deployment_id=? AND phase <> 'deleting'",
            &[&count, &cutoff, &cutoff, &deployment],
        )? == 0
        {
            return Ok(());
        }
        let (last, floor) = self
            .one(
                "SELECT last_event_id, events_from_ms FROM clusters WHERE deployment_id=?",
                &[&deployment],
                |r| {
                    Ok((
                        r.get::<i64>("last_event_id")?,
                        r.get::<i64>("events_from_ms")?,
                    ))
                },
            )?
            .ok_or_else(super::invalid)?;
        let rows = (last - count + 1..=last)
            .zip(batch)
            .map(|(id, e)| (id, e.attributes.to_string()))
            .collect::<Vec<_>>();
        let mut args = Vec::with_capacity(14 * batch.len());
        for ((id, attrs), e) in rows.iter().zip(batch) {
            let fields: [&dyn Bind; 14] = [
                &deployment,
                id,
                &now,
                &e.time_ms,
                &e.level,
                &e.kind,
                &e.source,
                &e.instance,
                &e.object,
                &e.operation_id,
                &e.trace_id,
                &e.span_id,
                attrs,
                &e.error,
            ];
            args.extend(fields);
        }
        let values = vec!["(?,?,?,?,?,?,?,?,?,?,?,?,?,?)"; batch.len()].join(",");
        self.exec(
            &format!("INSERT INTO events (deployment_id,event_id,received_ms,time_ms,level,kind,source,
                    instance_id,object,operation_id,trace_id,span_id,attributes_json,error) VALUES {values}"),
            &args,
        )?;
        self.prune(deployment, floor)
    }

    // Bound the work per transaction. A derived table with LIMIT also
    // lets MySQL materialize the selected keys before deleting them.
    fn prune(&mut self, deployment: &str, floor: i64) -> Result<()> {
        self.exec(
            "DELETE FROM events WHERE deployment_id=? AND event_id IN (
                SELECT event_id FROM (
                    SELECT event_id FROM events WHERE deployment_id=? AND received_ms<?
                    ORDER BY received_ms,event_id LIMIT 256
                ) AS expired
             )",
            &[&deployment, &deployment, &floor],
        )?;
        Ok(())
    }

    pub(super) fn events(
        &mut self,
        name: &str,
        query: Query,
        now: i64,
        retention: i64,
    ) -> Result<Value> {
        let (deployment, last, floor) = self
            .one(
                "SELECT deployment_id,last_event_id,events_from_ms FROM clusters WHERE name=?",
                &[&name],
                |r| {
                    Ok((
                        r.get::<String>("deployment_id")?,
                        r.get::<i64>("last_event_id")?,
                        r.get::<i64>("events_from_ms")?,
                    ))
                },
            )?
            .ok_or_else(|| Error::NotFound(format!("Unknown cluster: {name}")))?;
        let window = query.window(&deployment, now, floor.max(now - retention), last)?;
        let mut sql = String::from(
            "SELECT event_id,received_ms,time_ms,level,kind,source,instance_id AS instance,
                    object,operation_id,trace_id,span_id,attributes_json,error
             FROM events WHERE deployment_id=? AND received_ms>=? AND event_id>? AND event_id<=?",
        );
        let mut args: Vec<&dyn Bind> =
            vec![&deployment, &window.from_ms, &window.after, &window.through];
        if let Some(until) = &window.until_ms {
            sql.push_str(" AND received_ms<?");
            args.push(until);
        }
        if let Some(before) = &window.before {
            sql.push_str(" AND event_id<?");
            args.push(before);
        }
        let f = &window.filters;
        for (column, filter) in [
            ("level", &f.level),
            ("source", &f.source),
            ("kind", &f.kind),
            ("instance_id", &f.instance),
            ("object", &f.object),
        ] {
            if let Some(value) = filter {
                sql.push_str(&format!(" AND {column}=?"));
                args.push(value);
            }
        }
        let limit = window.limit + 1;
        sql.push_str(" ORDER BY event_id DESC LIMIT ?");
        args.push(&limit);
        let rows = self.query(&sql, &args, event)?;
        window.page(rows)
    }
}
