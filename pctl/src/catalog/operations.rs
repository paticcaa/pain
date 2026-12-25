//! Each call commits one boundary of a lifecycle operation. The caller holds
//! the deployment lock across boundaries, including during remote work.
use super::{
    Catalog,
    clusters::changed,
    sql::{Db, Row},
};
use crate::daemon::validate_id;
use crate::error::{Error, Result};
use crate::lifecycle::Action;
use crate::model::{Cluster, OperationDetail, OperationSummary, TimedStep, now_ms};
use crate::process::{STARTUP_BYTES, STARTUP_LINES, text_tail};
use crate::store::{Entry, Phase, new_id};
use serde_json::{Value, json};

const SUMMARY: &str = "operation_id, revision, action, instance_id, status,
                        started_ms, finished_ms, error_code, error";

fn summary(row: &Row) -> Result<OperationSummary> {
    Ok(OperationSummary {
        operation_id: row.get("operation_id")?,
        revision: row.get("revision")?,
        action: row.get("action")?,
        instance: row.get("instance_id")?,
        status: row.get("status")?,
        started_at_ms: row.get::<i64>("started_ms")? as u64,
        finished_at_ms: row.get::<Option<i64>>("finished_ms")?.map(|t| t as u64),
        error_code: row.get("error_code")?,
        error: row.get("error")?,
    })
}

fn cursor(deployment: &str, value: &str) -> Result<(i64, String)> {
    let invalid = || Error::Invalid("Invalid operation cursor for this deployment".into());
    let mut parts = value.splitn(3, '.');
    if parts.next() != Some(deployment) {
        return Err(invalid());
    }
    let time = parts
        .next()
        .and_then(|s| s.parse().ok())
        .filter(|&t| t >= 0)
        .ok_or_else(invalid)?;
    let id = parts.next().ok_or_else(invalid)?;
    validate_id(id).map_err(|_| invalid())?;
    Ok((time, id.to_owned()))
}

fn updated(count: u64) -> Result<()> {
    if count != 1 {
        return Err(changed());
    }
    Ok(())
}

impl Catalog {
    pub fn begin(&self, config: &Cluster, action: Action, target: Option<&str>) -> Result<String> {
        let id = new_id()?;
        self.write(|db| {
            if action == Action::Scale {
                db.save(config)?;
            }
            updated(db.exec(
                "INSERT INTO operations (operation_id, deployment_id, revision, action, instance_id,
                                         status, started_ms)
                 SELECT ?, deployment_id, revision, ?, ?, 'running', ? FROM clusters
                 WHERE deployment_id=? AND revision=? AND phase <> 'deleting'",
                &[&id, &action.name(), &target, &(now_ms() as i64), &config.deployment_id, &config.revision],
            )?)
        })?;
        Ok(id)
    }

    pub fn start_step(&self, id: &str, no: i32, kind: &str, instance: Option<&str>) -> Result<()> {
        self.write(|db| updated(db.exec(
            "INSERT INTO operation_steps (operation_id, step_no, kind, instance_id, status, started_ms)
             SELECT operation_id, ?, ?, ?, 'running', ? FROM operations
             WHERE operation_id=? AND status='running'",
            &[&no, &kind, &instance, &(now_ms() as i64), &id],
        )?))
    }

    pub fn end_step(&self, id: &str, no: i32, failure: Option<&Error>) -> Result<()> {
        let end = now_ms() as i64;
        let status = if failure.is_some() {
            "failed"
        } else {
            "succeeded"
        };
        // PostgreSQL text cannot store a NUL, even in a remote diagnostic.
        let reason = failure.map(|e| e.to_string().replace('\0', "�"));
        let output = match failure {
            Some(Error::Startup { output, .. }) => Some(text_tail(
                &output.replace('\0', "�"),
                STARTUP_LINES,
                STARTUP_BYTES,
            )),
            _ => None,
        };
        self.write(|db| {
            updated(db.exec(
                "UPDATE operation_steps SET status=?, finished_ms=?, error=?
                 WHERE operation_id=? AND step_no=? AND status='running'",
                &[&status, &end, &reason, &id, &no],
            )?)?;
            if let Some(error) = failure {
                updated(db.exec(
                    "UPDATE operations SET status='failed', finished_ms=?, error_code=?, error=?, output_tail=?
                     WHERE operation_id=? AND status='running'",
                    &[&end, &error.code(), &reason, &output, &id],
                )?)?;
            }
            Ok(())
        })
    }

    pub fn complete(&self, id: &str, install: Option<&Cluster>) -> Result<()> {
        self.write(|db| {
            if let Some(config) = install {
                db.transition(config, Phase::Installed)?;
            }
            updated(db.exec(
                "UPDATE operations SET status='succeeded', finished_ms=?
                 WHERE operation_id=? AND status='running'",
                &[&(now_ms() as i64), &id],
            )?)
        })
    }

    // Never use elapsed time to decide whether an owner has died. Only a
    // holder of the deployment lock can retire an unfinished operation.
    pub fn interrupt(&self, deployment: &str) -> Result<Option<String>> {
        self.write(|db| {
            let Some(id) = db.one(
                "SELECT operation_id FROM operations WHERE deployment_id=? AND status='running'",
                &[&deployment], |row| row.get::<String>("operation_id"),
            )? else { return Ok(None) };
            let end = now_ms() as i64;
            let reason = "Previous operation interrupted";
            db.exec(
                "UPDATE operation_steps SET status='interrupted', finished_ms=?, error=?
                 WHERE operation_id=? AND status='running'",
                &[&end, &reason, &id],
            )?;
            updated(db.exec(
                "UPDATE operations SET status='interrupted', finished_ms=?, error_code='interrupted', error=?
                 WHERE operation_id=? AND status='running'",
                &[&end, &reason, &id],
            )?)?;
            Ok(Some(id))
        })
    }

    pub fn operations(&self, deployment: &str, limit: usize, after: Option<&str>) -> Result<Value> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid("Operation limit must be 1..100".into()));
        }
        let (time, id) = after
            .map(|s| cursor(deployment, s))
            .transpose()?
            .unwrap_or((i64::MAX, String::new()));
        self.read(|db| {
            let mut rows = db.query(
                &format!(
                    "SELECT {SUMMARY} FROM operations
                         WHERE deployment_id=? AND (started_ms, operation_id) < (?, ?)
                         ORDER BY started_ms DESC, operation_id DESC LIMIT ?"
                ),
                &[&deployment, &time, &id, &(limit as i64 + 1)],
                |row| summary(&row),
            )?;
            let next = if rows.len() > limit {
                rows.pop();
                let last = &rows[limit - 1];
                Some(format!(
                    "{deployment}.{}.{}",
                    last.started_at_ms, last.operation_id
                ))
            } else {
                None
            };
            Ok(json!({"operations": rows, "next_cursor": next}))
        })
    }

    pub fn operation(&self, deployment: &str, id: &str) -> Result<OperationDetail> {
        validate_id(id)?;
        self.read(|db| {
            let op = db
                .one(
                    &format!(
                        "SELECT {SUMMARY}, output_tail FROM operations
                         WHERE deployment_id=? AND operation_id=?"
                    ),
                    &[&deployment, &id],
                    detail,
                )?
                .ok_or_else(|| Error::NotFound(format!("Unknown operation: {id}")))?;
            db.steps(op)
        })
    }

    pub fn latest(&self, entry: &Entry) -> Result<Option<OperationSummary>> {
        self.read(|db| {
            // Editing a draft clears the preview, but keeps prior attempts in
            // history. Stopping a partial deployment preserves the launch error.
            db.one(
                &format!(
                    "SELECT {SUMMARY} FROM operations
                         WHERE deployment_id=? AND
                           (?=1 OR (revision=? AND NOT (action='stop' AND status='succeeded')))
                         ORDER BY started_ms DESC, operation_id DESC LIMIT 1"
                ),
                &[
                    &entry.config.deployment_id,
                    &i32::from(entry.phase == Phase::Installed),
                    &entry.config.revision,
                ],
                |row| summary(&row),
            )
        })
    }
}

fn detail(row: Row) -> Result<OperationDetail> {
    Ok(OperationDetail {
        summary: summary(&row)?,
        output: row.get("output_tail")?,
        steps: vec![],
    })
}

impl Db {
    fn steps(&mut self, mut op: OperationDetail) -> Result<OperationDetail> {
        op.steps = self.query(
            "SELECT step_no, kind, instance_id, status, started_ms, finished_ms, error
             FROM operation_steps WHERE operation_id=? ORDER BY step_no",
            &[&op.summary.operation_id],
            |row| {
                Ok(TimedStep {
                    step_no: row.get("step_no")?,
                    kind: row.get("kind")?,
                    instance: row.get("instance_id")?,
                    status: row.get("status")?,
                    started_at_ms: row.get::<i64>("started_ms")? as u64,
                    finished_at_ms: row.get::<Option<i64>>("finished_ms")?.map(|t| t as u64),
                    error: row.get("error")?,
                })
            },
        )?;
        Ok(op)
    }
}
