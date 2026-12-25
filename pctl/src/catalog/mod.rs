//! One manager owns a catalog. CLI and Rinne share the schema and use short
//! transactions. No network probes, file transfers or process waits belong here.
mod clusters;
mod events;
mod machines;
mod operations;
mod resources;
mod sql;
#[cfg(test)]
mod tests;

use crate::daemon;
use crate::error::{Error, Result};
use crate::store::{new_id, write_json};
use serde::Deserialize;
use sql::Db;
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const SCHEMA: i32 = 3;
const SQLITE: &str = "pctl.sqlite3";

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    database: Option<Database>,
    events: Option<EventSettings>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Database {
    url_file: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EventSettings {
    retention_days: i64,
}

impl Settings {
    fn load(home: &Path) -> Result<Self> {
        let path = home.join("pctl.toml");
        if !path.try_exists()? && !path.is_symlink() {
            return Ok(Self::default());
        }
        // Never include the TOML source or driver error in diagnostics.
        toml::from_str(&fs::read_to_string(path)?).map_err(|_| {
            Error::Invalid(
                "Check [database] url_file and [events] retention_days in pctl.toml".into(),
            )
        })
    }

    fn retention_ms(&self) -> Result<i64> {
        let days = self.events.as_ref().map_or(7, |e| e.retention_days);
        days.checked_mul(86_400_000)
            .filter(|&ms| ms > 0)
            .ok_or_else(|| Error::Invalid("Expected a positive retention_days in pctl.toml".into()))
    }
}

fn url(home: &Path, database: Database) -> Result<String> {
    let file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(home.join(database.url_file))?;
    let meta = file.metadata()?;
    if !meta.is_file()
        || meta.mode() & 0o7777 != 0o600
        || meta.uid() != fs::metadata("/proc/self")?.uid()
    {
        return Err(Error::Invalid(
            "Database URL file must be owned by the management account with mode 0600".into(),
        ));
    }
    let mut value = String::new();
    file.take(8193).read_to_string(&mut value)?;
    if value.len() > 8192 || value.lines().count() != 1 {
        return Err(Error::Invalid("Expected one database URL".into()));
    }
    Ok(value.trim().to_owned())
}

fn invalid() -> Error {
    Error::Conflict("Missing, incompatible or mismatched catalog. Restore the original database and catalog-id.json.".into())
}

fn fresh(home: &Path) -> Result<bool> {
    if home.join("catalog-id.json").try_exists()? {
        return Ok(false);
    }
    for file in [
        SQLITE,
        "pctl.sqlite3-wal",
        "pctl.sqlite3-shm",
        "templates.json",
        "cluster-sequence.json",
        "nodes",
        "daemon/settings.json",
    ] {
        if home.join(file).try_exists()? {
            return Err(invalid());
        }
    }
    for dir in ["clusters", "packages", "machines"] {
        let path = home.join(dir);
        if path.try_exists()? && fs::read_dir(path)?.next().is_some() {
            return Err(invalid());
        }
    }
    Ok(true)
}

impl Db {
    fn initialize(&mut self, manager: &str) -> Result<()> {
        let (tables, collation, suffix) = match self {
            Self::Sqlite(..) => (
                "SELECT name FROM sqlite_master WHERE type='table'",
                "BINARY",
                "",
            ),
            Self::Mysql(_) => (
                "SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE()",
                "utf8mb4_bin",
                " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
            ),
            Self::Postgres(_) => (
                "SELECT table_name FROM information_schema.tables WHERE table_schema=current_schema()",
                "\"C\"",
                "",
            ),
        };
        if self.one(tables, &[], |_| Ok(()))?.is_some() {
            return Err(invalid());
        }
        for ddl in include_str!("schema.sql").split_terminator(';') {
            if !ddl.trim().is_empty() {
                let suffix = if ddl.trim_start().starts_with("CREATE TABLE") {
                    suffix
                } else {
                    ""
                };
                self.batch(&(ddl.replace("binary_name", collation) + suffix))?;
            }
        }
        // MySQL DDL commits implicitly. Publish the identity last and never
        // resume a partial initialization with an empty sequence.
        self.exec(
            "INSERT INTO catalog (slot, catalog_id, schema_version, last_cluster_id)
             VALUES (1, ?, ?, 0)",
            &[&manager, &SCHEMA],
        )?;
        Ok(())
    }

    fn open(home: &Path) -> Result<Self> {
        let guard = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(home.join("catalog.lock"))?;
        guard.lock()?;
        daemon::check_catalog(home)?;
        let new = fresh(home)?;
        let path = home.join(SQLITE);
        let settings = Settings::load(home)?;
        settings.retention_ms()?;
        let mut db = if let Some(database) = settings.database {
            Self::remote(&url(home, database)?)?
        } else {
            if new {
                File::options()
                    .create_new(true)
                    .write(true)
                    .mode(0o600)
                    .open(&path)?;
            } else if !path.try_exists()? {
                return Err(invalid());
            }
            Self::local(&path, new)?
        };
        if new {
            let id = new_id()?;
            db.initialize(&id)?;
            write_json(&home.join("catalog-id.json"), &id)?;
            File::open(home)?.sync_all()?;
        } else {
            // Reject a partial restore before even an unrelated write can
            // succeed. No rows are read and none of the schema is repaired.
            db.batch(
                "SELECT c.last_cluster_id, m.prepared_ms, t.roles_json, p.management_api,
                        d.revision, d.last_event_id, d.events_from_ms, d.observed_json,
                        cm.ordinal, i.overrides_json, o.output_tail, s.step_no, e.received_ms
                 FROM catalog c, machines m, templates t, packages p,
                      clusters d, cluster_machines cm, instances i,
                      operations o, operation_steps s, events e WHERE 1=0",
            )
            .map_err(|_| invalid())?;
        }
        Ok(db)
    }

    fn verify(&mut self, manager: &str, write: bool) -> Result<()> {
        let query = "SELECT catalog_id, schema_version FROM catalog WHERE slot=1";
        let sql = if write && !matches!(self, Self::Sqlite(..)) {
            format!("{query} FOR UPDATE")
        } else {
            query.to_owned()
        };
        let identity = self.one(&sql, &[], |row| {
            Ok((
                row.get::<String>("catalog_id")?,
                row.get::<i32>("schema_version")?,
            ))
        })?;
        if !matches!(identity, Some((id, SCHEMA)) if id == manager) {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Access {
    Read,
    Write,
    // Event writers serialize on their deployment, not the catalog counter.
    Events,
}

// Created lazily: a remote pctl-daemon must not open a management database.
// One connection per Store serializes local writes without holding a database
// transaction during a management operation.
pub(crate) struct Catalog {
    home: PathBuf,
    connection: Mutex<Option<Db>>,
}

impl Catalog {
    pub fn new(home: &Path) -> Self {
        Self {
            home: home.to_owned(),
            connection: Mutex::new(None),
        }
    }

    fn transaction<T>(&self, access: Access, run: impl FnOnce(&mut Db) -> Result<T>) -> Result<T> {
        let mut slot = self.connection.lock().map_err(|_| invalid())?;
        let mut db = match slot.take() {
            Some(db) => db,
            None => Db::open(&self.home)?,
        };
        db.verify_file(&self.home.join(SQLITE))?;
        let manager = daemon::manager_id(&self.home)?;
        db.begin(access)?;
        let result = db
            .verify(&manager, access == Access::Write)
            .and_then(|_| run(&mut db));
        if result.is_ok() {
            db.batch("COMMIT")?;
            *slot = Some(db);
        } else if db.batch("ROLLBACK").is_ok() {
            *slot = Some(db);
        }
        result
    }

    fn read<T>(&self, run: impl FnOnce(&mut Db) -> Result<T>) -> Result<T> {
        self.transaction(Access::Read, run)
    }

    fn write<T>(&self, run: impl FnOnce(&mut Db) -> Result<T>) -> Result<T> {
        self.transaction(Access::Write, run)
    }

    pub fn manager(&self) -> Result<String> {
        self.read(|_| daemon::manager_id(&self.home))
    }
}
