//! Driver-specific code. Catalog SQL binds text, i32, i64 and nullable values.
use super::Access;
use crate::error::{Error, Result};
use mysql::prelude::{FromValue, Queryable};
use postgres::types::{FromSql, ToSql};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::Duration;

const SQLITE_WAIT: Duration = Duration::from_secs(5);

pub(super) trait Bind: rusqlite::ToSql + ToSql + Sync {
    fn mysql(&self) -> mysql::Value;
}

impl<T: rusqlite::ToSql + ToSql + Sync + Clone + Into<mysql::Value>> Bind for T {
    fn mysql(&self) -> mysql::Value {
        self.clone().into()
    }
}

pub(super) enum Row<'a> {
    Sqlite(&'a rusqlite::Row<'a>),
    Mysql(mysql::Row),
    Postgres(postgres::Row),
}

impl Row<'_> {
    pub fn json<T: serde::de::DeserializeOwned>(&self, field: &str) -> Result<T> {
        Ok(serde_json::from_str(&self.get::<String>(field)?)?)
    }

    pub fn get<T>(&self, field: &str) -> Result<T>
    where
        T: rusqlite::types::FromSql + FromValue + for<'a> FromSql<'a>,
    {
        match self {
            Self::Sqlite(r) => r.get(field).ok(),
            Self::Mysql(r) => r.get_opt(field).and_then(|v| v.ok()),
            Self::Postgres(r) => r.try_get(field).ok(),
        }
        .ok_or_else(|| Error::Failed(format!("Invalid catalog field: {field}")))
    }
}

// Never propagate connection strings, driver diagnostics or bound values to the API.
fn failure(engine: &str) -> Error {
    Error::Failed(format!(
        "Cannot access the {engine} catalog. Check the database, schema and permissions."
    ))
}

fn conflict() -> Error {
    Error::Conflict("Catalog constraint or concurrent update conflict".into())
}

fn sqlite(e: rusqlite::Error) -> Error {
    use rusqlite::ErrorCode::*;
    match e.sqlite_error_code() {
        Some(ConstraintViolation | DatabaseBusy | DatabaseLocked) => conflict(),
        _ => failure("SQLite"),
    }
}

fn postgres(e: postgres::Error) -> Error {
    match e.code() {
        Some(code) if code.code().starts_with("23") || code.code().starts_with("40") => conflict(),
        _ => failure("PostgreSQL"),
    }
}

fn mysql(e: mysql::Error) -> Error {
    match e {
        mysql::Error::MySqlError(ref err)
            if matches!(err.code, 1062 | 1205 | 1213 | 1451 | 1452 | 3819) =>
        {
            conflict()
        }
        _ => failure("MySQL"),
    }
}

// All statements are constants. '?' occurs only as a parameter marker.
fn numbered(sql: &str) -> String {
    let mut parts = sql.split('?');
    let mut sql = parts.next().unwrap().to_owned();
    for (index, part) in parts.enumerate() {
        sql.push('$');
        sql.push_str(&(index + 1).to_string());
        sql.push_str(part);
    }
    sql
}

fn sqlite_params<'a>(args: &'a [&dyn Bind]) -> impl rusqlite::Params + 'a {
    rusqlite::params_from_iter(args.iter().map(|&v| v as &dyn rusqlite::ToSql))
}

fn mysql_params(args: &[&dyn Bind]) -> Vec<mysql::Value> {
    args.iter().map(|v| v.mysql()).collect()
}

fn postgres_params<'a>(args: &[&'a dyn Bind]) -> Vec<&'a (dyn ToSql + Sync)> {
    args.iter().map(|&v| v as &(dyn ToSql + Sync)).collect()
}

pub(super) enum Db {
    Sqlite(rusqlite::Connection, fs::Metadata),
    Mysql(mysql::Conn),
    Postgres(postgres::Client),
}

impl Db {
    pub fn local(path: &Path, new: bool) -> Result<Self> {
        use rusqlite::OpenFlags as F;
        let file = fs::symlink_metadata(path)?;
        if !file.is_file() {
            return Err(Error::Invalid("Expected a regular SQLite file".into()));
        }
        let c = rusqlite::Connection::open_with_flags(
            path,
            F::SQLITE_OPEN_READ_WRITE | F::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(sqlite)?;
        c.busy_timeout(SQLITE_WAIT).map_err(sqlite)?;
        c.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")
            .map_err(sqlite)?;
        let mode = if new {
            "PRAGMA journal_mode = WAL"
        } else {
            "PRAGMA journal_mode"
        };
        let mode: String = c.query_row(mode, [], |row| row.get(0)).map_err(sqlite)?;
        if mode != "wal" {
            return Err(Error::Conflict(
                "Expected a SQLite catalog in WAL mode".into(),
            ));
        }
        Ok(Self::Sqlite(c, file))
    }

    pub fn verify_file(&self, path: &Path) -> Result<()> {
        if let Self::Sqlite(_, saved) = self {
            let current = fs::symlink_metadata(path)?;
            if current.dev() != saved.dev() || current.ino() != saved.ino() {
                return Err(Error::Conflict(
                    "SQLite catalog replaced. Reopen the original catalog.".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn remote(url: &str) -> Result<Self> {
        let timeout = Duration::from_secs(5);
        if url.starts_with("mysql://") {
            let opts = mysql::Opts::from_url(url).map_err(|_| failure("MySQL"))?;
            if opts.get_db_name().is_none_or(str::is_empty) {
                return Err(Error::Invalid("Specify a MySQL database".into()));
            }
            let options = mysql::OptsBuilder::from_opts(opts)
                .prefer_socket(false)
                .tcp_connect_timeout(Some(timeout))
                .read_timeout(Some(timeout))
                .write_timeout(Some(timeout));
            let mut c = mysql::Conn::new(options).map_err(mysql)?;
            c.query_drop("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
                .map_err(mysql)?;
            c.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .map_err(mysql)?;
            Ok(Self::Mysql(c))
        } else if url.starts_with("postgresql://") {
            let mut config: postgres::Config = url.parse().map_err(postgres)?;
            if config.get_dbname().is_none_or(str::is_empty) {
                return Err(Error::Invalid("Specify a PostgreSQL database".into()));
            }
            let tls = tokio_postgres_rustls::MakeRustlsConnect::with_webpki_roots();
            let mut c = config
                .connect_timeout(timeout)
                .tcp_user_timeout(Duration::from_secs(15))
                .connect(tls)
                .map_err(postgres)?;
            c.batch_execute("SET lock_timeout = '5s'; SET statement_timeout = '15s'")
                .map_err(postgres)?;
            Ok(Self::Postgres(c))
        } else {
            Err(Error::Invalid(
                "Expected a mysql:// or postgresql:// database URL".into(),
            ))
        }
    }

    pub(super) fn begin(&mut self, access: Access) -> Result<()> {
        match (self, access) {
            // Don't queue a best-effort event behind a long management write.
            (Self::Sqlite(c, _), Access::Events) => {
                c.busy_timeout(Duration::from_millis(250)).map_err(sqlite)?;
                c.execute_batch("BEGIN IMMEDIATE").map_err(sqlite)?;
                c.busy_timeout(SQLITE_WAIT).map_err(sqlite)
            }
            (db @ Self::Sqlite(..), Access::Write) => db.batch("BEGIN IMMEDIATE"),
            (db @ Self::Postgres(_), Access::Read) => {
                db.batch("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            }
            (db @ Self::Postgres(_), Access::Events) => {
                db.batch("BEGIN; SET LOCAL lock_timeout = '250ms'")
            }
            (db, _) => db.batch("BEGIN"),
        }
    }

    pub fn batch(&mut self, sql: &str) -> Result<()> {
        match self {
            Self::Sqlite(c, _) => c.execute_batch(sql).map_err(sqlite),
            Self::Mysql(c) => c.query_drop(sql).map_err(mysql),
            Self::Postgres(c) => c.batch_execute(sql).map_err(postgres),
        }
    }

    pub fn exec(&mut self, sql: &str, args: &[&dyn Bind]) -> Result<u64> {
        match self {
            Self::Sqlite(c, _) => c
                .execute(sql, sqlite_params(args))
                .map(|n| n as u64)
                .map_err(sqlite),
            Self::Mysql(c) => {
                c.exec_drop(sql, mysql_params(args)).map_err(mysql)?;
                Ok(c.affected_rows())
            }
            Self::Postgres(c) => c
                .execute(&numbered(sql), &postgres_params(args))
                .map_err(postgres),
        }
    }

    pub fn query<T>(
        &mut self,
        sql: &str,
        args: &[&dyn Bind],
        map: impl Fn(Row) -> Result<T>,
    ) -> Result<Vec<T>> {
        match self {
            Self::Sqlite(c, _) => {
                let mut stmt = c.prepare_cached(sql).map_err(sqlite)?;
                let mut rows = stmt.query(sqlite_params(args)).map_err(sqlite)?;
                let mut out = vec![];
                while let Some(row) = rows.next().map_err(sqlite)? {
                    out.push(map(Row::Sqlite(row))?);
                }
                Ok(out)
            }
            Self::Mysql(c) => c
                .exec::<mysql::Row, _, _>(sql, mysql_params(args))
                .map_err(mysql)?
                .into_iter()
                .map(|r| map(Row::Mysql(r)))
                .collect(),
            Self::Postgres(c) => c
                .query(&numbered(sql), &postgres_params(args))
                .map_err(postgres)?
                .into_iter()
                .map(|r| map(Row::Postgres(r)))
                .collect(),
        }
    }

    pub fn one<T>(
        &mut self,
        sql: &str,
        args: &[&dyn Bind],
        map: impl Fn(Row) -> Result<T>,
    ) -> Result<Option<T>> {
        Ok(self.query(sql, args, map)?.pop())
    }
}
