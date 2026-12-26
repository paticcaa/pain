//! A cursor continues a fixed (after, through] interval. A checkpoint starts
//! the next interval at the previous high water mark, even on an empty page.
use crate::daemon::validate_id;
use crate::error::{Error, Result};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use clap::Args;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Args, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Query {
    /// Inclusive receive time in Unix milliseconds, or an age such as 30m, 24h or 7d.
    #[arg(long)]
    pub since: Option<String>,
    /// Exclusive receive time in Unix milliseconds. Disables checkpoints.
    #[arg(long)]
    pub until: Option<i64>,
    /// Page size, 1..500 (default 100).
    #[arg(long)]
    pub limit: Option<i64>,
    /// Read the next page using next_cursor. Pass no other query options.
    #[arg(long)]
    pub cursor: Option<String>,
    /// Read new events after a checkpoint. Pass no other query options.
    #[arg(long)]
    pub after: Option<String>,
    #[command(flatten)]
    #[serde(flatten)]
    pub filters: Filters,
}

#[derive(Args, Default, Deserialize, Serialize, PartialEq)]
pub struct Filters {
    /// info, success, warning or error.
    #[arg(long)]
    pub level: Option<String>,
    /// Reporting component, e.g. pctl.
    #[arg(long)]
    pub source: Option<String>,
    /// Affected instance name.
    #[arg(long)]
    pub instance: Option<String>,
    /// Exact event kind.
    #[arg(long)]
    pub kind: Option<String>,
    /// Exact affected object.
    #[arg(long)]
    pub object: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Window {
    deployment: String,
    started_ms: i64,
    pub from_ms: i64,
    pub until_ms: Option<i64>,
    pub after: i64,
    pub through: i64,
    pub before: Option<i64>,
    pub limit: i64,
    pub filters: Filters,
    history_limited: bool,
}

fn since_ms(value: &str, now: i64) -> Result<i64> {
    let invalid = || {
        Error::Invalid("Expected --since in Unix ms or a duration such as 30m, 24h or 7d".into())
    };
    let (digits, scale) = match value.as_bytes().last() {
        Some(b'm') => (&value[..value.len() - 1], 60_000),
        Some(b'h') => (&value[..value.len() - 1], 3_600_000),
        Some(b'd') => (&value[..value.len() - 1], 86_400_000),
        _ => (value, 0),
    };
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let n = digits.parse::<i64>().map_err(|_| invalid())?;
    if scale == 0 {
        return Ok(n);
    }
    let duration = n
        .checked_mul(scale)
        .filter(|&n| n > 0)
        .ok_or_else(invalid)?;
    Ok((now - duration).max(0))
}

impl Query {
    pub(crate) fn window(
        mut self,
        deployment: &str,
        now: i64,
        floor: i64,
        last: i64,
    ) -> Result<Window> {
        let history = self.cursor.is_some();
        let mut w = if let Some(token) = self.cursor.take().or_else(|| self.after.take()) {
            if self != Self::default() {
                return Err(Error::Invalid(
                    "Pass only --cursor or --after to continue".into(),
                ));
            }
            let invalid = || Error::Invalid("Invalid event cursor or checkpoint".into());
            if token.len() > 8192 {
                return Err(invalid());
            }
            let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| invalid())?;
            let mut w: Window = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            validate_id(&w.deployment).map_err(|_| invalid())?;
            if w.before.is_some() != history
                || w.before.is_some_and(|id| id <= w.after || id > w.through)
                || w.until_ms.is_some_and(|to| !history || to < 0)
                || w.after < 0
                || w.through < w.after
                || w.started_ms < 0
                || w.from_ms < 0
            {
                return Err(invalid());
            }
            if w.deployment != deployment || w.started_ms < floor || w.through > last {
                return Err(Error::CursorExpired);
            }
            if !history {
                w.after = w.through;
                w.through = last;
                w.started_ms = now;
                w.from_ms = w.from_ms.max(floor);
                w.history_limited = false;
            }
            w
        } else {
            let from = self
                .since
                .as_deref()
                .map(|s| since_ms(s, now))
                .transpose()?;
            if self
                .until
                .is_some_and(|to| to < 0 || from.is_some_and(|start| start >= to))
            {
                return Err(Error::Invalid(
                    "Expected --until in Unix ms after --since".into(),
                ));
            }
            Window {
                deployment: deployment.into(),
                started_ms: now,
                from_ms: from.unwrap_or(floor),
                until_ms: self.until,
                after: 0,
                through: last,
                before: None,
                limit: self.limit.unwrap_or(100),
                filters: self.filters,
                history_limited: self.until.is_some_and(|to| to <= floor),
            }
        };
        if !(1..=500).contains(&w.limit) {
            return Err(Error::Invalid("Event limit must be 1..500".into()));
        }
        if let Some(level) = &w.filters.level
            && !matches!(level.as_str(), "info" | "success" | "warning" | "error")
        {
            return Err(Error::Invalid(
                "Expected info, success, warning or error".into(),
            ));
        }
        for (filter, width) in [
            (&w.filters.source, 64),
            (&w.filters.kind, 128),
            (&w.filters.instance, 48),
            (&w.filters.object, 255),
        ] {
            if let Some(value) = filter
                && (value.is_empty()
                    || value.chars().count() > width
                    || value.trim() != value
                    || value.chars().any(char::is_control))
            {
                return Err(Error::Invalid("Invalid event filter".into()));
            }
        }
        if w.from_ms < floor {
            w.history_limited = true;
            w.from_ms = floor;
        }
        Ok(w)
    }
}

impl Window {
    fn token(&self) -> Result<String> {
        Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(self)?))
    }

    pub fn page(mut self, mut rows: Vec<(i64, Value)>) -> Result<Value> {
        let more = rows.len() > self.limit as usize;
        // A live view can follow the first page while the reader pages back
        // through the same snapshot. Only the last page marks a complete read.
        let head = (more && self.before.is_none() && self.until_ms.is_none())
            .then(|| self.token())
            .transpose()?;
        self.before = if more {
            rows.pop();
            rows.last().map(|row| row.0)
        } else {
            None
        };
        Ok(json!({
            "deployment_id": self.deployment,
            "from_ms": self.from_ms, "until_ms":self.until_ms, "history_limited":self.history_limited,
            "events": rows.into_iter().map(|(_, row)| row).collect::<Vec<_>>(),
            "next_cursor":more.then(|| self.token()).transpose()?,
            "head_checkpoint":head,
            "checkpoint":(!more && self.until_ms.is_none()).then(|| self.token()).transpose()?,
        }))
    }
}
