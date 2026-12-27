//! Only typed control-plane changes cross the node boundary. The manager
//! assigns event numbers, severity and instance IDs from its own catalog.
use super::Event;
use crate::error::{Error, Result};
use crate::model::{Cluster, Node, Role, now_ms};
use crate::store::{Phase, Store};
use crate::{machine, node};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::net::SocketAddrV4;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixListener};
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub(super) const BATCH: usize = 256;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Report {
    pub deployment_id: String,
    pub cluster_id: u32,
    pub name: String,
    pub time_ms: i64,
    pub online: bool,
    pub role: Role,
    pub node_id: u32,
    pub endpoint: SocketAddrV4,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
}

pub(super) fn assigned<'a>(config: &'a Cluster, machine: &'a str) -> impl Iterator<Item = &'a str> {
    config
        .yamas()
        .iter()
        .filter(move |i| config.machines[i.machine].machine_id == machine)
        .map(|i| i.id.as_str())
}

impl Report {
    pub(super) fn valid(&self, config: &Cluster) -> bool {
        let valid_id = |id: &str, width| {
            id.len() == width
                && id.bytes().all(|c| c.is_ascii_hexdigit())
                && id.bytes().any(|c| c != b'0')
        };
        self.deployment_id == config.deployment_id
            && self.cluster_id == config.cluster_id
            && self.name == config.name
            && self.role != Role::Yama
            && self.node_id > 0
            && self.endpoint.port() > 0
            && (0..=i64::MAX / 1_000_000).contains(&self.time_ms)
            && self.trace_id.as_ref().is_none_or(|id| valid_id(id, 32))
            && self.span_id.as_ref().is_none_or(|id| valid_id(id, 16))
    }

    fn event<'a>(&'a self, config: &'a Cluster, object: &'a str) -> Event<'a> {
        let target = config
            .instances
            .iter()
            .find(|i| i.role == self.role && config.endpoint(i) == self.endpoint);
        Event {
            time_ms: self.time_ms,
            level: if self.online { "success" } else { "warning" },
            kind: if self.online {
                "pain.member.online"
            } else {
                "pain.member.offline"
            },
            source: "yama",
            instance: target.map(|i| i.id.as_str()),
            object: Some(object),
            operation_id: None,
            trace_id: self.trace_id.as_deref(),
            span_id: self.span_id.as_deref(),
            attributes: json!({"role":self.role, "node_id":self.node_id, "endpoint":self.endpoint}),
            error: None,
        }
    }
}

// Group before acquiring any database locks. An invalid or deleted deployment
// cannot prevent the rest of the machine's batch from being committed.
fn persist(store: &Store, machine: &str, reports: Vec<Report>) -> usize {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for r in reports {
        groups.entry(r.deployment_id.clone()).or_default().push(r);
    }
    let mut accepted = 0;
    for (deployment, rows) in groups {
        let Ok(entry) = store.get(&rows[0].name) else {
            continue;
        };
        let config = &entry.config;
        if !matches!(entry.phase, Phase::Pinned | Phase::Installed)
            || assigned(config, machine).next().is_none()
        {
            continue;
        }
        let valid: Vec<_> = rows
            .iter()
            .filter(|r| r.valid(config))
            .map(|r| (r, format!("{}:{}", r.role.binary(), r.node_id)))
            .collect();
        let batch: Vec<_> = valid
            .iter()
            .map(|(r, object)| r.event(config, object))
            .collect();
        if !batch.is_empty()
            && store
                .catalog
                .append_events(&deployment, &batch, None)
                .is_ok()
        {
            accepted += batch.len();
        }
    }
    accepted
}

#[derive(Default)]
struct Counts {
    total: usize,
    last_log: Option<Instant>,
}

#[derive(Default)]
pub(super) struct Losses(Mutex<Counts>);

impl Losses {
    pub fn record(&self, count: usize, reason: &str) {
        if count == 0 {
            return;
        }
        let mut state = self.0.lock().unwrap();
        state.total = state.total.saturating_add(count);
        if state
            .last_log
            .is_none_or(|last| last.elapsed() >= Duration::from_secs(60))
        {
            eprintln!("Events: {reason} ({count}, total {})", state.total);
            state.last_log = Some(Instant::now());
        }
    }
}

// Return the number of records dropped after a successful drain.
fn pull(http: &ureq::Agent, store: &Store, manager: &str, source: &Node) -> Result<usize> {
    let data = node::drain(http, &store.home, manager, source)?;
    let rows = serde_json::from_value::<Vec<Report>>(data)?;
    if rows.len() > BATCH {
        return Err(Error::Invalid("Oversized event batch".into()));
    }
    Ok(rows.len() - persist(store, &source.machine_id, rows))
}

fn run(store: Store, manager: String) {
    let http = node::http(1);
    let unavailable = Losses::default();
    let dropped = Losses::default();
    let cleanup = Losses::default();
    let mut next_cleanup = Instant::now();
    loop {
        let start = Instant::now();
        if start >= next_cleanup {
            if store.catalog.expire_events(now_ms() as i64).is_err() {
                cleanup.record(1, "cleanup failed");
            }
            next_cleanup = start + Duration::from_secs(60);
        }
        match store.catalog.event_sources() {
            Ok(sources) => {
                machine::parallel(8, sources, |source| {
                    match pull(&http, &store, &manager, &source) {
                        Ok(lost) => dropped.record(lost, "stale, invalid or unwritable records"),
                        Err(_) => unavailable
                            .record(1, &format!("drain failed on {}", source.machine.host)),
                    }
                });
            }
            Err(_) => unavailable.record(1, "cannot read event sources"),
        }
        std::thread::sleep(Duration::from_secs(1).saturating_sub(start.elapsed()));
    }
}

// Rinne owns the thread, independently of any open page. Use a separate
// connection so a slow database cannot hold the console's connection mutex.
pub fn collect(store: &Store) -> Result<()> {
    let worker = Store::open(store.home.clone(), store.core.clone())?;
    let manager = worker.catalog.manager()?;
    let addr = SocketAddr::from_abstract_name(format!("pain.rinne.events.{manager}"))?;
    let claim = UnixListener::bind_addr(&addr).map_err(|_| {
        Error::Conflict("Another Rinne is already collecting events for this catalog".into())
    })?;
    std::thread::Builder::new()
        .name("rinne-events".into())
        .spawn(move || {
            let _claim = claim;
            run(worker, manager);
        })?;
    Ok(())
}
