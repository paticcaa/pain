//! The adapter for the Pain binary distribution. Keep gflags, sad's JSON
//! format and the supported core contract out of the generic lifecycle code.
use crate::error::{Error, Result};
use crate::flags;
use crate::model::{Instance, Release, Role};
use crate::store::{Entry, Store, read_json};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs;
use std::io::BufReader;
use std::net::SocketAddrV4;
use std::num::NonZeroU32;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const MANIFEST: &str = "pain-core.json";
pub const BINARIES: [&str; 4] = ["yama", "asura", "oni", "sad"];
const MANAGEMENT_API: u32 = 9;
const DISCOVERY: &str = "yama.servers";

pub fn release(dir: &Path) -> Result<Option<Release>> {
    read_json(&dir.join(MANIFEST))
}

pub fn check_release(dir: &Path) -> Result<Release> {
    let release = release(dir)?.ok_or_else(|| {
        Error::Failed(format!(
            "No {MANIFEST} in {}. Install the core package or set PCTL_CORE_DIR.",
            dir.display()
        ))
    })?;
    if release.management_api != MANAGEMENT_API {
        return Err(Error::Conflict(format!(
            "Core {} requires management API {}, this pctl supports {}",
            release.version, release.management_api, MANAGEMENT_API
        )));
    }
    for name in BINARIES {
        let file = dir.join(name);
        if !file.is_file() || file.metadata()?.permissions().mode() & 0o111 == 0 {
            return Err(Error::Failed(format!(
                "Missing or non-executable {}",
                file.display()
            )));
        }
    }
    Ok(release)
}

pub(crate) fn check_pinned(entry: &Entry) -> Result<Release> {
    let release = check_release(&entry.bin())?;
    if entry
        .pinned
        .as_ref()
        .is_some_and(|pinned| *pinned != release)
    {
        return Err(Error::Conflict("Pinned core release changed".into()));
    }
    Ok(release)
}

/// Once published, the cluster owns its binaries. Installing a different
/// release next to pctl affects only future deployments.
pub fn install(entry: &Entry, store: &Store) -> Result<()> {
    if entry.pinned.is_some() {
        return check_pinned(entry).map(|_| ());
    }
    let source = match &entry.config.package {
        Some(package) => crate::package::source(store, package)?,
        None => store.core.clone(),
    };
    if !entry.bin().exists() {
        pin(entry, &source, false)?;
    }
    let release = check_release(&entry.bin())?;
    if release != check_release(&source)? {
        return Err(Error::Conflict("Pending core release changed".into()));
    }
    store.catalog.pin(&entry.config, &release)
}

/// On a colocated node the daemon can publish the already pinned files
/// without sending a compressed copy through the loopback interface.
pub fn install_local(entry: &Entry, store: &Store) -> Result<()> {
    let catalog = store.get(&entry.config.name)?;
    if catalog.config != entry.config {
        return Err(Error::Conflict(
            "Local deployment does not match its catalog".into(),
        ));
    }
    if !entry.bin().exists() {
        pin(entry, &catalog.bin(), true)?;
    }
    Ok(())
}

fn pin(entry: &Entry, source: &Path, link: bool) -> Result<()> {
    let release = check_release(source)?;
    let stage = tempfile::tempdir_in(&entry.dir)?;
    for name in BINARIES.into_iter().chain([MANIFEST]) {
        let from = source.join(name);
        let to = stage.path().join(name);
        if link {
            match fs::hard_link(&from, &to) {
                Ok(()) => continue,
                Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {}
                Err(e) => return Err(e.into()),
            }
        }
        fs::copy(from, to)?;
    }
    if release != check_release(stage.path())? || check_release(source)? != release {
        return Err(Error::Conflict(
            "Core distribution changed during install".into(),
        ));
    }
    fs::rename(stage.path(), entry.bin())?;
    Ok(())
}

pub fn health_path(role: Role) -> &'static str {
    match role {
        Role::Yama => "/health?replica=1",
        _ => "/health",
    }
}

pub fn args(entry: &Entry, instance: &Instance, node_id: Option<NonZeroU32>) -> Vec<String> {
    let module = instance.role.binary();
    let mut args = vec![
        format!(
            "--pain_{module}_listen_address={}",
            entry.config.endpoint(instance)
        ),
        format!(
            "--pain_base_tracer_otlp_http_exporter_enable={}",
            entry.config.tracing
        ),
        format!("--pain_{module}_cluster_id={}", entry.config.cluster_id),
    ];
    if instance.role == Role::Yama && entry.config.yamas().len() > 1 {
        args.push(format!(
            "--pain_yama_raft_peers={}",
            entry.config.yama_peers()
        ));
    }
    if let Some(id) = node_id {
        args.push(format!("--pain_{module}_id={id}"));
    }
    let mut values = flags::resolve(
        instance.role,
        &entry.config.template_flags,
        &entry.config.flags,
    );
    values.extend(instance.overrides.clone());
    args.extend(
        values
            .into_iter()
            .map(|(name, value)| format!("--{name}={value}")),
    );
    args
}

fn sad_error(operation: &str, header: &Value) -> Error {
    let reason = header["message"].as_str().unwrap_or("invalid response");
    let message = format!("sad {operation}: {reason}");
    let Some(status) = header["status"]
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .filter(|&n| n != 0)
    else {
        return Error::Failed(message);
    };
    Error::from_status(status, message)
}

fn yama(entry: &Entry, args: &[&str]) -> Result<Value> {
    sad(entry, "yama", entry.config.yama_address(), args)
}

fn sad(entry: &Entry, service: &str, endpoint: impl ToString, args: &[&str]) -> Result<Value> {
    check_release(&entry.bin())?;
    let operation = format!("{service} {}", args[0]);
    let mut cmd = Command::new(entry.bin().join("sad"));
    cmd.args(["--log-level", "error"]);
    if !entry.config.tracing {
        cmd.arg("--no-trace-export");
    }
    let mut child = cmd
        .arg(service)
        .args(args)
        .args(["--host", &endpoint.to_string()])
        .current_dir(&entry.dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let stdout = child.stdout.take().expect("piped stdout");
    // Drain the pipe while sad runs. A complete topology can span many pools.
    let output = std::thread::spawn(move || serde_json::from_reader(BufReader::new(stdout)));
    let deadline = Instant::now() + Duration::from_secs(12);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Error::Failed(format!("sad {operation} timed out")));
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    let data: Value = output
        .join()
        .map_err(|_| Error::Failed("Could not read sad output".into()))?
        .map_err(|_| {
            Error::Failed(format!(
                "sad {operation} returned invalid JSON ({status}). Check sad.log"
            ))
        })?;
    if !status.success() || data["header"]["status"].as_i64() != Some(0) {
        return Err(sad_error(&operation, &data["header"]));
    }
    Ok(data)
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Disk {
    pub index: u16,
}

#[derive(clap::Args, Debug, Serialize, Deserialize)]
pub struct OniLocation {
    /// Host identifier shared by all Oni processes on this machine.
    #[arg(long)]
    host: String,
    #[arg(long)]
    rack: Option<String>,
    /// Geographic region.
    #[arg(long)]
    region: Option<String>,
    /// Availability zone.
    #[arg(long)]
    zone: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Node {
    pub role: Role,
    pub id: u32,
    pub endpoint: SocketAddrV4,
    #[serde(flatten)]
    pub location: OniLocation,
    pub disks: Vec<Disk>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Membership {
    pub node: Node,
    pub online: bool,
    pub last_heartbeat_ms: u64,
    pub replica_count: u32,
    pub leader_count: u32,
    pub reported_disks: Vec<Disk>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Partition {
    pub cluster_id: u32,
    pub pool_id: u32,
    pub id: u32,
    pub group: String,
    pub start_key: String,
    pub end_key: String,
    pub peers: Vec<SocketAddrV4>,
    pub leader: String,
    pub active_peers: Vec<SocketAddrV4>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Pool {
    pub cluster_id: u32,
    pub id: u32,
    pub name: String,
    pub replica_count: u32,
    pub ready: bool,
    pub partitions: Vec<Partition>,
}

#[derive(Debug, Deserialize)]
pub struct RpcHeader {
    pub remote_side: SocketAddrV4,
}

#[derive(Debug, Deserialize)]
pub struct Topology {
    pub header: RpcHeader,
    pub cluster_id: u32,
    pub initialized: bool,
    pub nodes: Vec<Membership>,
    pub pools: Vec<Pool>,
}

impl Topology {
    pub fn member(&self, entry: &Entry, instance: &Instance) -> Option<&Membership> {
        let endpoint = entry.config.endpoint(instance);
        self.nodes
            .iter()
            .find(|m| m.node.endpoint == endpoint && m.node.role == instance.role)
    }

    pub fn joined(
        &self,
        entry: &Entry,
        instance: &Instance,
        previous: Option<&Membership>,
    ) -> bool {
        if instance.role == Role::Yama {
            return true;
        }
        let Some(member) = self.member(entry, instance) else {
            return false;
        };
        // On a fast restart the previous process's heartbeat may still be valid.
        if !member.online
            || previous.is_some_and(|old| old.last_heartbeat_ms == member.last_heartbeat_ms)
        {
            return false;
        }
        let endpoint = member.node.endpoint;
        instance.role != Role::Asura
            || self.pools.iter().flat_map(|p| &p.partitions).all(|part| {
                !part.peers.contains(&endpoint) || part.active_peers.contains(&endpoint)
            })
    }

    pub fn ready(&self, entry: &Entry) -> bool {
        self.initialized
            && entry
                .config
                .instances
                .iter()
                .all(|i| self.joined(entry, i, None))
            && self.pools.iter().all(|p| p.ready)
    }
}

pub fn topology(entry: &Entry) -> Result<Topology> {
    let topology: Topology = serde_json::from_value(yama(entry, &["get-cluster"])?)?;
    if topology.cluster_id != entry.config.cluster_id {
        return Err(Error::Conflict("Yama belongs to another cluster".into()));
    }
    Ok(topology)
}

fn has_leader(entry: &Entry) -> bool {
    entry
        .config
        .yamas()
        .iter()
        .any(|i| crate::process::healthy(entry.config.endpoint(i)))
}

pub fn publish(entry: &Entry) -> Result<Topology> {
    wait("Yama leader", || Ok(has_leader(entry)), |ready| *ready)?;
    let snapshot = topology(entry)?;
    let servers: String = entry
        .config
        .yamas()
        .iter()
        .map(|i| format!("{}\n", entry.config.endpoint(i)))
        .collect();
    crate::store::atomic_write(&entry.dir.join(DISCOVERY), servers.as_bytes(), 0o600)?;
    Ok(snapshot)
}

pub fn register_member(entry: &Entry, instance: &Instance) -> Result<NonZeroU32> {
    if instance.role == Role::Yama {
        return Err(Error::Invalid(
            "Only Asura and Oni can be registered".into(),
        ));
    }
    let mut registration = yama(
        entry,
        &[
            "register-node",
            "--role",
            instance.role.binary(),
            "--endpoint",
            &entry.config.endpoint(instance).to_string(),
        ],
    )?;
    let node: Node = serde_json::from_value(registration["node"].take())?;
    if node.role != instance.role || node.endpoint != entry.config.endpoint(instance) {
        return Err(Error::Conflict(format!(
            "Unexpected registration for {}",
            instance.id
        )));
    }
    NonZeroU32::new(node.id).ok_or_else(|| Error::Failed("Yama returned a zero node ID".into()))
}

pub fn add_oni(
    entry: &Entry,
    endpoint: SocketAddrV4,
    location: &OniLocation,
    disks: Option<&str>,
) -> Result<Value> {
    let address = endpoint.to_string();
    let mut args = vec![
        "register-node",
        "--role",
        "oni",
        "--endpoint",
        &address,
        "--machine",
        &location.host,
    ];
    for (flag, value) in [
        ("--rack", location.rack.as_deref()),
        ("--region", location.region.as_deref()),
        ("--zone", location.zone.as_deref()),
        ("--disks", disks),
    ] {
        if let Some(value) = value {
            args.extend([flag, value]);
        }
    }
    let registration = yama(entry, &args)?;
    attach_online(entry, registration, disks)
}

pub fn add_disk(entry: &Entry, oni: u32, indexes: &str) -> Result<Value> {
    let registration = disk_rpc(entry, "yama", entry.config.yama_address(), oni, indexes)?;
    attach_online(entry, registration, Some(indexes))
}

fn disk_rpc(
    entry: &Entry,
    service: &str,
    endpoint: impl ToString,
    oni: u32,
    indexes: &str,
) -> Result<Value> {
    sad(
        entry,
        service,
        endpoint,
        &[
            "add-disk",
            "--cluster-id",
            &entry.config.cluster_id.to_string(),
            "--oni-id",
            &oni.to_string(),
            "--index",
            indexes,
        ],
    )
}

// Yama has committed the batch. Offline servers can be retried with the same numbers.
fn attach_online(entry: &Entry, mut registration: Value, disks: Option<&str>) -> Result<Value> {
    let node: Node = serde_json::from_value(registration["node"].take())?;
    let mut local = Value::Null;
    if let Some(indexes) = disks
        && topology(entry)?
            .nodes
            .iter()
            .any(|m| m.online && m.node.role == Role::Oni && m.node.id == node.id)
    {
        local = disk_rpc(entry, "oni", node.endpoint, node.id, indexes)?["disks"].take();
    }
    Ok(serde_json::json!({"node":node, "local_disks":local}))
}

pub fn initialize(entry: &Entry) -> Result<()> {
    yama(entry, &["initialize-cluster"])?;
    Ok(())
}

fn wait<T>(
    description: &str,
    mut query: impl FnMut() -> Result<T>,
    ready: impl Fn(&T) -> bool,
) -> Result<T> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let result = query()?;
        if ready(&result) {
            return Ok(result);
        }
        if Instant::now() >= deadline {
            return Err(Error::Failed(format!(
                "Timed out waiting for {description}"
            )));
        }
        std::thread::sleep(Duration::from_millis(400));
    }
}

pub fn wait_for(entry: &Entry, description: &str, ready: impl Fn(&Topology) -> bool) -> Result<()> {
    wait(description, || topology(entry), ready).map(|_| ())
}

pub fn get_pool(entry: &Entry, name: &str) -> Result<Pool> {
    let mut response = yama(entry, &["get-pool", "--name", name])?;
    Ok(serde_json::from_value(response["pool"].take())?)
}

pub fn create_pool(
    entry: &Entry,
    name: &str,
    replicas: Option<u32>,
    split_keys: &[String],
) -> Result<Pool> {
    let mut args = vec!["create-pool", "--name", name];
    let count = replicas.map(|n| n.to_string());
    if let Some(ref count) = count {
        args.extend(["--replicas", count]);
    }
    for key in split_keys {
        args.extend(["--split-key", key]);
    }
    let mut response = yama(entry, &args)?;
    let pool: Pool = serde_json::from_value(response["pool"].take())?;
    if pool.ready {
        return Ok(pool);
    }
    wait(
        &format!("pool {name} leaders"),
        || get_pool(entry, name),
        |p| p.cluster_id == pool.cluster_id && p.id == pool.id && p.ready,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sad_errors_use_only_the_numeric_status() {
        use crate::error::ErrorCode::*;

        for (error, code) in [
            (PainErrNotFound, "not_found"),
            (PainErrInvalidArgument, "invalid_argument"),
            (PainErrUnavailable, "conflict"),
            (PainErrAlreadyExists, "conflict"),
            (PainErrResourceExhausted, "conflict"),
            (PainErrFailedPrecondition, "conflict"),
            (PainErrStale, "conflict"),
            (PainErrIoError, "io_error"),
            (PainErrTimeout, "operation_failed"),
        ] {
            let status = error as i32;
            let header = json!({"status": status, "message": "100% failed"});
            let detail = sad_error("create-pool", &header).detail();
            assert_eq!(detail["code"], code);
            assert_eq!(detail["status"], status);
            assert_eq!(detail["message"], "sad create-pool: 100% failed");
        }
    }

    #[test]
    fn transport_and_unknown_errors_keep_their_original_status() {
        for status in [libc::ENOENT, libc::EINVAL, 1008, -1, 29999] {
            let header = json!({"status": status, "message": "not found"});
            let detail = sad_error("get-pool", &header).detail();
            assert_eq!(detail["code"], "operation_failed");
            assert_eq!(detail["status"], status);
        }
    }
}
