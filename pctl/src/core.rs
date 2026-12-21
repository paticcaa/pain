//! The adapter for the Pain binary distribution. Keep gflags, sad's JSON
//! format and the supported core contract out of the generic lifecycle code.
use crate::error::{Error, Result};
use crate::flags::{self, Values};
use crate::model::{Instance, Release, Role};
use crate::store::{Entry, Store, read_json};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs;
use std::io::BufReader;
use std::net::SocketAddrV4;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[allow(clippy::enum_variant_names)] // The shared schema prefixes every variant with PAIN_ERR_.
mod pain {
    include!(concat!(env!("OUT_DIR"), "/pain.rs"));
}

pub const MANIFEST: &str = "pain-core.json";
pub const BINARIES: [&str; 4] = ["yama", "asura", "oni", "sad"];
const MANAGEMENT_API: u32 = 5;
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

/// Once published, the cluster owns its binaries. Installing a different
/// release next to pctl affects only future deployments.
pub fn install(entry: &Entry, store: &Store) -> Result<()> {
    if entry.bin().exists() {
        check_release(&entry.bin())?;
        return Ok(());
    }
    let source = match &entry.config.package {
        Some(package) => crate::package::source(store, package)?,
        None => store.core.clone(),
    };
    let source_release = check_release(&source)?;
    let stage = entry.dir.join(".staging");
    fs::create_dir_all(&stage)?;
    for name in BINARIES.into_iter().chain([MANIFEST]) {
        fs::copy(source.join(name), stage.join(name))?;
    }
    if source_release != check_release(&stage)? || check_release(&source)? != source_release {
        return Err(Error::Conflict(
            "Core distribution changed during install".into(),
        ));
    }
    fs::rename(stage, entry.bin())?;
    Ok(())
}

pub fn args(entry: &Entry, instance: &Instance, overrides: Values) -> Vec<String> {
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
    ];
    if instance.role != Role::Yama {
        let address = if entry.config.remote(instance).is_some() {
            entry.config.yama().to_string()
        } else {
            format!("file://{}", entry.dir.join(DISCOVERY).display())
        };
        args.push(format!("--pain_common_cluster_rs_address={address}"));
    }
    let mut values = flags::resolve(
        instance.role,
        &entry.config.template_flags,
        &entry.config.flags,
    );
    values.extend(overrides);
    args.extend(
        values
            .into_iter()
            .map(|(name, value)| format!("--{name}={value}")),
    );
    args
}

fn sad_error(operation: &str, header: &Value) -> Error {
    use pain::ErrorCode::*;

    let reason = header["message"].as_str().unwrap_or("invalid response");
    let message = format!("sad {operation}: {reason}");
    let Some(status) = header["status"]
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .filter(|&n| n != 0)
    else {
        return Error::Failed(message);
    };
    // Keep the original status even for transport errors and newer Pain codes.
    let code = match pain::ErrorCode::try_from(status) {
        Ok(PainErrNotFound) => "not_found",
        Ok(PainErrInvalidArgument) => "invalid_argument",
        Ok(
            PainErrAlreadyExists
            | PainErrUnavailable
            | PainErrFailedPrecondition
            | PainErrResourceExhausted
            | PainErrStale,
        ) => "conflict",
        Ok(PainErrIoError) => "io_error",
        _ => "operation_failed",
    };
    Error::Core {
        code,
        status,
        message,
    }
}

fn yama(entry: &Entry, args: &[&str]) -> Result<Value> {
    let mut cmd = Command::new(entry.bin().join("sad"));
    cmd.args(["--log-level", "error"]);
    if !entry.config.tracing {
        cmd.arg("--no-trace-export");
    }
    let mut child = cmd
        .arg("yama")
        .args(args)
        .args(["--host", &entry.config.yama().to_string()])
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
            return Err(Error::Failed(format!("sad {} timed out", args[0])));
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    let data: Value = output
        .join()
        .map_err(|_| Error::Failed("Could not read sad output".into()))?
        .map_err(|_| {
            Error::Failed(format!(
                "sad {} returned invalid JSON ({status}). Check sad.log",
                args[0]
            ))
        })?;
    if !status.success() || data["header"]["status"].as_i64() != Some(0) {
        return Err(sad_error(args[0], &data["header"]));
    }
    Ok(data)
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Node {
    pub endpoint: SocketAddrV4,
    pub role: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Membership {
    pub node: Node,
    pub online: bool,
    pub last_heartbeat_ms: u64,
    pub replica_count: u32,
    pub leader_count: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Partition {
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
    pub name: String,
    pub id: String,
    pub replica_count: u32,
    pub partitions: Vec<Partition>,
    pub ready: bool,
}

#[derive(Debug, Deserialize)]
pub struct Topology {
    pub cluster_id: String,
    pub initialized: bool,
    pub nodes: Vec<Membership>,
    pub pools: Vec<Pool>,
}

impl Topology {
    pub fn member(&self, entry: &Entry, instance: &Instance) -> Option<&Membership> {
        let role = member_role(instance.role)?;
        let endpoint = entry.config.endpoint(instance);
        self.nodes
            .iter()
            .find(|m| m.node.endpoint == endpoint && m.node.role.eq_ignore_ascii_case(role))
    }

    pub fn online(&self, entry: &Entry, instance: &Instance) -> bool {
        instance.role == Role::Yama || self.member(entry, instance).is_some_and(|m| m.online)
    }

    pub fn joined(&self, entry: &Entry, instance: &Instance) -> bool {
        let endpoint = entry.config.endpoint(instance);
        self.online(entry, instance)
            && (instance.role != Role::Asura
                || self.pools.iter().flat_map(|p| &p.partitions).all(|part| {
                    !part.peers.contains(&endpoint) || part.active_peers.contains(&endpoint)
                }))
    }

    pub fn ready(&self, entry: &Entry) -> bool {
        self.initialized
            && entry.config.instances.iter().all(|i| self.joined(entry, i))
            && self.pools.iter().all(|p| p.ready)
    }
}

fn member_role(role: Role) -> Option<&'static str> {
    match role {
        Role::Yama => None,
        Role::Asura => Some("ms"),
        Role::Oni => Some("cs"),
    }
}

pub fn topology(entry: &Entry) -> Result<Topology> {
    check_release(&entry.bin())?;
    Ok(serde_json::from_value(yama(entry, &["get-cluster"])?)?)
}

pub fn publish(entry: &Entry) -> Result<()> {
    crate::store::atomic_write(
        &entry.dir.join(DISCOVERY),
        format!("{}\n", entry.config.yama()).as_bytes(),
        0o600,
    )
}

pub fn register_member(entry: &Entry, instance: &Instance) -> Result<()> {
    let Some(role) = member_role(instance.role) else {
        return Err(Error::Invalid("Only MS and CS can be registered".into()));
    };
    yama(
        entry,
        &[
            "register-node",
            "--role",
            role,
            "--endpoint",
            &entry.config.endpoint(instance).to_string(),
        ],
    )?;
    Ok(())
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
    check_release(&entry.bin())?;
    let mut response = yama(entry, &["get-pool", "--name", name])?;
    Ok(serde_json::from_value(response["pool"].take())?)
}

pub fn create_pool(
    entry: &Entry,
    name: &str,
    replicas: Option<u32>,
    split_keys: &[String],
) -> Result<Pool> {
    check_release(&entry.bin())?;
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
        |p| p.id == pool.id && p.ready,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sad_errors_use_only_the_numeric_status() {
        use pain::ErrorCode::*;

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
