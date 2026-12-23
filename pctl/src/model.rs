use crate::error::{Error, Result};
use crate::flags::RoleFlags;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, ToSocketAddrs, UdpSocket};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

pub const API_VERSION: u32 = 1;
pub const SCHEMA_VERSION: u32 = 3;
const MAX_MACHINES: usize = 96;

pub fn now() -> u64 {
    now_ms() / 1000
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn default_ip() -> Ipv4Addr {
    // A connected UDP socket asks the kernel to select a source address.
    // No packet is sent. Never automatically publish on a public address.
    let ip = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).and_then(|socket| {
        socket.connect((Ipv4Addr::new(192, 0, 2, 1), 9))?;
        socket.local_addr()
    });
    if let Ok(std::net::SocketAddr::V4(addr)) = ip
        && addr.ip().is_private()
    {
        return *addr.ip();
    }
    Ipv4Addr::LOCALHOST
}

pub fn validate_name(name: &str) -> Result<()> {
    if name.len() > 48
        || !name.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
    {
        return Err(Error::Invalid(
            "Use 1–48 letters, digits, _ or -, starting with a letter or digit".into(),
        ));
    }
    Ok(())
}

pub fn check_ip(ip: Ipv4Addr) -> Result<()> {
    if !(ip.is_private() || ip.is_loopback()) || UdpSocket::bind((ip, 0)).is_err() {
        return Err(Error::Invalid(format!(
            "{ip} must be a local private or loopback address"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Yama,
    Asura,
    Oni,
}

impl Role {
    pub fn binary(self) -> &'static str {
        match self {
            Self::Yama => "yama",
            Self::Asura => "asura",
            Self::Oni => "oni",
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Machine {
    pub host: Ipv4Addr,
    /// None means the pctl process managing the cluster runs on this machine.
    pub pctl_port: Option<u16>,
}

impl Machine {
    pub fn local(host: Ipv4Addr) -> Self {
        Self {
            host,
            pctl_port: None,
        }
    }

    pub fn remote(self) -> Option<SocketAddrV4> {
        self.pctl_port
            .map(|port| SocketAddrV4::new(self.host, port))
    }

    /// Bound the list before DNS lookups. Keep names only for placement
    /// arguments in this request and persist the resolved addresses.
    pub fn parse_list(values: &[String]) -> Result<Vec<(&str, Self)>> {
        if values.len() > MAX_MACHINES {
            return Err(Error::Invalid(format!(
                "Use at most {MAX_MACHINES} machines"
            )));
        }
        values.iter().map(|v| Self::parse(v)).collect()
    }

    fn parse(value: &str) -> Result<(&str, Self)> {
        let (name, pctl_port) = match value.split_once(':') {
            Some((host, port)) => (
                host,
                Some(port.parse().map_err(|_| {
                    Error::Invalid("Use a local host or a remote HOST:PCTL_PORT".into())
                })?),
            ),
            None => (value, None),
        };
        let host = if let Ok(ip) = name.parse() {
            ip
        } else if pctl_port.is_none()
            && std::fs::read_to_string("/proc/sys/kernel/hostname")
                .is_ok_and(|s| s.trim().eq_ignore_ascii_case(name))
        {
            // Debian often maps the machine's own hostname to 127.0.1.1.
            default_ip()
        } else {
            if name.len() > 253
                || !name.starts_with(|c: char| c.is_ascii_alphabetic())
                || name.split('.').any(|part| {
                    part.is_empty()
                        || part.len() > 63
                        || part.starts_with('-')
                        || part.ends_with('-')
                        || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
            {
                return Err(Error::Invalid(format!("Invalid machine name: {name}")));
            }
            let ips: HashSet<_> = (name, 0)
                .to_socket_addrs()
                .map_err(|e| Error::Invalid(format!("Cannot resolve {name}: {e}")))?
                .filter_map(|addr| match addr {
                    SocketAddr::V4(v4) if v4.ip().is_private() || v4.ip().is_loopback() => {
                        Some(*v4.ip())
                    }
                    _ => None,
                })
                .collect();
            if ips.len() != 1 {
                return Err(Error::Invalid(format!(
                    "Specify one private IPv4 address for {name}"
                )));
            }
            ips.into_iter().next().unwrap()
        };
        Ok((name, Self { host, pctl_port }))
    }
}

pub fn validate_machines(machines: &[Machine]) -> Result<()> {
    let mut hosts = HashSet::new();
    if machines.is_empty()
        || machines.len() > MAX_MACHINES
        || machines.iter().any(|m| {
            !(m.host.is_private() || m.host.is_loopback())
                || m.pctl_port.is_some_and(|p| p < 1024)
                || !hosts.insert(m.host)
        })
    {
        return Err(Error::Invalid(
            "Use 1–96 distinct private or loopback IPv4 addresses and pctl ports 1024–65535".into(),
        ));
    }
    if machines.iter().any(|m| m.remote().is_some())
        && machines.iter().any(|m| m.host.is_private())
        && machines.iter().any(|m| m.host.is_loopback())
    {
        return Err(Error::Invalid(
            "Use reachable private addresses on every machine in a distributed cluster".into(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Instance {
    pub id: String,
    pub role: Role,
    pub machine: usize,
    pub port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cluster {
    pub schema: u32,
    pub name: String,
    pub created_at: u64,
    /// Stable across Yama restarts. A copy gets its own worker directories.
    pub deployment_id: String,
    /// Stable numeric identity used in file IDs. Independent of the worker directory key.
    pub cluster_id: u32,
    pub machines: Vec<Machine>,
    pub tracing: bool,
    /// Snapshot the template so editing or deleting it cannot affect a cluster.
    #[serde(default, skip_serializing_if = "RoleFlags::is_empty")]
    pub template_flags: RoleFlags,
    #[serde(default, skip_serializing_if = "RoleFlags::is_empty")]
    pub flags: RoleFlags,
    /// The uploaded distribution for first deployment, if selected.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub package: Option<Package>,
    pub instances: Vec<Instance>,
}

impl Cluster {
    pub fn endpoint(&self, instance: &Instance) -> SocketAddrV4 {
        SocketAddrV4::new(self.machines[instance.machine].host, instance.port)
    }

    pub fn remote(&self, instance: &Instance) -> Option<SocketAddrV4> {
        self.machines[instance.machine].remote()
    }

    pub fn yama(&self) -> SocketAddrV4 {
        self.endpoint(&self.instances[0])
    }

    pub fn instance(&self, id: &str) -> Result<&Instance> {
        self.instances
            .iter()
            .find(|i| i.id == id)
            .ok_or_else(|| Error::NotFound(format!("Unknown instance {id} in {}", self.name)))
    }

    pub fn count(&self, role: Role) -> usize {
        self.instances.iter().filter(|i| i.role == role).count()
    }

    pub fn validate(&self, name: &str) -> Result<()> {
        validate_name(name)?;
        validate_machines(&self.machines)?;
        crate::flags::validate(&self.template_flags, &self.flags)?;
        validate_name(&self.deployment_id)?;
        if let Some(package) = &self.package {
            crate::package::validate_id(&package.id)?;
        }
        if self.schema != SCHEMA_VERSION || self.name != name || self.cluster_id == 0 {
            return Err(Error::Invalid(format!(
                "Invalid identity or unsupported cluster schema for {name}"
            )));
        }
        let mut ports: HashSet<_> = self.machines.iter().filter_map(|m| m.remote()).collect();
        let mut last = Role::Yama;
        let mut count = [0; 3];
        for instance in &self.instances {
            count[instance.role as usize] += 1;
            let expected = format!(
                "{}-{}",
                instance.role.binary(),
                count[instance.role as usize]
            );
            if instance.role < last
                || instance.id != expected
                || instance.port < 1024
                || instance.machine >= self.machines.len()
                || !ports.insert(self.endpoint(instance))
            {
                return Err(Error::Invalid(format!(
                    "Invalid instance or duplicate port in {name}: {expected}"
                )));
            }
            last = instance.role;
        }
        validate_counts(count[0], count[1], count[2])
    }
}

pub fn validate_counts(yamas: usize, asuras: usize, onis: usize) -> Result<()> {
    if yamas != 1 || !(1..=31).contains(&asuras) || !(1..=64).contains(&onis) {
        return Err(Error::Invalid(
            "Expected 1 Yama, 1–31 Asura and 1–64 Oni instances".into(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct Settings {
    pub tracing: Option<bool>,
    pub template_flags: Option<RoleFlags>,
    pub flags: Option<RoleFlags>,
    pub package: Option<String>,
    pub layout: Layout,
}

#[derive(Debug, Clone, Default)]
pub struct Layout {
    pub machines: Vec<Machine>,
    pub placements: BTreeMap<String, Ipv4Addr>,
    pub asuras: Option<usize>,
    pub onis: Option<usize>,
    /// A partial map. Unspecified ports are preserved on edit or allocated automatically.
    pub ports: BTreeMap<String, u16>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Release {
    pub version: String,
    pub management_api: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Package {
    pub id: String,
    pub name: String,
    #[serde(flatten)]
    pub release: Release,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Deployment {
    pub installed: bool,
    pub action: Option<String>,
    pub instance: Option<String>,
    pub started_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub steps: Vec<TimedStep>,
    pub error: Option<String>,
    pub output: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimedStep {
    pub started_at_ms: u64,
    #[serde(flatten)]
    pub step: Step,
}

impl Deployment {
    pub fn active(&self) -> bool {
        self.action.is_some() && self.finished_at_ms.is_none()
    }

    pub fn last(&self) -> Option<&Step> {
        self.steps.last().map(|s| &s.step)
    }

    pub fn interrupt(&mut self) {
        self.error = Some("Previous operation interrupted".into());
        self.finished_at_ms = Some(
            self.steps
                .last()
                .map_or(self.started_at_ms, |s| s.started_at_ms),
        );
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "instance", rename_all = "camelCase")]
pub enum Step {
    CheckPorts,
    Bootstrap,
    Install,
    Directories,
    Targets,
    Distribute,
    Start(String),
    Stop(String),
    Publish,
    Register,
    Heartbeats,
    Initialize,
    Health,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessInfo {
    pub pid: u32,
    pub start_ticks: u64,
    pub boot_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Health {
    Stopped,
    Running,
    Unhealthy,
    Exited,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Status {
    #[serde(flatten)]
    pub instance: Instance,
    pub endpoint: SocketAddrV4,
    pub health: Health,
    pub pid: Option<u32>,
    pub uptime_seconds: Option<u64>,
    pub error: Option<String>,
    pub directory: PathBuf,
    pub args: Vec<String>,
}
