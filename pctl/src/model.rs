use crate::error::{Error, Result};
use crate::flags::RoleFlags;
use crate::machine_list::{self, MAX_MACHINES};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, ToSocketAddrs, UdpSocket};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

pub const API_VERSION: u32 = 2;
pub const SCHEMA_VERSION: u32 = 5;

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
    /// Omit the port to prepare this host locally and use its loopback listener.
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
}

/// An unresolved host from the CLI or HTTP API. Only an explicit port
/// enables remote installation, never a colon embedded in a Web host field.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MachineSpec {
    #[serde(deserialize_with = "machine_host")]
    host: String,
    pctl_port: Option<u16>,
}

fn machine_host<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<String, D::Error> {
    let host = String::deserialize(input)?;
    if !machine_list::valid_host(&host) {
        return Err(serde::de::Error::custom(
            "Expected a single host without a port",
        ));
    }
    Ok(host.to_ascii_lowercase())
}

impl MachineSpec {
    /// Expand CLI expressions before DNS lookups. Web forms submit the previewed hosts individually.
    pub fn parse_list(values: &[String]) -> Result<Vec<Self>> {
        let list = machine_list::expand(values).map_err(|(index, problem)| {
            Error::Invalid(format!("{}: {}", values[index], problem.message()))
        })?;
        Ok(list
            .machines
            .into_iter()
            .map(|m| Self {
                host: m.host,
                pctl_port: m.pctl_port,
            })
            .collect())
    }

    pub fn resolve_list(values: &[Self]) -> Result<Vec<Machine>> {
        if values.len() > MAX_MACHINES {
            return Err(Error::Invalid(format!(
                "Use at most {MAX_MACHINES} machines"
            )));
        }
        let mut seen = BTreeMap::new();
        let mut machines = Vec::with_capacity(values.len());
        for spec in values {
            let machine = spec
                .resolve()
                .map_err(|e| e.on_machine(&spec.host, "dns"))?;
            if let Some(first) = seen.insert(machine.host, &spec.host) {
                return Err(Error::Alias {
                    first: first.clone(),
                    second: spec.host.clone(),
                    address: machine.host,
                });
            }
            machines.push(machine);
        }
        Ok(machines)
    }

    fn resolve(&self) -> Result<Machine> {
        let name = self.host.as_str();
        let pctl_port = self.pctl_port;
        let host = if let Ok(ip) = name.parse() {
            ip
        } else if pctl_port.is_none()
            && std::fs::read_to_string("/proc/sys/kernel/hostname")
                .is_ok_and(|s| s.trim().eq_ignore_ascii_case(name))
        {
            // Debian often maps the machine's own hostname to 127.0.1.1.
            default_ip()
        } else {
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
        Ok(Machine { host, pctl_port })
    }
}

pub fn validate_machines(machines: &[Machine]) -> Result<()> {
    let mut hosts = HashSet::new();
    if machines.iter().filter(|m| m.remote().is_none()).count() > 1 {
        return Err(Error::Invalid(
            "Use only one address for the local machine".into(),
        ));
    }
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
        && let Some(local) = machines.iter().find(|m| m.host.is_loopback())
    {
        return Err(Error::Invalid(
            "Use reachable private addresses on every machine in a distributed cluster".into(),
        )
        .on_machine(local.host, "network"));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Instance {
    pub id: String,
    pub role: Role,
    pub machine: usize,
    pub port: u16,
    #[serde(default, skip_serializing_if = "crate::flags::Values::is_empty")]
    pub overrides: crate::flags::Values,
}

impl Instance {
    pub(crate) fn same_binding(&self, other: &Self) -> bool {
        self.id == other.id
            && self.role == other.role
            && self.machine == other.machine
            && self.port == other.port
    }
}

/// Bind assignments to the identity verified during preparation, not just an IP.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Node {
    #[serde(flatten)]
    pub machine: Machine,
    pub machine_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Cluster {
    pub schema: u32,
    pub revision: i64,
    pub name: String,
    pub created_at: u64,
    /// Stable across Yama restarts. A copy gets its own worker directories.
    pub deployment_id: String,
    /// Stable numeric identity used in file IDs. Independent of the worker directory key.
    pub cluster_id: u32,
    pub machines: Vec<Node>,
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
    pub fn hosts(&self) -> Vec<Machine> {
        self.machines.iter().map(|node| node.machine).collect()
    }

    pub fn endpoint(&self, instance: &Instance) -> SocketAddrV4 {
        SocketAddrV4::new(self.machines[instance.machine].machine.host, instance.port)
    }

    pub fn yamas(&self) -> &[Instance] {
        // validate() enforces role order and contiguous instance numbers.
        let end = self.instances.partition_point(|i| i.role == Role::Yama);
        &self.instances[..end]
    }

    pub fn yama_peers(&self) -> String {
        self.yamas()
            .iter()
            .map(|i| self.endpoint(i).to_string())
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn yama_address(&self) -> String {
        let peers = self.yama_peers();
        if self.yamas().len() == 1 {
            peers
        } else {
            format!("list://{peers}")
        }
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
        let hosts = self.hosts();
        validate_machines(&hosts)?;
        let mut ids = HashSet::new();
        for node in &self.machines {
            crate::daemon::validate_id(&node.machine_id)?;
            if !ids.insert(&node.machine_id) {
                return Err(Error::Invalid("Duplicate machine identity".into()));
            }
        }
        crate::flags::validate(&self.template_flags, &self.flags)?;
        validate_name(&self.deployment_id)?;
        if let Some(package) = &self.package {
            crate::package::validate_id(&package.id)?;
        }
        if self.schema != SCHEMA_VERSION
            || self.revision <= 0
            || self.name != name
            || self.cluster_id == 0
        {
            return Err(Error::Invalid(format!(
                "Invalid identity or unsupported cluster schema for {name}"
            )));
        }
        let mut ports: HashSet<_> = hosts.iter().filter_map(|m| m.remote()).collect();
        let mut last = Role::Yama;
        let mut count = [0; 3];
        for instance in &self.instances {
            crate::flags::validate_values(instance.role, &instance.overrides, true)?;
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
    if !matches!(yamas, 1 | 3 | 5) || !(1..=31).contains(&asuras) || !(1..=64).contains(&onis) {
        return Err(Error::Invalid(
            "Expected 1, 3 or 5 Yama, 1–31 Asura and 1–64 Oni instances".into(),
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
    pub yamas: Option<usize>,
    pub asuras: Option<usize>,
    pub onis: Option<usize>,
    /// A partial map. Unspecified ports are preserved on edit or allocated automatically.
    pub ports: BTreeMap<String, u16>,
}

impl Layout {
    /// Resolve once so placements refer to the addresses in this request.
    pub fn resolve(
        specs: &[MachineSpec],
        placements: BTreeMap<String, String>,
        yamas: Option<usize>,
        asuras: Option<usize>,
        onis: Option<usize>,
        ports: BTreeMap<String, u16>,
    ) -> Result<Self> {
        let machines = MachineSpec::resolve_list(specs)?;
        let addresses: BTreeMap<_, _> = specs
            .iter()
            .zip(&machines)
            .map(|(spec, m)| (&spec.host, m.host))
            .collect();
        let placements = placements
            .into_iter()
            .map(|(id, host)| {
                let ip = addresses
                    .get(&host.to_ascii_lowercase())
                    .copied()
                    .or_else(|| host.parse().ok())
                    .ok_or_else(|| Error::Invalid(format!("Unknown machine: {host}")))?;
                Ok((id, ip))
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            machines,
            placements,
            yamas,
            asuras,
            onis,
            ports,
        })
    }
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

#[derive(Debug, Serialize)]
pub struct OperationSummary {
    pub operation_id: String,
    pub revision: i64,
    pub action: String,
    pub instance: Option<String>,
    pub status: String,
    pub started_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub error_code: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct OperationDetail {
    #[serde(flatten)]
    pub summary: OperationSummary,
    pub steps: Vec<TimedStep>,
    pub output: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TimedStep {
    pub step_no: i32,
    pub kind: String,
    pub instance: Option<String>,
    pub status: String,
    pub started_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub error: Option<String>,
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
