use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::net::{Ipv4Addr, SocketAddrV4, UdpSocket};
use std::time::{SystemTime, UNIX_EPOCH};

pub const API_VERSION: u32 = 1;
pub const SCHEMA_VERSION: u32 = 1;

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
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
    Asura,
    Deva,
    Manusya,
}

impl Role {
    pub fn binary(self) -> &'static str {
        match self {
            Self::Asura => "asura",
            Self::Deva => "deva",
            Self::Manusya => "manusya",
        }
    }

    pub fn listen_flag(self) -> &'static str {
        match self {
            Self::Asura => "asura_listen_address",
            Self::Deva => "rsm_listen_address",
            Self::Manusya => "manusya_listen_address",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Instance {
    pub id: String,
    pub role: Role,
    pub port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cluster {
    pub schema: u32,
    pub name: String,
    pub created_at: u64,
    pub host: Ipv4Addr,
    #[serde(default)]
    pub tracing: bool,
    pub instances: Vec<Instance>,
}

impl Cluster {
    pub fn endpoint(&self, instance: &Instance) -> SocketAddrV4 {
        SocketAddrV4::new(self.host, instance.port)
    }

    pub fn asura(&self) -> SocketAddrV4 {
        self.endpoint(&self.instances[0])
    }

    pub fn peers(&self) -> Vec<SocketAddrV4> {
        self.instances
            .iter()
            .filter(|i| i.role == Role::Deva)
            .map(|i| self.endpoint(i))
            .collect()
    }

    pub fn peer_list(&self) -> String {
        self.peers()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn instance(&self, id: &str) -> Result<&Instance> {
        self.instances
            .iter()
            .find(|i| i.id == id)
            .ok_or_else(|| Error::NotFound(format!("Unknown instance {id} in {}", self.name)))
    }

    pub fn validate(&self, name: &str) -> Result<()> {
        validate_name(name)?;
        if self.schema != SCHEMA_VERSION
            || self.name != name
            || !(self.host.is_private() || self.host.is_loopback())
        {
            return Err(Error::Invalid(format!(
                "Invalid identity or unsupported cluster schema for {name}"
            )));
        }
        let mut ports = std::collections::HashSet::new();
        let mut last = Role::Asura;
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
                || !ports.insert(instance.port)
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

pub fn validate_counts(asuras: usize, devas: usize, manusyas: usize) -> Result<()> {
    if asuras != 1 || !(1..=31).contains(&devas) || !(1..=64).contains(&manusyas) {
        return Err(Error::Invalid(
            "Expected 1 Asura, 1–31 Devas and 1–64 Manusyas".into(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct Settings {
    pub host: Option<Ipv4Addr>,
    pub tracing: Option<bool>,
    pub devas: Option<usize>,
    pub manusyas: Option<usize>,
    /// A partial map. Unspecified ports are preserved on edit or allocated automatically.
    pub ports: std::collections::BTreeMap<String, u16>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Release {
    pub version: String,
    pub management_api: u32,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Deployment {
    pub installed: bool,
    pub action: Option<String>,
    pub transition: Option<Transition>,
    pub steps: Vec<String>,
    pub error: Option<String>,
    pub updated_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transition {
    pub instance: String,
    pub state: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessInfo {
    pub pid: u32,
    pub start_ticks: u64,
    pub boot_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Health {
    Stopped,
    Running,
    Unhealthy,
    Exited,
    Unknown,
}

#[derive(Debug, Serialize)]
pub struct Status {
    #[serde(flatten)]
    pub instance: Instance,
    pub endpoint: SocketAddrV4,
    pub health: Health,
    pub pid: Option<u32>,
    pub uptime_seconds: Option<u64>,
    pub error: Option<String>,
}
