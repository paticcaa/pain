//! Durable catalog. Hold the catalog lock only for topology changes, never
//! while waiting for cluster readiness. Each cluster has its own lock.
use crate::error::{Error, ErrorCode, Result};
use crate::model::{
    Cluster, Deployment, Instance, Layout, Machine, Role, SCHEMA_VERSION, Settings, check_ip,
    default_ip, now, validate_counts, validate_machines, validate_name,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

pub fn ensure_directory(dir: &Path) -> Result<()> {
    if dir.is_symlink() {
        return Err(Error::Invalid(format!(
            "Refusing symbolic link at {}",
            dir.display()
        )));
    }
    fs::create_dir_all(dir)?;
    Ok(())
}

pub(crate) fn atomic_write(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let temp = path.with_extension(format!("new.{}", std::process::id()));
    let mut output = File::options()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(mode)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&temp)?;
    output.write_all(bytes)?;
    if mode != 0o600 {
        use std::os::unix::fs::PermissionsExt;
        output.set_permissions(fs::Permissions::from_mode(mode))?;
    }
    output.sync_all()?;
    fs::rename(temp, path)?;
    Ok(())
}

pub fn write_json(path: &Path, data: &impl Serialize) -> Result<()> {
    atomic_write(path, &serde_json::to_vec_pretty(data)?, 0o600)
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub fn lock(dir: &Path) -> Result<File> {
    let file = File::open(dir)?;
    file.try_lock().map_err(|e| match e {
        std::fs::TryLockError::WouldBlock => {
            Error::Conflict("Another operation is already in progress".into())
        }
        std::fs::TryLockError::Error(err) => Error::Io(err),
    })?;
    Ok(file)
}

#[derive(Debug)]
pub struct Store {
    pub home: PathBuf,
    pub core: PathBuf,
}

#[derive(Debug)]
pub struct Entry {
    pub dir: PathBuf,
    pub config: Cluster,
}

impl Entry {
    // Entries live in HOME/clusters/NAME or HOME/nodes/DEPLOYMENT_ID.
    pub fn home(&self) -> &Path {
        self.dir
            .ancestors()
            .nth(2)
            .expect("entry outside a catalog")
    }

    pub fn read(dir: PathBuf) -> Result<Entry> {
        if !dir.is_dir() || dir.is_symlink() {
            return Err(Error::NotFound(format!(
                "Unknown cluster: {}",
                dir.display()
            )));
        }
        let file = dir.join("cluster.toml");
        if file.is_symlink() || dir.join("bin").is_symlink() || dir.join(".staging").is_symlink() {
            return Err(Error::Invalid(format!(
                "Unexpected symlink in cluster {}",
                dir.display()
            )));
        }
        let config: Cluster = toml::from_str(&fs::read_to_string(file)?)?;
        config.validate(&config.name)?;
        if config
            .instances
            .iter()
            .any(|i| dir.join(&i.id).is_symlink())
        {
            return Err(Error::Invalid(format!(
                "Unexpected instance symlink in cluster {}",
                dir.display()
            )));
        }
        Ok(Entry { dir, config })
    }

    pub fn bin(&self) -> PathBuf {
        self.dir.join("bin")
    }

    pub fn work(&self, instance: &Instance) -> PathBuf {
        self.dir.join(&instance.id)
    }

    pub fn deployment(&self) -> Result<Deployment> {
        Ok(read_json(&self.dir.join("deployment.json"))?.unwrap_or_default())
    }

    pub fn save(&self, deployment: &Deployment) -> Result<()> {
        write_json(&self.dir.join("deployment.json"), deployment)
    }

    pub fn save_config(&self) -> Result<()> {
        atomic_write(
            &self.dir.join("cluster.toml"),
            toml::to_string_pretty(&self.config)?.as_bytes(),
            0o600,
        )
    }

    pub fn busy(&self) -> Result<bool> {
        match lock(&self.dir) {
            Ok(_) => Ok(false),
            Err(Error::Conflict(_)) => Ok(true),
            Err(e) => Err(e),
        }
    }
}

impl Store {
    pub fn open(home: PathBuf, core: PathBuf) -> Result<Self> {
        ensure_directory(&home.join("clusters"))?;
        Ok(Self {
            home: home.canonicalize()?,
            core: std::path::absolute(core)?,
        })
    }

    pub fn directory(&self) -> PathBuf {
        self.home.join("clusters")
    }

    pub fn get(&self, name: &str) -> Result<Entry> {
        validate_name(name)?;
        let dir = self.directory().join(name);
        let entry = Entry::read(dir)?;
        if entry.config.name != name {
            return Err(Error::Invalid(format!("Cluster name mismatch: {name}")));
        }
        Ok(entry)
    }

    // A cluster written by a newer release must not block independent clusters.
    pub fn names(&self) -> Result<Vec<String>> {
        let mut names = Vec::new();
        for item in fs::read_dir(self.directory())? {
            let item = item?;
            if item.file_type()?.is_dir() && item.path().join("cluster.toml").exists() {
                names.push(item.file_name().to_string_lossy().into_owned());
            }
        }
        names.sort();
        Ok(names)
    }

    pub fn readable(&self) -> Result<Vec<Entry>> {
        Ok(self
            .names()?
            .iter()
            .filter_map(|name| self.get(name).ok())
            .collect())
    }

    pub fn exclusive(&self, name: &str) -> Result<(Entry, File)> {
        let _catalog = lock(&self.directory())?;
        let entry = self.get(name)?;
        let guard = lock(&entry.dir)?;
        Ok((entry, guard))
    }

    pub fn reserved_ports(&self, except: Option<&Cluster>) -> Result<HashSet<SocketAddrV4>> {
        let mut reserved = HashSet::new();
        let mut entries = self.readable()?;
        // Stopped deployments on a worker still reserve ports.
        let nodes = self.home.join("nodes");
        if nodes.try_exists()? {
            ensure_directory(&nodes)?;
            for item in fs::read_dir(nodes)? {
                let dir = item?.path();
                if dir.join("cluster.toml").exists()
                    && let Ok(entry) = Entry::read(dir)
                {
                    entries.push(entry);
                }
            }
        }
        for other in entries {
            if !except.is_some_and(|c| {
                c.name == other.config.name && c.deployment_id == other.config.deployment_id
            }) {
                reserved.extend(
                    other
                        .config
                        .instances
                        .iter()
                        .map(|i| other.config.endpoint(i)),
                );
            }
        }
        Ok(reserved)
    }

    // The caller holds the catalog lock. Reserve the number before publishing a
    // draft. Deleted clusters and interrupted creations must never free an ID.
    fn allocate_cluster_id(&self) -> Result<u32> {
        let path = self.home.join("cluster-sequence.json");
        let last: u32 = match read_json(&path)? {
            Some(previous) => previous,
            None if self.names()?.is_empty() => 0,
            None => return Err(Error::Failed("Missing cluster ID sequence".into())),
        };
        if self.readable()?.iter().any(|e| e.config.cluster_id > last) {
            return Err(Error::Failed(
                "Cluster ID sequence is behind the catalog".into(),
            ));
        }
        let id = last.checked_add(1).ok_or_else(|| {
            Error::from_status(
                ErrorCode::PainErrResourceExhausted as i32,
                "Cluster IDs exhausted".into(),
            )
        })?;
        write_json(&path, &id)?;
        File::open(&self.home)?.sync_all()?;
        Ok(id)
    }

    // A concurrent change may reserve an endpoint while we prepare agents.
    // Keep this lock only through publishing the checked configuration.
    fn reserve(
        &self,
        machines: &[Machine],
        instances: &[Instance],
        except: Option<&Cluster>,
    ) -> Result<File> {
        let catalog = lock(&self.directory())?;
        let reserved = self.reserved_ports(except)?;
        for i in instances {
            let addr = SocketAddrV4::new(machines[i.machine].host, i.port);
            if reserved.contains(&addr) {
                return Err(Error::Conflict(format!(
                    "Endpoint {addr} reserved by another cluster"
                )));
            }
        }
        Ok(catalog)
    }

    pub fn configure(
        &self,
        name: &str,
        settings: Settings,
        source: Option<&str>,
        confirmation: Option<&str>,
    ) -> Result<Entry> {
        validate_name(name)?;
        let catalog = lock(&self.directory())?;
        let editing = source == Some(name);
        let dir = self.directory().join(name);
        if !editing && dir.try_exists()? {
            return Err(Error::Conflict(format!("Cluster already exists: {name}")));
        }
        let original = source.map(|from| self.get(from)).transpose()?;
        let _guard = if editing {
            let guard = lock(&dir)?;
            if dir.join("bin").exists() {
                return Err(Error::Conflict(
                    "Use cluster scale to add instances or copy the deployed configuration.".into(),
                ));
            }
            Some(guard)
        } else {
            None
        };
        let template = original.as_ref().map(|entry| &entry.config);
        let current = template.filter(|_| editing);
        let (machines, instances) = allocate(
            settings.layout,
            template,
            if editing { Change::Edit } else { Change::New },
            self.reserved_ports(current)?,
        )?;
        let package = match settings.package.as_deref() {
            Some("default") => None,
            Some(id) => Some(crate::package::get(self, id)?),
            None => template.and_then(|c| c.package.clone()),
        };
        let template_flags = settings
            .template_flags
            .or_else(|| template.map(|c| c.template_flags.clone()))
            .unwrap_or_default();
        let flags = settings
            .flags
            .or_else(|| template.map(|c| c.flags.clone()))
            .unwrap_or_default();
        crate::flags::validate(&template_flags, &flags)?;
        let tracing = settings
            .tracing
            .unwrap_or_else(|| template.is_some_and(|c| c.tracing));
        drop(catalog);
        crate::machine::prepare(
            self,
            &machines,
            (
                name,
                source,
                &instances,
                &package,
                tracing,
                &template_flags,
                &flags,
            ),
            None,
            confirmation,
        )?;
        let _catalog = self.reserve(&machines, &instances, current)?;
        if !editing && dir.try_exists()? {
            return Err(Error::Conflict(format!("Cluster already exists: {name}")));
        }
        let config = Cluster {
            name: name.to_owned(),
            schema: SCHEMA_VERSION,
            created_at: current.map_or_else(now, |c| c.created_at),
            deployment_id: match current {
                Some(old) => old.deployment_id.clone(),
                None => new_id()?,
            },
            cluster_id: match current {
                Some(old) => old.cluster_id,
                None => self.allocate_cluster_id()?,
            },
            machines,
            tracing,
            template_flags,
            flags,
            package,
            instances,
        };
        config.validate(name)?;
        if !editing {
            fs::create_dir(&dir)?;
        }
        let entry = Entry { dir, config };
        entry.save_config()?;
        if editing {
            entry.save(&Deployment::default())?;
        }
        let event = match source {
            None => json!({"kind":"create"}),
            Some(_) if editing => json!({"kind":"edit"}),
            Some(from) => json!({"kind":"copy","source":from}),
        };
        crate::events::record(&entry, "success", event);
        Ok(entry)
    }

    // The caller holds the cluster lock. Publish the desired layout before any
    // new process starts so an interrupted expansion can be recovered by start.
    pub fn expand(
        &self,
        entry: &mut Entry,
        layout: Layout,
        registered: impl Iterator<Item = SocketAddrV4>,
        confirmation: Option<&str>,
    ) -> Result<Vec<Instance>> {
        let _catalog = lock(&self.directory())?;
        let mut reserved = self.reserved_ports(None)?;
        reserved.extend(registered);
        let (machines, instances) =
            allocate(layout, Some(&entry.config), Change::Expand, reserved)?;
        let mut added = Vec::new();
        for i in &instances {
            if !entry.config.instances.iter().any(|old| old.id == i.id) {
                let dir = entry.work(i);
                if machines[i.machine].remote().is_none()
                    && (dir.is_symlink() || dir.try_exists()?)
                {
                    return Err(Error::Conflict(format!(
                        "Instance directory already exists: {}",
                        dir.display()
                    )));
                }
                added.push(i.clone());
            }
        }
        entry.config.machines = machines;
        entry.config.instances = instances;
        entry.config.validate(&entry.config.name)?;
        drop(_catalog);
        crate::node::preflight(self, entry, &added, "scale", confirmation)?;
        let _catalog = self.reserve(&entry.config.machines, &added, None)?;
        entry.save_config()?;
        Ok(added)
    }

    // Prometheus watches this file through an optional, read-only directory mount.
    pub fn refresh_targets(&self) -> Result<()> {
        // Serialize with creation and deletion while publishing the file.
        let catalog = File::open(self.directory())?;
        catalog.lock()?;
        let mut targets = vec![];
        for entry in self.readable()? {
            if !entry.bin().is_dir() {
                continue;
            }
            for instance in &entry.config.instances {
                targets.push(json!({
                    "targets": [entry.config.endpoint(instance)],
                    "labels": {"cluster": entry.config.name, "role": instance.role, "process": instance.id}
                }));
            }
        }
        let monitoring = self.home.join("monitoring");
        let new = !monitoring.try_exists()?;
        ensure_directory(&monitoring)?;
        // Only endpoints and labels are exposed to the container UID.
        if new {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&monitoring, fs::Permissions::from_mode(0o755))?;
        }
        atomic_write(
            &monitoring.join("targets.json"),
            &serde_json::to_vec_pretty(&targets)?,
            0o644,
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    New,
    Edit,
    Expand,
}

pub fn new_id() -> Result<String> {
    Ok(fs::read_to_string("/proc/sys/kernel/random/uuid")?
        .trim()
        .to_owned())
}

fn allocate(
    mut layout: Layout,
    template: Option<&Cluster>,
    change: Change,
    mut reserved: HashSet<SocketAddrV4>,
) -> Result<(Vec<Machine>, Vec<Instance>)> {
    let machines = if layout.machines.is_empty() {
        template
            .map(|c| c.machines.clone())
            .unwrap_or_else(|| vec![Machine::local(default_ip())])
    } else {
        layout.machines
    };
    validate_machines(&machines)?;
    if change == Change::Expand && template.is_some_and(|c| !machines.starts_with(&c.machines)) {
        return Err(Error::Invalid(
            "Existing machines cannot change during expansion".into(),
        ));
    }
    for m in &machines {
        if let Some(addr) = m.remote() {
            reserved.insert(addr);
        } else {
            check_ip(m.host)?;
        }
    }
    let free = |machine: Machine, port| machine.remote().is_some() || available(machine.host, port);
    let current_asuras = template.map_or(3, |c| c.count(Role::Asura));
    let current_onis = template.map_or(1, |c| c.count(Role::Oni));
    let asuras = layout.asuras.unwrap_or(current_asuras);
    let onis = layout.onis.unwrap_or(current_onis);
    validate_counts(1, asuras, onis)?;
    if change == Change::Expand
        && (asuras < current_asuras
            || onis < current_onis
            || (asuras, onis) == (current_asuras, current_onis))
    {
        return Err(Error::Invalid(format!(
            "Increase at least one count without reducing the other (currently {current_asuras} Asura, {current_onis} Oni)"
        )));
    }
    let mut instances = Vec::new();
    for (role, n) in [(Role::Yama, 1), (Role::Asura, asuras), (Role::Oni, onis)] {
        for index in 1..=n {
            let id = format!("{}-{index}", role.binary());
            let existing = template.and_then(|c| c.instances.iter().find(|i| i.id == id));
            // Existing endpoints are reserved, including those currently listening.
            if change == Change::Expand
                && let Some(i) = existing
            {
                instances.push(i.clone());
                continue;
            }
            let machine = match layout.placements.remove(&id) {
                Some(host) => machines
                    .iter()
                    .position(|m| m.host == host)
                    .ok_or_else(|| Error::Invalid(format!("Unknown machine {host} for {id}")))?,
                None => existing.map_or(0, |i| i.machine),
            };
            let target = *machines
                .get(machine)
                .ok_or_else(|| Error::Invalid(format!("Choose a machine for {id}")))?;
            let port = layout
                .ports
                .remove(&id)
                .or_else(|| existing.filter(|_| change == Change::Edit).map(|i| i.port))
                .unwrap_or(0);
            if port != 0
                && (port < 1024
                    || !reserved.insert(SocketAddrV4::new(target.host, port))
                    || !free(target, port))
            {
                return Err(Error::Conflict(format!(
                    "Port {port} for {id} is unavailable"
                )));
            }
            instances.push(Instance {
                id,
                role,
                machine,
                port,
            });
        }
    }
    if let Some(id) = layout.ports.keys().chain(layout.placements.keys()).next() {
        return Err(Error::Invalid(format!("Unknown or fixed instance: {id}")));
    }
    for instance in &mut instances {
        if instance.port == 0 {
            let first = match instance.role {
                Role::Yama => 8201,
                Role::Asura => 8001,
                Role::Oni => 8101,
            };
            let target = machines[instance.machine];
            instance.port = (first..=u16::MAX)
                .find(|p| {
                    !reserved.contains(&SocketAddrV4::new(target.host, *p)) && free(target, *p)
                })
                .ok_or_else(|| Error::Conflict("No free ports".into()))?;
            reserved.insert(SocketAddrV4::new(target.host, instance.port));
        }
    }
    Ok((machines, instances))
}

pub fn available(host: Ipv4Addr, port: u16) -> bool {
    TcpListener::bind((host, port)).is_ok()
}
