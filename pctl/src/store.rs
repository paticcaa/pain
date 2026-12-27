//! Durable catalog. Hold the catalog lock only for topology changes, never
//! while waiting for cluster readiness. Each cluster has its own lock.
use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::events::{self, Event};
use crate::model::{
    Cluster, Instance, Layout, Machine, OperationSummary, Release, Role, SCHEMA_VERSION, Settings,
    check_ip, default_ip, now, validate_counts, validate_machines, validate_name,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener};
use std::os::unix::fs::PermissionsExt;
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
    // Several in-process callers can publish snapshots concurrently.
    let mut output = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
    output.write_all(bytes)?;
    output
        .as_file()
        .set_permissions(fs::Permissions::from_mode(mode))?;
    output.as_file().sync_all()?;
    output.persist(path).map_err(|e| e.error)?;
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

pub struct Store {
    pub(crate) catalog: Catalog,
    pub home: PathBuf,
    pub core: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Draft,
    Pinned,
    Installed,
    Deleting,
}

#[derive(Debug)]
pub struct Entry {
    pub(crate) phase: Phase,
    pub(crate) pinned: Option<Release>,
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
        let file = dir.join("cluster.json");
        if file.is_symlink() || dir.join("bin").is_symlink() {
            return Err(Error::Invalid(format!(
                "Unexpected symlink in cluster {}",
                dir.display()
            )));
        }
        let config: Cluster = serde_json::from_slice(&fs::read(file)?)?;
        config.validate(&config.name)?;
        let entry = Entry {
            dir,
            config,
            phase: Phase::Draft,
            pinned: None,
        };
        entry.validate_directory()?;
        Ok(entry)
    }

    fn validate_directory(&self) -> Result<()> {
        if self.dir.is_symlink()
            || self.bin().is_symlink()
            || self
                .config
                .instances
                .iter()
                .any(|i| self.work(i).is_symlink())
        {
            return Err(Error::Invalid(format!(
                "Unexpected symlink in cluster {}",
                self.dir.display()
            )));
        }
        if !self.dir.is_dir() {
            return Err(Error::Failed(format!(
                "Missing cluster directory: {}",
                self.dir.display()
            )));
        }
        Ok(())
    }

    pub fn bin(&self) -> PathBuf {
        self.dir.join("bin")
    }

    pub fn work(&self, instance: &Instance) -> PathBuf {
        self.dir.join(&instance.id)
    }

    pub(crate) fn save_snapshot(&self) -> Result<()> {
        write_json(&self.dir.join("cluster.json"), &self.config)
    }

    pub fn busy(&self) -> Result<bool> {
        match lock(&self.dir) {
            Ok(_) => Ok(false),
            Err(Error::Conflict(_)) => Ok(true),
            Err(e) => Err(e),
        }
    }
}

fn deployment_lock(dir: &Path) -> Result<File> {
    if dir.is_symlink() {
        return Err(Error::Invalid(
            "Unexpected deployment directory link".into(),
        ));
    }
    if !dir.is_dir() {
        return Err(Error::NotFound(format!(
            "Missing deployment directory: {}",
            dir.display()
        )));
    }
    lock(dir)
}

impl Store {
    pub fn open(home: PathBuf, core: PathBuf) -> Result<Self> {
        ensure_directory(&home.join("clusters"))?;
        let home = home.canonicalize()?;
        Ok(Self {
            catalog: Catalog::new(&home),
            home,
            core: std::path::absolute(core)?,
        })
    }

    pub fn directory(&self) -> PathBuf {
        self.home.join("clusters")
    }

    pub fn get(&self, name: &str) -> Result<Entry> {
        validate_name(name)?;
        let entry = self.catalog.get(name, self.directory().join(name))?;
        entry.validate_directory()?;
        Ok(entry)
    }

    pub fn names(&self) -> Result<Vec<String>> {
        self.catalog.names()
    }

    pub fn exclusive(&self, name: &str) -> Result<(Entry, File)> {
        let (entry, guard) = self.lock_entry(name)?;
        if entry.phase == Phase::Deleting {
            return Err(Error::Conflict(
                "Finish deleting this deployment first".into(),
            ));
        }
        Ok((entry, guard))
    }

    pub(crate) fn lock_entry(&self, name: &str) -> Result<(Entry, File)> {
        let _catalog = lock(&self.directory())?;
        validate_name(name)?;
        let dir = self.directory().join(name);
        if !dir.try_exists()? {
            // A deletion can lose its commit reply after worker cleanup.
            if self.catalog.get(name, dir.clone())?.phase == Phase::Deleting {
                ensure_directory(&dir)?;
            }
        }
        let guard = deployment_lock(&dir)?;
        let entry = self.get(name)?;
        drop(_catalog);
        self.recover(&entry)?;
        Ok((entry, guard))
    }

    fn recover(&self, entry: &Entry) -> Result<()> {
        if let Some(id) = self.catalog.interrupt(&entry.config.deployment_id)? {
            events::finish(self, entry, &id);
        }
        Ok(())
    }

    pub(crate) fn progress(&self, entry: &Entry) -> Result<Option<OperationSummary>> {
        let op = self.catalog.latest(entry)?;
        if op.as_ref().is_some_and(|op| op.status == "running") {
            match deployment_lock(&entry.dir) {
                Err(Error::Conflict(_)) => return Ok(op),
                Err(err) => return Err(err),
                Ok(_guard) => {
                    self.recover(entry)?;
                    return self.catalog.latest(entry);
                }
            }
        }
        Ok(op)
    }

    pub fn reserved_ports(&self, except: Option<&Cluster>) -> Result<HashSet<SocketAddrV4>> {
        let mut reserved = self.worker_ports(except)?;
        reserved.extend(
            self.catalog
                .ports(except.map(|c| c.deployment_id.as_str()))?,
        );
        Ok(reserved)
    }

    pub(crate) fn worker_ports(&self, except: Option<&Cluster>) -> Result<HashSet<SocketAddrV4>> {
        let mut reserved = HashSet::new();
        // The worker can run without any access to the manager's catalog.
        let nodes = self.home.join("nodes");
        if nodes.try_exists()? {
            ensure_directory(&nodes)?;
            for item in fs::read_dir(nodes)? {
                let dir = item?.path();
                if dir.join("cluster.toml").try_exists()? {
                    return Err(Error::Conflict(
                        "Unsupported worker configuration. Restore the matching deployment.".into(),
                    ));
                }
                if dir.join("cluster.json").try_exists()? {
                    let other = Entry::read(dir)?.config;
                    if except.is_none_or(|c| c.deployment_id != other.deployment_id) {
                        reserved.extend(other.instances.iter().map(|i| other.endpoint(i)));
                    }
                }
            }
        }
        Ok(reserved)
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
        let _guard = editing.then(|| deployment_lock(&dir)).transpose()?;
        let original = source.map(|from| self.get(from)).transpose()?;
        if editing
            && (original.as_ref().is_none_or(|e| e.phase != Phase::Draft)
                || dir.join("bin").exists())
        {
            return Err(Error::Conflict(
                "Use cluster scale to add instances or copy the deployed configuration.".into(),
            ));
        }
        if let Some(entry) = original.as_ref().filter(|_| editing) {
            self.recover(entry)?;
        }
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
        let prepared = crate::machine::prepare(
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
        let _catalog = lock(&self.directory())?;
        if !editing && dir.try_exists()? {
            return Err(Error::Conflict(format!("Cluster already exists: {name}")));
        }
        let config = Cluster {
            name: name.to_owned(),
            schema: SCHEMA_VERSION,
            revision: current.map_or(1, |c| c.revision + 1),
            created_at: current.map_or_else(now, |c| c.created_at),
            deployment_id: match current {
                Some(old) => old.deployment_id.clone(),
                None => new_id()?,
            },
            cluster_id: match current {
                Some(old) => old.cluster_id,
                None => self.catalog.allocate()?,
            },
            machines: crate::machine::bindings(prepared)?,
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
        if let Err(e) = self.catalog.save(&config) {
            // Only discard the empty directory after confirming that the
            // database did not commit (a connection can fail during COMMIT).
            if !editing && matches!(self.catalog.get(name, dir.clone()), Err(Error::NotFound(_))) {
                let _ = fs::remove_dir(&dir);
            }
            return Err(e);
        }
        let entry = Entry {
            dir,
            config,
            phase: Phase::Draft,
            pinned: None,
        };
        let event = match source {
            None => Event::new("create", "success", name),
            Some(_) if editing => Event::new("edit", "success", name),
            Some(from) => Event {
                attributes: json!({"source":from}),
                ..Event::new("copy", "success", name)
            },
        };
        events::record(self, &entry, event);
        Ok(entry)
    }

    // The caller holds the deployment lock. Stage the desired layout here.
    // The operation and layout are committed together after preflight.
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
        let added: Vec<_> = instances
            .iter()
            .filter(|i| !entry.config.instances.iter().any(|old| old.id == i.id))
            .cloned()
            .collect();
        drop(_catalog);
        let prepared = crate::machine::prepare(
            self,
            &machines,
            ("scale", &entry.config, &instances),
            Some(entry),
            confirmation,
        )?;
        let nodes = crate::machine::bindings(prepared)?;
        if !nodes.starts_with(&entry.config.machines) {
            return Err(Error::Conflict(
                "Existing machine identities cannot change during expansion".into(),
            ));
        }
        entry.config.machines = nodes;
        entry.config.instances = instances;
        entry.config.revision += 1;
        entry.config.validate(&entry.config.name)?;
        crate::node::preflight(entry, &added)?;
        Ok(added)
    }

    // Prometheus watches this file through an optional, read-only directory mount.
    pub fn refresh_targets(&self) -> Result<()> {
        // Serialize with creation and deletion while publishing the file.
        let catalog = File::open(self.directory())?;
        catalog.lock()?;
        let targets = self.catalog.targets()?;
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
            .map(Cluster::hosts)
            .unwrap_or_else(|| vec![Machine::local(default_ip())])
    } else {
        layout.machines
    };
    validate_machines(&machines)?;
    if change == Change::Expand && template.is_some_and(|c| !machines.starts_with(&c.hosts())) {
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
    let current_yamas = template.map_or(1, |c| c.yamas().len());
    let current_asuras = template.map_or(3, |c| c.count(Role::Asura));
    let current_onis = template.map_or(1, |c| c.count(Role::Oni));
    let yamas = layout.yamas.unwrap_or(current_yamas);
    let asuras = layout.asuras.unwrap_or(current_asuras);
    let onis = layout.onis.unwrap_or(current_onis);
    validate_counts(yamas, asuras, onis)?;
    if change == Change::Expand && yamas != current_yamas {
        return Err(Error::Invalid(
            "Yama replicas cannot change during expansion".into(),
        ));
    }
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
    for (role, n) in [
        (Role::Yama, yamas),
        (Role::Asura, asuras),
        (Role::Oni, onis),
    ] {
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
                None => match existing {
                    Some(i) => i.machine,
                    None if role == Role::Yama => (index - 1) % machines.len(),
                    None => 0,
                },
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
                overrides: Default::default(),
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
