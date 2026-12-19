//! Durable catalog. Hold the catalog lock only for topology changes, never
//! while waiting for cluster readiness. Each cluster has its own lock.
use crate::error::{Error, Result};
use crate::model::{
    Cluster, Deployment, Instance, Role, SCHEMA_VERSION, Settings, check_ip, default_ip, now,
    validate_counts, validate_name,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::net::{Ipv4Addr, TcpListener};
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
        if !dir.is_dir() || dir.is_symlink() {
            return Err(Error::NotFound(format!("Unknown cluster: {name}")));
        }
        let file = dir.join("cluster.toml");
        if file.is_symlink() || dir.join("bin").is_symlink() || dir.join(".staging").is_symlink() {
            return Err(Error::Invalid(format!(
                "Unexpected symlink in cluster {name}"
            )));
        }
        let config: Cluster = toml::from_str(&fs::read_to_string(file)?)?;
        config.validate(name)?;
        if config
            .instances
            .iter()
            .any(|i| dir.join(&i.id).is_symlink())
        {
            return Err(Error::Invalid(format!(
                "Unexpected instance symlink in cluster {name}"
            )));
        }
        Ok(Entry { dir, config })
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

    pub fn configure(
        &self,
        name: &str,
        settings: Settings,
        source: Option<&str>,
    ) -> Result<Cluster> {
        validate_name(name)?;
        let _catalog = lock(&self.directory())?;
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
                    "A deployed configuration is immutable. Copy it to a new cluster.".into(),
                ));
            }
            Some(guard)
        } else {
            None
        };
        let template = original.as_ref().map(|entry| &entry.config);
        let mut reserved = HashSet::new();
        for other in self.readable()? {
            if other.config.name != name {
                reserved.extend(other.config.instances.iter().map(|i| i.port));
            }
        }
        let config = allocate(name, settings, template, editing, reserved)?;
        if !editing {
            fs::create_dir(&dir)?;
        }
        atomic_write(
            &dir.join("cluster.toml"),
            toml::to_string_pretty(&config)?.as_bytes(),
            0o600,
        )?;
        if editing {
            write_json(&dir.join("deployment.json"), &Deployment::default())?;
        }
        Ok(config)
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

fn allocate(
    name: &str,
    mut settings: Settings,
    template: Option<&Cluster>,
    editing: bool,
    mut reserved: HashSet<u16>,
) -> Result<Cluster> {
    let host = settings
        .host
        .or_else(|| template.map(|c| c.host))
        .unwrap_or_else(default_ip);
    check_ip(host)?;
    let count = |role, fallback| {
        template
            .map(|c| c.instances.iter().filter(|i| i.role == role).count())
            .unwrap_or(fallback)
    };
    let devas = settings.devas.unwrap_or_else(|| count(Role::Deva, 3));
    let manusyas = settings.manusyas.unwrap_or_else(|| count(Role::Manusya, 1));
    validate_counts(1, devas, manusyas)?;
    let mut instances = Vec::new();
    for (role, n) in [
        (Role::Asura, 1),
        (Role::Deva, devas),
        (Role::Manusya, manusyas),
    ] {
        for index in 1..=n {
            let id = format!("{}-{index}", role.binary());
            let existing = if editing {
                template.and_then(|c| c.instance(&id).ok()).map(|i| i.port)
            } else {
                None
            };
            let port = settings.ports.remove(&id).or(existing).unwrap_or(0);
            if port != 0 && (port < 1024 || !reserved.insert(port) || !available(host, port)) {
                return Err(Error::Conflict(format!(
                    "Port {port} for {id} is unavailable"
                )));
            }
            instances.push(Instance { id, role, port });
        }
    }
    if let Some(id) = settings.ports.keys().next() {
        return Err(Error::Invalid(format!("Unknown instance: {id}")));
    }
    for instance in &mut instances {
        if instance.port == 0 {
            let first = match instance.role {
                Role::Asura => 8201,
                Role::Deva => 8001,
                Role::Manusya => 8101,
            };
            instance.port = (first..=u16::MAX)
                .find(|p| !reserved.contains(p) && available(host, *p))
                .ok_or_else(|| Error::Conflict("No free ports".into()))?;
            reserved.insert(instance.port);
        }
    }
    let created_at = template
        .filter(|_| editing)
        .map(|c| c.created_at)
        .unwrap_or_else(now);
    let tracing = settings
        .tracing
        .unwrap_or_else(|| template.is_some_and(|c| c.tracing));
    let cluster = Cluster {
        name: name.to_owned(),
        schema: SCHEMA_VERSION,
        host,
        tracing,
        created_at,
        instances,
    };
    cluster.validate(name)?;
    Ok(cluster)
}

pub fn available(host: Ipv4Addr, port: u16) -> bool {
    TcpListener::bind((host, port)).is_ok()
}
