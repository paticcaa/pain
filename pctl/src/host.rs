//! Machine ownership outlives the daemon's working directory. The kernel lock
//! is per network namespace, while the durable record belongs to one account.
use crate::error::{Error, Result};
use crate::service::Settings;
use crate::store::{read_json, write_json};
use serde::{Deserialize, Serialize};
use std::ffi::{CStr, OsStr};
use std::fs::{self, File};
use std::io::ErrorKind;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::os::unix::net::{SocketAddr, UnixListener};
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize)]
pub struct Owner {
    pub home: PathBuf,
    #[serde(flatten)]
    pub settings: Settings,
}

// HOME and PCTL_HOME can both be changed by the caller. Use the deployment
// account's passwd entry, just like the SSH bootstrap.
pub fn directory() -> Result<PathBuf> {
    let mut entry = std::mem::MaybeUninit::uninit();
    let mut found = std::ptr::null_mut();
    let mut buffer = vec![0; 1024];
    // SAFETY: getpwuid_r writes to entry and buffer. The returned strings
    // point into buffer and are copied into an owned path before it is dropped.
    let home = unsafe {
        let rc = loop {
            let rc = libc::getpwuid_r(
                libc::geteuid(),
                entry.as_mut_ptr(),
                buffer.as_mut_ptr(),
                buffer.len(),
                &mut found,
            );
            if rc != libc::ERANGE {
                break rc;
            }
            buffer.resize(buffer.len() * 2, 0);
        };
        if rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }
        if found.is_null() || (*found).pw_dir.is_null() {
            return Err(Error::Invalid("No home for the deployment account".into()));
        }
        PathBuf::from(OsStr::from_bytes(
            CStr::from_ptr((*found).pw_dir).to_bytes(),
        ))
    };
    if !home.is_absolute() {
        return Err(Error::Invalid("Expected an absolute account home".into()));
    }
    Ok(home.join("deployment/pain/machine"))
}

fn read(root: &Path) -> Result<Option<Owner>> {
    let path = root.join("owner.json");
    if root.is_symlink() || path.is_symlink() {
        return Err(Error::Conflict(
            "Unexpected machine registration link".into(),
        ));
    }
    if !root.try_exists()? {
        return Ok(None);
    }
    let meta = root.metadata()?;
    if root.canonicalize()? != root
        || meta.uid() != fs::metadata("/proc/self")?.uid()
        || meta.mode() & 0o077 != 0
    {
        return Err(Error::Conflict(format!(
            "Expected a private machine directory at {}",
            root.display()
        )));
    }
    read_json(&path).map_err(|_| conflict())
}

fn conflict() -> Error {
    Error::Conflict(
        "Machine registration and daemon settings disagree. Check the original account, home, manager and address.".into(),
    )
}

/// Check before a restart or upgrade, including when the daemon is stopped.
pub fn verify(home: &Path, saved: Option<&Settings>) -> Result<()> {
    match (read(&directory()?)?, saved) {
        (None, None) => Ok(()),
        (Some(owner), _) if owner.home != home => Err(Error::Conflict(format!(
            "This machine is registered at {}. Use the original daemon home {}.",
            owner.settings.listen,
            owner.home.display()
        ))),
        (Some(owner), Some(config)) if owner.settings == *config => Ok(()),
        _ => Err(conflict()),
    }
}

pub fn claim() -> Result<UnixListener> {
    let addr = SocketAddr::from_abstract_name(b"pain.pctl.daemon")?;
    UnixListener::bind_addr(&addr).map_err(|e| match e.kind() {
        ErrorKind::AddrInUse => Error::Conflict(
            "The machine's daemon socket @pain.pctl.daemon is in use. Check the running daemon and deployment account.".into(),
        ),
        _ => e.into(),
    })
}

/// Called by the daemon only after both the abstract socket and TCP port
/// are bound, before the first health response.
pub fn publish(home: &Path, settings: &Settings) -> Result<()> {
    let root = directory()?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&root)?;
    let dir = File::open(&root)?;
    dir.lock()?;
    let owner = Owner {
        home: home.to_owned(),
        settings: settings.clone(),
    };
    if let Some(saved) = read(&root)? {
        if saved.home != owner.home || saved.settings != owner.settings {
            return Err(conflict());
        }
    } else {
        write_json(&root.join("owner.json"), &owner)?;
        dir.sync_all()?;
    }
    Ok(())
}
