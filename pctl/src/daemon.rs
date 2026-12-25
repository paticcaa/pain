//! Every daemon is bound to one catalog. A catalog can also run without a local node.
use crate::error::{Error, Result};
use crate::model::default_ip;
use crate::service::{self, Action, Identity, Service, Settings};
use crate::store::{Store, new_id, read_json, write_json};
use clap::Args;
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener};
use std::path::{Path, PathBuf};

pub const BINARY: &str = "pctl-daemon";

/// The daemon belongs to the management distribution, never to PCTL_CORE_DIR.
pub fn binary() -> Result<PathBuf> {
    Ok(std::env::current_exe()?.with_file_name(BINARY))
}

#[derive(Args, Default)]
pub struct Start {
    /// Use a free loopback port for the local catalog, private IPv4:8080 for a remote catalog.
    #[arg(long)]
    listen: Option<SocketAddrV4>,
    /// Bind a new installation to the specified remote catalog.
    #[arg(long)]
    manager_id: Option<String>,
}

pub fn settings(home: &Path) -> Result<Option<Settings>> {
    service::load(&home.join("daemon/settings.json"), "daemon")
}

/// A machine already owned by another catalog cannot become a new one.
pub fn check_catalog(home: &Path) -> Result<()> {
    if let Some(saved) = settings(home)? {
        let manager = manager_id(home)?;
        if saved
            .service
            .identity()
            .is_none_or(|id| id.manager_id != manager)
        {
            return Err(Error::Conflict(
                "Catalog ID does not match the daemon".into(),
            ));
        }
    } else if home.join("nodes").try_exists()? {
        return Err(Error::Conflict(
            "Restore the original daemon settings".into(),
        ));
    }
    Ok(())
}

pub fn manager_id(home: &Path) -> Result<String> {
    let id = read_json::<String>(&home.join("catalog-id.json"))?.ok_or_else(|| {
        Error::Conflict("Missing catalog-id.json. Restore the original catalog ID".into())
    })?;
    validate_id(&id)?;
    Ok(id)
}

// A remote-only deployment needs a durable catalog ID, but no local daemon.
pub fn catalog(store: &Store) -> Result<String> {
    let lock = std::fs::File::open(&store.home)?;
    lock.lock()?;
    init_catalog(store)
}

fn init_catalog(store: &Store) -> Result<String> {
    let home = &store.home;
    check_catalog(home)?;
    let path = home.join("catalog-id.json");
    if !path.try_exists()?
        && store.names()?.is_empty()
        && !crate::machine::has_registrations(store, false)?
    {
        write_json(&path, &new_id()?)?;
    }
    manager_id(home)
}

pub fn validate_id(id: &str) -> Result<()> {
    if id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
    {
        return Ok(());
    }
    Err(Error::Invalid("Expected a UUID".into()))
}

impl service::Start for Start {
    const NAME: &'static str = "daemon";

    fn binary() -> Result<PathBuf> {
        binary()
    }

    fn settings(&self, store: &Store, saved: Option<&Settings>, _: bool) -> Result<Settings> {
        let home = &store.home;
        crate::host::verify(home, saved)?;
        let listen = self.listen.or_else(|| saved.map(|s| s.listen));
        if saved.is_some_and(|s| Some(s.listen) != listen) {
            return Err(Error::Conflict("Use the registered daemon address".into()));
        }
        let previous = saved.and_then(|s| s.service.identity());
        let machine_id = match previous {
            Some(id) => {
                validate_id(&id.machine_id)?;
                id.machine_id.clone()
            }
            None if crate::machine::has_registrations(store, true)?
                || home.join("nodes").try_exists()? =>
            {
                return Err(Error::Conflict(
                    "Restore the original machine registration and daemon settings".into(),
                ));
            }
            None => new_id()?,
        };
        let catalog = home.join("catalog-id.json").try_exists()?;
        let owner = self.manager_id.as_deref().or_else(|| {
            previous
                .filter(|_| !catalog)
                .map(|id| id.manager_id.as_str())
        });
        let (manager_id, listen) = if let Some(id) = owner {
            validate_id(id)?;
            if catalog
                || home.join("web/settings.json").try_exists()?
                || home.join("machines").try_exists()?
                || !store.names()?.is_empty()
                || previous.is_some_and(|p| p.manager_id != id)
            {
                return Err(Error::Conflict(
                    "This home already has a different owner".into(),
                ));
            }
            (
                id.to_owned(),
                listen.unwrap_or_else(|| SocketAddrV4::new(default_ip(), 8080)),
            )
        } else {
            let listen = match listen {
                Some(addr) if addr.ip().is_loopback() => addr,
                Some(_) => {
                    return Err(Error::Invalid(
                        "The local catalog uses a loopback listener".into(),
                    ));
                }
                None => {
                    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
                    SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr()?.port())
                }
            };
            (init_catalog(store)?, listen)
        };
        Ok(Settings {
            listen,
            service: Service::Daemon(Identity {
                manager_id,
                machine_id,
            }),
        })
    }
}

pub fn ensure(store: &Store) -> Result<()> {
    service::run(store, Action::Start(Start::default()))?;
    Ok(())
}
