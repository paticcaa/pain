//! The catalog owns the agents. Neither side needs to know the Web URL.
use crate::error::{Error, Result};
use crate::model::default_ip;
use crate::service::{self, Action, Settings};
use crate::store::{Store, new_id, read_json, write_json};
use clap::Args;
use rinne::Service;
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener};
use std::path::Path;

#[derive(Args, Default)]
pub struct Start {
    /// Manager defaults to a free loopback port. Agents default to private IPv4:8080.
    #[arg(long)]
    listen: Option<SocketAddrV4>,
    /// Run an agent for the catalog shown by pctl --json daemon status on its manager.
    #[arg(long)]
    manager_id: Option<String>,
}

pub fn is_agent(home: &Path) -> Result<bool> {
    Ok(read_json::<Settings>(&home.join("daemon/settings.json"))?
        .is_some_and(|s| matches!(s.service, Service::Agent { .. }))
        || home.join("nodes").try_exists()?)
}

pub fn manager_id(home: &Path) -> Result<String> {
    let id = read_json::<String>(&home.join("catalog-id.json"))?.ok_or_else(|| {
        Error::Conflict("Missing catalog-id.json. Restore the original catalog ID".into())
    })?;
    validate_id(&id)?;
    Ok(id)
}

// Called by daemon start with the home lock held.
fn init_catalog(store: &Store) -> Result<String> {
    let home = &store.home;
    if is_agent(home)? {
        return Err(Error::Conflict("An agent cannot manage clusters".into()));
    }
    let path = home.join("catalog-id.json");
    // Never assign a new owner to an existing catalog after losing its ID.
    if !path.try_exists()?
        && !home.join("daemon/settings.json").try_exists()?
        && store.names()?.is_empty()
        && !crate::machine::has_registrations(store)?
    {
        write_json(&path, &new_id()?)?;
    }
    manager_id(home)
}

fn validate_id(id: &str) -> Result<()> {
    if id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
    {
        return Ok(());
    }
    Err(Error::Invalid("Expected a manager UUID".into()))
}

impl service::Start for Start {
    const NAME: &'static str = "daemon";

    fn settings(&self, store: &Store, saved: Option<&Settings>, _: bool) -> Result<Settings> {
        let home = &store.home;
        let listen = self.listen.or_else(|| saved.map(|s| s.listen));
        let catalog = home.join("catalog-id.json");
        let previous = saved.map(|s| &s.service);
        let owner = self.manager_id.as_deref().or(match previous {
            Some(Service::Agent { manager_id }) => Some(manager_id.as_str()),
            _ => None,
        });
        if let Some(id) = owner {
            validate_id(id)?;
            if catalog.try_exists()?
                || home.join("web/settings.json").try_exists()?
                || home.join("machines").try_exists()?
                || !store.names()?.is_empty()
                || match previous {
                    Some(Service::Agent { manager_id }) => manager_id != id,
                    Some(_) => true,
                    None => home.join("nodes").try_exists()?,
                }
            {
                return Err(Error::Conflict(
                    "This home already has a different owner".into(),
                ));
            }
            return Ok(Settings {
                listen: listen.unwrap_or_else(|| SocketAddrV4::new(default_ip(), 8080)),
                service: Service::Agent {
                    manager_id: id.to_owned(),
                },
            });
        }

        let listen = match listen {
            Some(addr) if addr.ip().is_loopback() => addr,
            Some(_) => {
                return Err(Error::Invalid(
                    "The manager daemon listens on loopback".into(),
                ));
            }
            None => {
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
                SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr()?.port())
            }
        };
        let manager_id = init_catalog(store)?;
        let service = Service::Manager { manager_id };
        if previous.is_some_and(|role| *role != service) {
            return Err(Error::Conflict(
                "Catalog ID does not match the daemon".into(),
            ));
        }
        Ok(Settings { listen, service })
    }
}

pub fn ensure(store: &Store) -> Result<()> {
    service::run(store, Action::Start(Start::default()))?;
    Ok(())
}
