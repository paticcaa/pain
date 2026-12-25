use crate::error::Result;
use crate::model::default_ip;
use crate::service::{self, Service, Settings};
use crate::store::Store;
use clap::Args;
use std::net::SocketAddrV4;
use std::process::{Command, Stdio};

#[derive(Args)]
pub struct Start {
    #[arg(long)]
    listen: Option<SocketAddrV4>,
    #[arg(long)]
    open: bool,
    /// Show links to the optional monitoring stack.
    #[arg(long)]
    monitoring: bool,
}

impl service::Start for Start {
    const NAME: &'static str = "web";

    fn binary() -> Result<std::path::PathBuf> {
        Ok(std::env::current_exe()?.with_file_name("rinne"))
    }

    fn settings(&self, store: &Store, saved: Option<&Settings>, running: bool) -> Result<Settings> {
        crate::daemon::check_catalog(&store.home)?;
        let monitoring = self.monitoring
            || running
                && saved.is_some_and(|s| matches!(s.service, Service::Web { monitoring: true }));
        Ok(Settings {
            listen: self
                .listen
                .or_else(|| saved.map(|s| s.listen))
                .unwrap_or_else(|| SocketAddrV4::new(default_ip(), 8080)),
            service: Service::Web { monitoring },
        })
    }

    fn started(&self, url: &str) {
        if self.open {
            let _ = Command::new("xdg-open")
                .arg(url)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();
        }
    }
}
