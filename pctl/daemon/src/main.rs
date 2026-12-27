//! The only management executable installed on a remote machine.
mod metrics;
mod server;

use clap::{Parser, Subcommand};
use pctl_control::{agent, command, daemon, error::Result, service};
use serde_json::{Value, json};
use std::path::Path;
use std::process::ExitCode;

#[derive(Parser)]
#[command(version, about = "Pain machine daemon")]
struct Cli {
    #[command(flatten)]
    options: command::Options,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Report the version and SHA-256 of this executable.
    Version,
    #[command(flatten)]
    Manage(service::Action<daemon::Start>),
    #[command(hide = true)]
    Serve,
    #[command(hide = true)]
    InstallAgent { plan: String },
}

fn build() -> Result<String> {
    agent::digest(Path::new("/proc/self/exe"))
}

fn execute(cli: Cli) -> Result<Value> {
    match cli.command {
        Command::Version => Ok(json!({"version":env!("CARGO_PKG_VERSION"), "build":build()?})),
        Command::Manage(action) => service::run(&cli.options.open()?, action),
        Command::InstallAgent { plan } => agent::install(&cli.options.open()?, &plan),
        Command::Serve => {
            server::serve(cli.options.open()?)?;
            Ok(Value::Null)
        }
    }
}

fn main() -> ExitCode {
    command::run(execute, command::service_status)
}
