mod agent;
mod cli;
mod core;
mod error;
mod events;
mod flags;
mod lifecycle;
mod model;
mod node;
mod package;
mod process;
mod runtime;
mod store;
mod template;
mod web;

fn main() -> std::process::ExitCode {
    cli::run()
}
