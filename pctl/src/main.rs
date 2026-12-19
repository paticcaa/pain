mod cli;
mod core;
mod error;
mod lifecycle;
mod model;
mod process;
mod store;
mod web;

fn main() -> std::process::ExitCode {
    cli::run()
}
