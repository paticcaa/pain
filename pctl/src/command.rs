//! All three executables use the same directory selection and JSON protocol.
use crate::error::{Error, Result};
use crate::model::API_VERSION;
use crate::store::Store;
use clap::{Args, Parser};
use serde_json::{Value, json};
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Args)]
pub struct Options {
    /// Return a single versioned JSON envelope, including on failure.
    #[arg(long, global = true)]
    json: bool,
    /// Configuration and data root (default: PCTL_HOME or ~/deployment/pain).
    #[arg(long, global = true)]
    home: Option<PathBuf>,
    /// Pain distribution bin directory (default: PCTL_CORE_DIR or next to the executable).
    #[arg(long, global = true)]
    core_dir: Option<PathBuf>,
}

impl Options {
    pub fn open(self) -> Result<Store> {
        let home = self
            .home
            .or_else(|| env::var_os("PCTL_HOME").map(PathBuf::from))
            .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join("deployment/pain")))
            .ok_or_else(|| Error::Invalid("Set PCTL_HOME or --home".into()))?;
        let core_dir = self
            .core_dir
            .or_else(|| env::var_os("PCTL_CORE_DIR").map(PathBuf::from))
            .unwrap_or(env::current_exe()?.with_file_name("."));
        Store::open(home, core_dir)
    }
}

pub fn envelope(result: Result<Value>) -> Value {
    match result {
        Ok(data) => json!({"api_version":API_VERSION, "ok":true, "data":data}),
        Err(error) => json!({"api_version":API_VERSION, "ok":false, "error":error.detail()}),
    }
}

pub fn field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or("-")
}

pub fn machine_report(rows: &[Value]) -> String {
    rows.iter()
        .map(|row| {
            let mut host = field(row, "host").to_owned();
            if let Some(port) = row["pctl_port"].as_u64() {
                host.push_str(&format!(":{port}"));
            }
            let status = row["error"].as_str().unwrap_or("ready");
            let backup = row["backup"]
                .as_str()
                .map(|path| format!("  backup {path}"))
                .unwrap_or_default();
            format!("{host:<22} {status}{backup}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn service_status(data: &Value) {
    if let Some(url) = data["url"].as_str() {
        if let Some(id) = data["manager_id"].as_str() {
            let machine = field(data, "machine_id");
            println!("pctl daemon  {url}\nMachine ID  {machine}\nManager ID  {id}");
            println!("No login. Limit access to the trusted management network.");
            return;
        }
        println!(
            "Pain Console  {url}\nNo login. Anyone with access can deploy executable packages, read logs and delete clusters."
        );
    } else {
        println!("{}", serde_json::to_string_pretty(data).unwrap());
    }
}

pub fn run<C: Parser>(execute: fn(C) -> Result<Value>, human: fn(&Value)) -> ExitCode {
    let json_output = env::args_os().any(|s| s == "--json");
    let result = match C::try_parse() {
        Ok(cli) => execute(cli),
        Err(e) if !json_output || e.exit_code() == 0 => e.exit(),
        Err(e) => Err(Error::Invalid(e.to_string())),
    };
    let code = if result.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    };
    if json_output {
        println!("{}", envelope(result));
    } else {
        match result {
            Ok(data) => human(&data),
            Err(error) => {
                if let Some(rows) = error.detail()["machines"].as_array() {
                    eprintln!("{}", machine_report(rows));
                } else {
                    eprintln!("{}: {error}", C::command().get_name());
                }
            }
        }
    }
    code
}
