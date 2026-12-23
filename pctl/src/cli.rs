use crate::error::{Error, Result};
use crate::lifecycle::{self, Action};
use crate::model::{API_VERSION, Layout, Machine, Settings, default_ip};
use crate::store::Store;
use crate::{core, daemon, package, service, web};
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::env;
use std::net::SocketAddrV4;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(version, about = "Pain cluster manager")]
struct Cli {
    /// Return a single versioned JSON envelope, including on failure.
    #[arg(long, global = true)]
    json: bool,
    /// Configuration and data root (default: PCTL_HOME or ~/deployment/pain).
    #[arg(long, global = true)]
    home: Option<PathBuf>,
    /// Pain distribution bin directory (default: PCTL_CORE_DIR or next to pctl).
    #[arg(long, global = true)]
    core_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Report management, UI and core versions independently.
    Version,
    /// Prepare hosts independently of any cluster.
    #[command(subcommand)]
    Machine(MachineCommand),
    /// Import and list Pain deployment archives.
    #[command(subcommand)]
    Package(PackageCommand),
    /// Local handoff from the manager's staged executable over SSH.
    #[command(hide = true)]
    InstallAgent { plan: String },
    /// Save and reuse role layouts and gflags.
    #[command(subcommand)]
    Template(crate::template::Command),
    /// Local worker for the machine API. Never forward these requests to another host.
    #[command(hide = true)]
    Node {
        #[arg(long)]
        listen: SocketAddrV4,
        #[arg(long)]
        key: String,
        #[arg(long)]
        request: String,
    },
    /// Manage named clusters. Creation prepares machines and saves a draft.
    #[command(subcommand)]
    Cluster(ClusterCommand),
    /// Register an Oni instance, optionally with initial disks.
    AddOni {
        endpoint: SocketAddrV4,
        #[arg(long)]
        cluster: String,
        #[command(flatten)]
        location: core::OniLocation,
        /// Initial disk numbers, for example 0,2,5.
        #[arg(long)]
        disks: Option<String>,
    },
    /// Register disks with Yama and add them to Oni if it is online.
    AddDisk {
        #[arg(long)]
        cluster: String,
        /// Numeric Oni ID from add-oni or cluster show.
        #[arg(long, value_name = "ID")]
        oni: u32,
        /// One or more disk numbers in [0, 65535], for example 0,2,5.
        #[arg(long)]
        index: String,
    },
    /// Create and inspect pools in an initialized cluster.
    #[command(subcommand)]
    Pool(PoolCommand),
    /// Inspect or control a single process.
    #[command(subcommand)]
    Instance(InstanceCommand),
    /// Manage the local manager daemon or remote agent.
    #[command(subcommand)]
    Daemon(service::Action<daemon::Start>),
    /// Manage the independent HTTP console.
    #[command(subcommand)]
    Web(service::Action<web::Start>),
}

#[derive(Subcommand)]
enum MachineCommand {
    /// Start the local daemon and prepare remote agents over SSH when needed.
    Prepare {
        /// Repeat for each local HOST or remote HOST:PCTL_PORT.
        #[arg(long = "machine", required = true)]
        machines: Vec<String>,
        #[arg(long)]
        confirm: Option<String>,
    },
}

#[derive(Subcommand)]
enum PackageCommand {
    List,
    /// Import an archive from stdin (--name), HTTP(S), or SSH.
    Import {
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        url: Option<String>,
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        path: Option<String>,
    },
}

#[derive(Subcommand)]
enum ClusterCommand {
    List,
    Show {
        name: String,
    },
    /// Recent operations and observed changes, newest first.
    Events {
        name: String,
    },
    /// Prepare machines (including SSH installation) and save a new draft.
    Create {
        name: String,
        #[arg(long)]
        confirm: Option<String>,
        #[command(flatten)]
        options: Options,
    },
    /// Prepare the target machines and edit an undeployed cluster.
    Edit {
        name: String,
        #[arg(long)]
        confirm: Option<String>,
        #[command(flatten)]
        options: Options,
    },
    /// Prepare the source machines and copy settings with fresh ports and storage.
    Copy {
        source: String,
        name: String,
        #[arg(long)]
        confirm: Option<String>,
    },
    Deploy {
        name: String,
        #[arg(long)]
        confirm: Option<String>,
    },
    /// Increase Asura and Oni counts in an initialized cluster. Only new instances start.
    Scale {
        name: String,
        #[arg(long)]
        confirm: Option<String>,
        #[command(flatten)]
        layout: LayoutOptions,
    },
    Start {
        name: String,
        #[arg(long)]
        confirm: Option<String>,
    },
    Stop {
        name: String,
        #[arg(long)]
        confirm: Option<String>,
    },
    Delete {
        name: String,
        #[arg(long)]
        confirm: Option<String>,
    },
}

#[derive(Subcommand)]
enum PoolCommand {
    List {
        #[arg(long)]
        cluster: String,
    },
    Show {
        name: String,
        #[arg(long)]
        cluster: String,
    },
    /// Wait for every initial partition to elect a leader.
    Create {
        name: String,
        #[arg(long)]
        cluster: String,
        /// Number of distinct Asura replicas per partition (default 3).
        #[arg(long)]
        replicas: Option<u32>,
        /// Repeat in strictly increasing order. Omit for 12 initial partitions.
        #[arg(long = "split-key")]
        split_keys: Vec<String>,
    },
}

#[derive(Args)]
struct Options {
    /// Export OTLP traces to the local Jaeger collector.
    #[arg(long)]
    tracing: Option<bool>,
    /// Role defaults from a deployment template as a JSON object.
    #[arg(long)]
    template_flags: Option<String>,
    /// Role overrides as JSON, e.g. '{"asura":{"pain_asura_log_level":"warn"}}'.
    #[arg(long)]
    flags: Option<String>,
    /// Uploaded package ID from "package list", or "default" for the local core.
    #[arg(long)]
    package: Option<String>,
    #[command(flatten)]
    layout: LayoutOptions,
}

impl Options {
    fn settings(self) -> Result<Settings> {
        Ok(Settings {
            tracing: self.tracing,
            template_flags: self
                .template_flags
                .as_deref()
                .map(crate::flags::parse)
                .transpose()?,
            flags: self.flags.as_deref().map(crate::flags::parse).transpose()?,
            package: self.package,
            layout: self.layout.parse()?,
        })
    }
}

#[derive(Args)]
struct LayoutOptions {
    /// Repeat for each machine. Use a local host or a remote HOST:PCTL_PORT.
    #[arg(long = "machine")]
    machines: Vec<String>,
    /// Repeatable assignment, e.g. --place asura-2=192.168.1.12.
    #[arg(long = "place", value_name = "INSTANCE=HOST")]
    placements: Vec<String>,
    /// Number of Asura instances, from 1 to 31.
    #[arg(long)]
    asuras: Option<usize>,
    /// Number of Oni instances, from 1 to 64.
    #[arg(long)]
    onis: Option<usize>,
    /// Repeatable assignment, e.g. --port asura-1=8501. Use 0 to auto-allocate.
    #[arg(long = "port", value_name = "INSTANCE=PORT")]
    ports: Vec<String>,
}

impl LayoutOptions {
    fn parse(self) -> Result<Layout> {
        let mut layout = Layout {
            asuras: self.asuras,
            onis: self.onis,
            ..Layout::default()
        };
        let mut addresses = HashMap::new();
        for (name, machine) in Machine::parse_list(&self.machines)? {
            addresses.insert(name, machine.host);
            layout.machines.push(machine);
        }
        for spec in self.placements {
            let (id, addr) = spec
                .split_once('=')
                .ok_or_else(|| Error::Invalid("Use --place INSTANCE=HOST".into()))?;
            let ip = addresses
                .get(addr)
                .copied()
                .or_else(|| addr.parse().ok())
                .ok_or_else(|| Error::Invalid(format!("Unknown machine: {addr}")))?;
            if layout.placements.insert(id.to_owned(), ip).is_some() {
                return Err(Error::Invalid(format!("Duplicate placement for {id}")));
            }
        }
        for spec in self.ports {
            let (id, port) = spec
                .split_once('=')
                .ok_or_else(|| Error::Invalid("Use --port INSTANCE=PORT".into()))?;
            let port = port
                .parse()
                .map_err(|_| Error::Invalid(format!("Invalid port: {port}")))?;
            if layout.ports.insert(id.to_string(), port).is_some() {
                return Err(Error::Invalid(format!("Duplicate assignment for {id}")));
            }
        }
        Ok(layout)
    }
}

#[derive(Args)]
struct Target {
    id: String,
    #[arg(long)]
    cluster: String,
}

#[derive(Subcommand)]
enum InstanceCommand {
    List {
        #[arg(long)]
        cluster: String,
    },
    Start(Target),
    Stop {
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        confirm: Option<String>,
    },
    Restart {
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        confirm: Option<String>,
    },
    /// Read runtime gflags, or change one on a running instance.
    Flags {
        #[command(flatten)]
        target: Target,
        #[arg(long, value_name = "NAME=VALUE")]
        set: Option<String>,
        /// Also save this value for future starts of this instance only.
        #[arg(long, requires = "set")]
        persist: bool,
        /// Reject the change if the process or its value has changed.
        #[arg(long, requires = "set")]
        pid: Option<u32>,
        #[arg(long, requires = "set")]
        expected: Option<String>,
    },
    Logs {
        #[command(flatten)]
        target: Target,
        #[arg(long, value_enum, default_value = "service")]
        source: LogSource,
        #[arg(long, default_value_t = 200)]
        tail: usize,
    },
}

#[derive(Clone, ValueEnum)]
enum LogSource {
    Service,
    Stdout,
}

fn cluster(store: &Store, command: ClusterCommand) -> Result<Value> {
    use ClusterCommand::*;
    match command {
        List => {
            let mut rows = Vec::new();
            let mut unavailable = Vec::new();
            for name in store.names()? {
                match store
                    .get(&name)
                    .and_then(|entry| lifecycle::view(&entry, false))
                {
                    Ok(view) => rows.push(view),
                    Err(err) => unavailable.push(json!({"name": name, "error": err.detail()})),
                }
            }
            Ok(json!({"clusters": rows, "unavailable": unavailable}))
        }
        Show { name } => lifecycle::view(&store.get(&name)?, true),
        Events { name } => crate::events::list(&store.get(&name)?),
        Create {
            name,
            options,
            confirm,
        } => lifecycle::view(
            &store.configure(&name, options.settings()?, None, confirm.as_deref())?,
            true,
        ),
        Edit {
            name,
            options,
            confirm,
        } => lifecycle::view(
            &store.configure(&name, options.settings()?, Some(&name), confirm.as_deref())?,
            true,
        ),
        Copy {
            source,
            name,
            confirm,
        } => {
            if name == source {
                return Err(Error::Conflict("Choose a different cluster name".into()));
            }
            lifecycle::view(
                &store.configure(
                    &name,
                    Settings::default(),
                    Some(&source),
                    confirm.as_deref(),
                )?,
                true,
            )
        }
        Deploy { name, confirm } => {
            lifecycle::run(store, &name, Action::Deploy, None, confirm.as_deref())
        }
        Scale {
            name,
            layout,
            confirm,
        } => lifecycle::scale(store, &name, layout.parse()?, confirm.as_deref()),
        Start { name, confirm } => {
            lifecycle::run(store, &name, Action::Start, None, confirm.as_deref())
        }
        Stop { name, confirm } => {
            lifecycle::run(store, &name, Action::Stop, None, confirm.as_deref())
        }
        Delete { name, confirm } => lifecycle::delete(store, &name, confirm.as_deref()),
    }
}

fn pool(store: &Store, command: PoolCommand) -> Result<Value> {
    match command {
        PoolCommand::List { cluster } => {
            let entry = store.get(&cluster)?;
            lifecycle::require_yama(&entry)?;
            Ok(json!({"pools": core::topology(&entry)?.pools}))
        }
        PoolCommand::Show { name, cluster } => {
            crate::model::validate_name(&name)?;
            let entry = store.get(&cluster)?;
            lifecycle::require_yama(&entry)?;
            Ok(json!(core::get_pool(&entry, &name)?))
        }
        PoolCommand::Create {
            name,
            cluster,
            replicas,
            split_keys,
        } => {
            crate::model::validate_name(&name)?;
            let (entry, _guard) = store.exclusive(&cluster)?;
            lifecycle::require_yama(&entry)?;
            let result = core::create_pool(&entry, &name, replicas, &split_keys);
            crate::events::record(
                &entry,
                if result.is_ok() { "success" } else { "error" },
                json!({"kind":"pool", "pool":name,"error":result.as_ref().err().map(ToString::to_string)}),
            );
            Ok(json!(result?))
        }
    }
}

fn instance(store: &Store, command: InstanceCommand) -> Result<Value> {
    use InstanceCommand::*;
    let run = |target: Target, action, confirm: Option<String>| {
        lifecycle::run(
            store,
            &target.cluster,
            action,
            Some(&target.id),
            confirm.as_deref(),
        )
    };
    match command {
        List { cluster } => lifecycle::view(&store.get(&cluster)?, true),
        Start(t) => run(t, Action::Start, None),
        Stop { target, confirm } => run(target, Action::Stop, confirm),
        Restart { target, confirm } => run(target, Action::Restart, confirm),
        Flags {
            target,
            set,
            persist,
            pid,
            expected,
        } => {
            let change = match set {
                Some(spec) => {
                    let (name, value) = spec
                        .split_once('=')
                        .ok_or_else(|| Error::Invalid("Use --set NAME=VALUE".into()))?;
                    Some(crate::runtime::Change {
                        name: name.into(),
                        value: value.into(),
                        persist,
                        pid,
                        expected,
                    })
                }
                None => None,
            };
            crate::runtime::run(store, &target.cluster, &target.id, change)
        }
        Logs {
            target,
            source,
            tail,
        } => lifecycle::logs(
            &store.get(&target.cluster)?,
            &target.id,
            matches!(source, LogSource::Stdout),
            tail,
        ),
    }
}

fn execute(cli: Cli) -> Result<Value> {
    let home = cli
        .home
        .or_else(|| env::var_os("PCTL_HOME").map(PathBuf::from))
        .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join("deployment/pain")))
        .ok_or_else(|| Error::Invalid("Set PCTL_HOME or --home".into()))?;
    let core_dir = cli
        .core_dir
        .or_else(|| env::var_os("PCTL_CORE_DIR").map(PathBuf::from))
        .unwrap_or(env::current_exe()?.with_file_name("."));
    let store = Store::open(home, core_dir)?;
    match cli.command {
        Command::InstallAgent { plan } => crate::agent::install(&store, &plan),
        Command::Version => {
            let release = core::release(&store.core);
            Ok(json!({
                "pctl": env!("CARGO_PKG_VERSION"), "web": rinne::VERSION,
                "core": release.as_ref().ok().and_then(Option::as_ref),
                "core_error": release.as_ref().err().map(Error::detail),
                "default_host": default_ip(), "home": store.home,
            }))
        }
        Command::Package(PackageCommand::List) => Ok(json!({"packages": package::list(&store)?})),
        Command::Package(PackageCommand::Import {
            name,
            url,
            host,
            path,
        }) => {
            let package = match (name, url, host, path) {
                (Some(name), None, None, None) => {
                    package::import(&store, &name, std::io::stdin().lock())
                }
                (None, Some(url), None, None) => package::download(&store, &url),
                (None, None, Some(host), Some(path)) => package::remote(&store, &host, &path),
                _ => {
                    return Err(Error::Invalid(
                        "Specify exactly one source: --name, --url, or --host with --path".into(),
                    ));
                }
            }?;
            Ok(json!(package))
        }
        Command::Machine(MachineCommand::Prepare { machines, confirm }) => {
            let machines: Vec<_> = Machine::parse_list(&machines)?
                .into_iter()
                .map(|(_, m)| m)
                .collect();
            let rows =
                crate::machine::prepare(&store, &machines, "prepare", None, confirm.as_deref())?;
            Ok(json!({"machines": rows}))
        }
        Command::Cluster(cmd) => cluster(&store, cmd),
        Command::Template(cmd) => crate::template::run(&store, cmd),
        Command::Node {
            listen,
            key,
            request,
        } => crate::node::run(&store, listen, &key, serde_json::from_str(&request)?),
        Command::AddOni {
            cluster,
            endpoint,
            location,
            disks,
        } => {
            let (entry, _guard) = store.exclusive(&cluster)?;
            lifecycle::require_yama(&entry)?;
            core::add_oni(&entry, endpoint, &location, disks.as_deref())
        }
        Command::AddDisk {
            cluster,
            oni,
            index,
        } => {
            let (entry, _guard) = store.exclusive(&cluster)?;
            lifecycle::require_yama(&entry)?;
            core::add_disk(&entry, oni, &index)
        }
        Command::Pool(cmd) => pool(&store, cmd),
        Command::Instance(cmd) => instance(&store, cmd),
        Command::Web(cmd) => service::run(&store, cmd),
        Command::Daemon(cmd) => service::run(&store, cmd),
    }
}

fn field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or("-")
}

fn machine_report(rows: &[Value]) -> String {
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

fn human(data: &Value) {
    if let Some(rows) = data["machines"].as_array() {
        println!("{}", machine_report(rows));
    } else if let Some(rows) = data["clusters"].as_array() {
        if let Some(issues) = data["unavailable"].as_array() {
            for item in issues {
                eprintln!(
                    "{}: {}",
                    field(item, "name"),
                    field(&item["error"], "message")
                );
            }
        }
        println!("{:<24} {:<14} {:<12} YAMA", "CLUSTER", "STATE", "RUNNING");
        for row in rows {
            println!(
                "{:<24} {:<14} {:<12} {}",
                field(row, "name"),
                field(row, "state"),
                format!("{}/{}", row["running"], row["total"]),
                field(row, "endpoint")
            );
        }
    } else if let Some(text) = data["text"].as_str() {
        println!("{text}");
    } else if let Some(rows) = data["instances"].as_array() {
        println!(
            "{}   {}   {}",
            field(data, "name"),
            field(data, "state"),
            field(data, "endpoint")
        );
        println!(
            "{:<18} {:<23} {:<9} {:<12} {:<10} HEARTBEAT   REPLICAS   LEADERS",
            "INSTANCE", "ADDRESS", "PID", "HEALTH", "UPTIME"
        );
        for row in rows {
            let pid = row["pid"]
                .as_u64()
                .map(|n| n.to_string())
                .unwrap_or_else(|| "-".into());
            let uptime = row["uptime_seconds"]
                .as_u64()
                .map(|n| format!("{n}s"))
                .unwrap_or_else(|| "-".into());
            let member = &row["membership"];
            let heartbeat = match member["online"].as_bool() {
                Some(true) => "online",
                Some(false) => "offline",
                None => "-",
            };
            println!(
                "{:<18} {:<23} {:<9} {:<12} {:<10} {heartbeat:<11} {:<10} {}",
                field(row, "id"),
                field(row, "endpoint"),
                pid,
                field(row, "health"),
                uptime,
                member["replica_count"]
                    .as_u64()
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "-".into()),
                member["leader_count"]
                    .as_u64()
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "-".into())
            );
        }
        if let Some(members) = data["external_members"].as_array() {
            for member in members {
                println!(
                    "{:<18} {:<23} {:<9} {:<12} {:<10} {:<11} {:<10} {}",
                    format!("external {}", field(&member["node"], "role")),
                    field(&member["node"], "endpoint"),
                    "-",
                    "-",
                    "-",
                    if member["online"] == true {
                        "online"
                    } else {
                        "offline"
                    },
                    member["replica_count"],
                    member["leader_count"]
                );
            }
        }
        let members = rows
            .iter()
            .map(|r| &r["membership"])
            .chain(data["external_members"].as_array().into_iter().flatten());
        for member in members.filter(|m| m["node"]["role"] == "oni") {
            let indexes = |disks: &Value| {
                disks
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|d| d["index"].to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            };
            let node = &member["node"];
            println!(
                "Oni {}   {}   registered=[{}]   reported=[{}]",
                node["id"],
                field(node, "endpoint"),
                indexes(&node["disks"]),
                indexes(&member["reported_disks"])
            );
        }
        if let Some(id) = data["cluster_id"].as_u64() {
            println!(
                "Cluster {id}   initialized={}   pools={}",
                data["initialized"], data["pool_count"]
            );
        }
        for key in ["error", "topology_error"] {
            if let Some(err) = data[key].as_str() {
                eprintln!("{err}");
            }
        }
    } else if let Some(pools) = data["pools"].as_array() {
        println!(
            "{:<24} {:<8} {:<12} REPLICAS",
            "POOL", "READY", "PARTITIONS"
        );
        for pool in pools {
            println!(
                "{:<24} {:<8} {:<12} {}",
                field(pool, "name"),
                pool["ready"],
                pool["partitions"].as_array().map_or(0, Vec::len),
                pool["replica_count"]
            );
        }
    } else if let Some(parts) = data["partitions"].as_array() {
        println!(
            "{}   {}   ready={}   partitions={}   replicas={}",
            field(data, "name"),
            data["id"],
            data["ready"],
            parts.len(),
            data["replica_count"]
        );
        println!(
            "{:<8} {:<24} {:<23} {:<8} PEERS",
            "ID", "RANGE", "LEADER", "ACTIVE"
        );
        for part in parts {
            let value = |key: &str, default: &'static str| {
                part[key]
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .unwrap_or(default)
            };
            let range = format!("[{}, {})", value("start_key", "−∞"), value("end_key", "+∞"));
            let active = part["active_peers"].as_array().map_or(0, Vec::len);
            println!(
                "{:<8} {range:<24} {:<23} {active:<8} {}",
                part["id"],
                value("leader", "-"),
                part["peers"]
            );
        }
    } else if let Some(url) = data["url"].as_str() {
        if let Some(id) = data["manager_id"].as_str() {
            let role = data["role"].as_str().unwrap_or_default();
            println!("pctl daemon ({role})  {url}\nManager ID  {id}");
            if role == "agent" {
                println!("No login. Limit access to the trusted management network.");
            }
            return;
        }
        println!(
            "Pain Console  {url}\nNo login. Anyone with access can deploy executable packages, read logs and delete clusters."
        );
    } else {
        println!("{}", serde_json::to_string_pretty(data).unwrap());
    }
}

pub fn run() -> ExitCode {
    let json_output = env::args_os().any(|s| s == "--json");
    let result = match Cli::try_parse() {
        Ok(cli) => execute(cli),
        Err(e) if !json_output || e.exit_code() == 0 => e.exit(),
        Err(e) => Err(Error::Invalid(e.to_string())),
    };
    match result {
        Ok(data) => {
            if json_output {
                println!(
                    "{}",
                    json!({"api_version": API_VERSION, "ok": true, "data": data})
                );
            } else {
                human(&data);
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            let error = e.detail();
            if json_output {
                println!(
                    "{}",
                    json!({"api_version": API_VERSION,"ok": false, "error": error})
                );
            } else if let Some(rows) = error["machines"].as_array() {
                eprintln!("{}", machine_report(rows));
            } else {
                eprintln!("pctl: {e}");
            }
            ExitCode::FAILURE
        }
    }
}
