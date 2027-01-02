use crate::core;
use crate::error::{Error, Impact, Result, confirm};
use crate::model::{Health, Instance, Layout, Role, Status};
use crate::store::{Entry, Phase, Store, available, ensure_directory, lock, read_json, write_json};
use crate::{events, machine, node, process};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::fs;
use std::num::NonZeroU32;
use std::process::Command;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Deploy,
    Scale,
    Start,
    Stop,
    Restart,
}

impl Action {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Deploy => "deploy",
            Self::Scale => "scale",
            Self::Start => "start",
            Self::Stop => "stop",
            Self::Restart => "restart",
        }
    }
}

fn inactive(entry: &Entry, instance: &Instance) -> Status {
    Status {
        instance: instance.clone(),
        endpoint: entry.config.endpoint(instance),
        health: Health::Stopped,
        pid: None,
        uptime_seconds: None,
        error: None,
        directory: Default::default(),
        args: core::args(entry, instance, None),
    }
}

// A managed name such as oni-2 is not a node ID. External registrations
// share the same sequence. Keep the assigned ID with the instance on its host.
fn node_id(entry: &Entry, instance: &Instance) -> Result<Option<NonZeroU32>> {
    if instance.role == Role::Yama {
        return Ok(None);
    }
    let path = entry.work(instance).join("node-id.json");
    if path.is_symlink() {
        return Err(Error::Invalid("Unexpected node ID file link".into()));
    }
    read_json(&path)
}

pub(crate) fn local_status(entry: &Entry, instance: &Instance) -> Status {
    let dir = entry.work(instance);
    let mut result = inactive(entry, instance);
    result.directory = dir.clone();
    match node_id(entry, instance) {
        Ok(Some(id)) => result.args = core::args(entry, instance, Some(id)),
        Ok(None) => {}
        Err(error) => {
            // A damaged startup file must not hide a running process or prevent a stop.
            result.args.clear();
            result.error = Some(error.to_string());
        }
    }
    match process::inspect(&dir, &entry.bin().join(instance.role.binary())) {
        Ok(Some(task)) => {
            result.pid = Some(task.pid);
            result.uptime_seconds = Some(task.uptime);
            if process::probe(result.endpoint, core::health_path(instance.role)) {
                result.health = Health::Running;
            } else {
                result.health = Health::Unhealthy;
                result.error = Some("Health check failed".into());
            }
        }
        Ok(None) if dir.join("pid.json").exists() => {
            result.health = Health::Exited;
            result.error = Some("Process exited unexpectedly".into());
        }
        Ok(None) => {}
        Err(e) => {
            result.health = Health::Unknown;
            result.error = Some(e.to_string());
        }
    }
    result
}

fn statuses(entry: &Entry, instances: &[Instance]) -> Vec<Status> {
    // Query a machine once per refresh, regardless of the number of roles on it.
    std::thread::scope(|scope| {
        let mut result: Vec<_> = instances.iter().map(|i| inactive(entry, i)).collect();
        if entry.phase == Phase::Draft && !entry.bin().exists() {
            return result;
        }
        let workers: Vec<_> = node::machines(instances)
            .into_iter()
            .map(|index| (index, scope.spawn(move || node::statuses(entry, index))))
            .collect();
        for (index, job) in workers {
            let response = job.join().expect("machine request panicked");
            for row in result.iter_mut().filter(|s| s.instance.machine == index) {
                match &response {
                    Ok(rows) => {
                        if let Some(status) = rows.iter().find(|s| {
                            s.instance.same_binding(&row.instance) && s.endpoint == row.endpoint
                        }) {
                            *row = status.clone();
                            continue;
                        }
                        row.error = Some(format!("Daemon did not report {}", row.instance.id));
                    }
                    Err(e) => row.error = Some(e.to_string()),
                }
                // The owning daemon has not confirmed the process or startup arguments.
                row.health = Health::Unknown;
                row.args.clear();
            }
        }
        result
    })
}

pub fn view(store: &Store, entry: &Entry, details: bool) -> Result<Value> {
    let progress = store.progress(entry)?;
    let latest = progress.as_ref();
    let executing = latest.is_some_and(|op| op.status == "running");
    let installed = entry.phase == Phase::Installed;
    let config = &entry.config;
    let states = statuses(entry, &entry.config.instances);
    let running = states
        .iter()
        .filter(|s| s.health == Health::Running)
        .count();
    let active = states
        .iter()
        .filter(|s| s.pid.is_some() || s.health == Health::Unknown)
        .count();
    let busy = entry.busy()?;
    let pinned = &entry.pinned;
    let error = latest.and_then(|op| op.error.as_deref());
    let mut state = if busy && !executing {
        "updating"
    } else if busy {
        match latest.map(|op| op.action.as_str()) {
            Some("stop") => "stopping",
            Some("start") => "starting",
            Some("restart") => "restarting",
            Some("scale") => "scaling",
            _ => "deploying",
        }
    } else if !installed && error.is_some() {
        "failed"
    } else if !installed {
        "draft"
    } else if running == states.len() {
        "running"
    } else if states.iter().all(|s| s.health == Health::Stopped) {
        "stopped"
    } else if running > 0 {
        "partial"
    } else {
        "unhealthy"
    };
    let mut topology = None;
    let mut topology_error = None;
    if !executing
        && states
            .iter()
            .any(|s| s.instance.role == Role::Yama && s.health == Health::Running)
    {
        match core::topology(entry) {
            Ok(snapshot) => topology = Some(snapshot),
            Err(err) => topology_error = Some(err.to_string()),
        }
        if state == "running" && !topology.as_ref().is_some_and(|t| t.ready(entry)) {
            state = "unhealthy";
        }
    }
    let topology = topology.as_ref();
    if !busy && installed {
        let observed = states
            .iter()
            .map(|s| (s.instance.id.clone(), s.health))
            .collect();
        events::observe(
            store,
            entry,
            latest.map(|op| op.operation_id.as_str()),
            observed,
        );
    }
    let mut data = json!({
        "name": config.name, "endpoint": config.yama_address(),
        "yama_leader": topology.map(|t| t.header.remote_side),
        "created_at": config.created_at, "state": state, "busy": busy,
        "running": running, "active": active, "total": states.len(),
        "installed": installed, "editable": entry.phase == Phase::Draft && !entry.bin().exists() && !busy,
        "cluster_id": topology.map(|t| &t.cluster_id),
        "initialized": topology.map(|t| t.initialized),
        "pool_count": topology.map(|t| t.pools.len()),
        "topology_error": topology_error,
        "core": pinned, "directory": entry.dir,
        "error": error,
    });
    add_warning(&mut data, stop_warning(entry, &states, None, topology));
    if details {
        data["config"] = json!(config);
        data["pools"] = json!(topology.map(|t| &t.pools));
        let deployment = latest
            .map(|op| {
                store
                    .catalog
                    .operation(&config.deployment_id, &op.operation_id)
            })
            .transpose()?;
        data["deployment"] = json!(deployment);
        data["instances"] = json!(states);
        let mut managed = HashSet::new();
        for (row, i) in data["instances"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .zip(&config.instances)
        {
            if let Some(step) = deployment.as_ref().and_then(|op| op.steps.last())
                && step.status == "running"
                && step.instance.as_ref() == Some(&i.id)
            {
                match step.kind.as_str() {
                    "start" => row["transition"] = json!("starting"),
                    "stop" => row["transition"] = json!("stopping"),
                    _ => {}
                }
            }
            let member = topology.and_then(|t| t.member(entry, i));
            if let Some(m) = member {
                managed.insert(m.node.endpoint);
            }
            row["membership"] = json!(member);
            add_warning(row, stop_warning(entry, &states, Some(i), topology));
        }
        data["external_members"] = json!(topology.map(|t| {
            t.nodes
                .iter()
                .filter(|m| !managed.contains(&m.node.endpoint))
                .collect::<Vec<_>>()
        }));
    }
    Ok(data)
}

pub(crate) fn start_local(
    entry: &Entry,
    i: &Instance,
    bootstrap: bool,
    registered: Option<NonZeroU32>,
) -> Result<()> {
    let dir = entry.work(i);
    let binary = entry.bin().join(i.role.binary());
    let saved = node_id(entry, i)?;
    if let Some(id) = registered {
        if i.role == Role::Yama || saved.is_some_and(|old| old != id) {
            return Err(Error::Conflict(format!("Unexpected node ID for {}", i.id)));
        }
        if saved.is_none() {
            ensure_directory(&dir)?;
            write_json(&dir.join("node-id.json"), &id)?;
        }
    } else if i.role != Role::Yama && saved.is_none() {
        return Err(Error::Conflict(format!("Start Yama to register {}", i.id)));
    }
    let wait = || {
        process::wait_healthy(
            &dir,
            &binary,
            entry.config.endpoint(i),
            core::health_path(i.role),
        )
    };
    if process::inspect(&dir, &binary)?.is_none() {
        if !available(*entry.config.endpoint(i).ip(), i.port) {
            return Err(Error::Conflict(format!(
                "{}: port {} is occupied",
                i.id, i.port
            )));
        }
        let mut command = Command::new(&binary);
        command.args(core::args(entry, i, registered.or(saved)));
        if i.role == Role::Yama
            && let Some(endpoint) = events::otlp::endpoint(entry.home())
        {
            let config = &entry.config;
            command
                .env("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", endpoint)
                .env("OTEL_SERVICE_NAME", i.role.binary())
                .env(
                    "OTEL_RESOURCE_ATTRIBUTES",
                    format!(
                        "pain.deployment.id={},pain.cluster.id={},service.instance.id={}",
                        config.deployment_id, config.cluster_id, i.id
                    ),
                );
        }
        if i.role == Role::Yama && bootstrap {
            command.arg("--pain_yama_create_if_missing");
        }
        // stdout.log is append-only. Keep output from this attempt only, and
        // return it in the same response even when the launcher is a worker.
        let path = dir.join("stdout.log");
        let offset = path.symlink_metadata().map_or(0, |meta| meta.len());
        return process::spawn(&dir, &mut command)
            .and_then(|_| wait())
            .map_err(|error| {
                match process::tail_from(
                    &path,
                    process::STARTUP_LINES,
                    offset,
                    process::STARTUP_BYTES as u64,
                ) {
                    Ok(output) if !output.is_empty() => Error::Startup {
                        message: error.to_string(),
                        output,
                    },
                    _ => error,
                }
            });
    }
    wait()
}

pub(crate) fn stop_local(entry: &Entry, i: &Instance) -> Result<()> {
    process::stop(&entry.work(i), &entry.bin().join(i.role.binary()))
}

fn add_warning(data: &mut Value, impact: Option<Impact>) {
    data["stop_warning"] = json!(impact.as_ref().map(ToString::to_string));
    data["stop_impact"] = json!(impact);
}

// Process health estimates quorum for startup and stop warnings. Only the
// elected leader can confirm that the group is serving requests.
fn has_yama_quorum(entry: &Entry, states: &[Status], stopping: Option<&Instance>) -> bool {
    let running = states
        .iter()
        .filter(|s| {
            s.instance.role == Role::Yama
                && s.health == Health::Running
                && stopping.is_none_or(|i| i.id != s.instance.id)
        })
        .count();
    running > entry.config.yamas().len() / 2
}

// Clients can preview the impact. Always evaluate it again under the cluster
// lock before a mutation, because the set of healthy peers may have changed.
fn stop_warning(
    entry: &Entry,
    states: &[Status],
    target: Option<&Instance>,
    topology: Option<&core::Topology>,
) -> Option<Impact> {
    let config = &entry.config;
    let Some(i) = target else {
        let active = states.iter().filter(|s| s.pid.is_some()).count();
        return (active > 0).then(|| Impact::StopCluster {
            cluster: config.name.clone(),
            active,
        });
    };
    if !states
        .iter()
        .any(|s| s.instance.id == i.id && s.pid.is_some())
    {
        return None;
    }
    let cluster = config.name.clone();
    let instance = i.id.clone();
    match i.role {
        Role::Oni => Some(Impact::StopOni { cluster, instance }),
        Role::Asura => {
            let Some(topology) = topology else {
                return Some(Impact::UnknownQuorum { cluster, instance });
            };
            let endpoint = config.endpoint(i);
            // Yama knows about external replicas as well. Exclude the target and
            // any local failures that the heartbeat timeout has not caught yet.
            let unavailable: HashSet<_> = states
                .iter()
                .filter(|s| {
                    s.instance.role == Role::Asura
                        && (s.health != Health::Running || s.endpoint == endpoint)
                })
                .map(|s| s.endpoint)
                .collect();
            let affected = topology
                .pools
                .iter()
                .flat_map(|p| &p.partitions)
                .filter(|part| {
                    part.peers.contains(&endpoint)
                        && part
                            .active_peers
                            .iter()
                            .filter(|peer| !unavailable.contains(peer))
                            .count()
                            <= part.peers.len() / 2
                })
                .count();
            (affected > 0).then_some(Impact::LoseQuorum {
                cluster,
                instance,
                affected,
            })
        }
        Role::Yama if config.yamas().len() == 1 => Some(Impact::StopYama { cluster, instance }),
        Role::Yama if has_yama_quorum(entry, states, Some(i)) => {
            Some(Impact::StopYamaReplica { cluster, instance })
        }
        Role::Yama => Some(Impact::LoseYamaQuorum { cluster, instance }),
    }
}

struct Operation<'a> {
    entry: &'a Entry,
    store: &'a Store,
    id: String,
    step_no: i32,
}

impl Operation<'_> {
    fn step<T>(
        &mut self,
        kind: &str,
        instance: Option<&str>,
        work: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.step_no += 1;
        self.store
            .catalog
            .start_step(&self.id, self.step_no, kind, instance)?;
        let result = work();
        // If this write fails, stop here. Recovery will check the real node
        // state instead of assuming the command was never delivered.
        self.store
            .catalog
            .end_step(&self.id, self.step_no, result.as_ref().err())?;
        if result.is_err() {
            events::finish(self.store, self.entry, &self.id);
        }
        result
    }

    fn start(&mut self, i: &Instance, node_id: Option<NonZeroU32>) -> Result<()> {
        let entry = self.entry;
        let op = node::Operation::Start {
            id: i.id.clone(),
            revision: entry.config.revision,
            bootstrap: entry.phase != Phase::Installed && i.role == Role::Yama,
            node_id,
        };
        self.step("start", Some(&i.id), || {
            node::call(entry, i.machine, op).map(|_| ())
        })
    }

    fn stop(&mut self, i: &Instance) -> Result<()> {
        let entry = self.entry;
        let op = node::Operation::Stop { id: i.id.clone() };
        self.step("stop", Some(&i.id), || {
            node::call(entry, i.machine, op).map(|_| ())
        })
    }

    fn deploy(&mut self, plan: machine::Preparation) -> Result<()> {
        let entry = self.entry;
        let store = self.store;
        self.step("bootstrap", None, || {
            let prepared = plan.apply(store, Some(entry))?;
            if machine::bindings(prepared)? != entry.config.machines {
                return Err(Error::Conflict(
                    "Prepared machine identities changed".into(),
                ));
            }
            Ok(())
        })?;
        self.step("checkPorts", None, || {
            node::preflight(entry, &entry.config.instances)
        })?;
        self.step("install", None, || {
            core::install(entry, store)?;
            store.refresh_targets()
        })?;
        self.distribute(&entry.config.instances)?;
        self.start_instances(None)?;
        self.step("health", None, || {
            if let Some(bad) = statuses(entry, &entry.config.instances)
                .iter()
                .find(|s| s.health != Health::Running)
            {
                return Err(Error::Failed(format!(
                    "{} failed health check",
                    bad.instance.id
                )));
            }
            Ok(())
        })
    }

    fn distribute(&mut self, instances: &[Instance]) -> Result<()> {
        let entry = self.entry;
        self.step("distribute", None, || node::distribute(entry, instances))
    }

    fn start_members(&mut self, members: &[Instance]) -> Result<()> {
        let entry = self.entry;
        let ids = self.step("register", None, || {
            members
                .iter()
                .map(|i| core::register_member(entry, i))
                .collect::<Result<Vec<_>>>()
        })?;
        for (i, id) in members.iter().zip(ids) {
            self.start(i, Some(id))?;
        }
        Ok(())
    }

    fn start_instances(&mut self, target: Option<&Instance>) -> Result<()> {
        let entry = self.entry;
        let yamas = entry.config.yamas();
        let previous = if let Some(i) = target.filter(|i| i.role != Role::Yama) {
            if !statuses(entry, yamas).iter().any(serving_yama) {
                // The daemon can restart a registered member using its saved ID.
                return self.start(i, None);
            }
            let previous = core::topology(entry)?;
            self.start_members(std::slice::from_ref(i))?;
            previous
        } else {
            for yama in target.map_or(yamas, std::slice::from_ref) {
                self.start(yama, None)?;
            }
            // Allow a stopped group to recover one replica at a time.
            if target.is_some() && !has_yama_quorum(entry, &statuses(entry, yamas), None) {
                return Ok(());
            }
            let previous = self.step("publish", None, || core::publish(entry))?;
            if target.is_none() {
                // Registration is idempotent, including recovery after partial deployment.
                self.start_members(&entry.config.instances[yamas.len()..])?;
            }
            previous
        };
        let all_active = self.step("heartbeats", None, || {
            let states = statuses(entry, &entry.config.instances);
            let active: Vec<_> = states.iter().filter(|s| s.pid.is_some()).collect();
            core::wait_for(entry, "member heartbeats", |t| {
                active
                    .iter()
                    .all(|s| t.joined(entry, &s.instance, previous.member(entry, &s.instance)))
            })?;
            Ok(active.len() == states.len())
        })?;
        if all_active {
            self.step("initialize", None, || {
                core::initialize(entry)?;
                core::wait_for(entry, "cluster and pool leaders", |t| t.ready(entry))
            })?;
        }
        Ok(())
    }
}

fn serving_yama(status: &Status) -> bool {
    status.instance.role == Role::Yama
        && status.health == Health::Running
        && process::healthy(status.endpoint)
}

// A daemon may have completed its last command even if the caller vanished.
// A missing snapshot is repairable by distribution. An unreachable daemon or
// a live Yama belonging to another cluster must stop the retry.
fn recheck(entry: &Entry) -> Result<()> {
    for index in node::machines(&entry.config.instances) {
        for status in node::statuses(entry, index)? {
            if status.health == Health::Unknown {
                return Err(Error::Conflict(format!(
                    "Cannot verify identity of {}",
                    status.instance.id
                )));
            }
            if serving_yama(&status) {
                core::topology(entry)?;
            }
        }
    }
    Ok(())
}

pub fn run(
    store: &Store,
    name: &str,
    action: Action,
    id: Option<&str>,
    confirmation: Option<&str>,
) -> Result<Value> {
    let (entry, guard) = store.exclusive(name)?;
    let target = id.map(|id| entry.config.instance(id)).transpose()?;
    let previous = store.catalog.latest(&entry)?;
    let cleaning_up =
        action == Action::Stop && previous.as_ref().is_some_and(|op| op.error.is_some());
    if entry.phase != Phase::Installed && action != Action::Deploy && !cleaning_up {
        return Err(Error::Conflict("Deploy this cluster first".into()));
    }
    let plan = (target.is_none() && action != Action::Stop)
        .then(|| {
            machine::plan(
                store,
                &entry.config.hosts(),
                (action.name(), &entry.config),
                confirmation,
            )
        })
        .transpose()?;
    if previous.is_some_and(|op| op.status == "interrupted") {
        recheck(&entry)?;
    }
    if target.is_some() && matches!(action, Action::Start | Action::Restart) {
        core::check_release(&entry.bin())?;
    }
    if matches!(action, Action::Stop | Action::Restart) {
        let states = statuses(&entry, &entry.config.instances);
        if let Some(bad) = states
            .iter()
            .find(|s| s.health == Health::Unknown && target.is_none_or(|i| i.id == s.instance.id))
        {
            return Err(Error::Conflict(format!(
                "Cannot verify identity of {}",
                bad.instance.id
            )));
        }
        let topology = target
            .filter(|i| i.role == Role::Asura)
            .filter(|_| {
                states
                    .iter()
                    .any(|s| s.instance.role == Role::Yama && s.health == Health::Running)
            })
            .and_then(|_| core::topology(&entry).ok());
        if let Some(warning) = stop_warning(&entry, &states, target, topology.as_ref()) {
            confirm(
                confirmation,
                target.map_or(name, |i| i.id.as_str()),
                warning,
            )?;
        }
    }
    perform(store, &entry, action, id, |op| {
        if let Some(plan) = plan {
            return op.deploy(plan);
        }
        if let Some(i) = target {
            if action != Action::Stop {
                // Repair a missed snapshot before stopping a running instance.
                op.distribute(std::slice::from_ref(i))?;
            }
            if matches!(action, Action::Stop | Action::Restart) {
                op.stop(i)?;
            }
            if action != Action::Stop {
                op.start_instances(Some(i))?;
            }
        } else {
            for i in entry.config.instances.iter().rev() {
                op.stop(i)?;
            }
        }
        Ok(())
    })?;
    drop(guard);
    view(store, &store.get(name)?, true)
}

pub fn scale(
    store: &Store,
    name: &str,
    layout: Layout,
    confirmation: Option<&str>,
) -> Result<Value> {
    let (mut entry, guard) = store.exclusive(name)?;
    if store
        .catalog
        .latest(&entry)?
        .is_some_and(|op| op.status == "interrupted")
    {
        recheck(&entry)?;
    }
    require_yama(&entry)?;
    let topology = core::topology(&entry)?;
    if !topology.initialized {
        return Err(Error::Conflict(
            "Initialize the cluster before scaling".into(),
        ));
    }
    // Offline external registrations still own their endpoints.
    let registered = topology.nodes.iter().map(|m| m.node.endpoint);
    let added = store.expand(&mut entry, layout, registered, confirmation)?;
    perform(store, &entry, Action::Scale, None, |op| {
        op.step("targets", None, || store.refresh_targets())?;
        op.distribute(&added)?;
        op.start_members(&added)?;
        op.step("heartbeats", None, || {
            core::wait_for(&entry, "new member heartbeats", |t| {
                added.iter().all(|i| t.joined(&entry, i, None))
            })
        })
    })?;
    drop(guard);
    view(store, &entry, true)
}

fn perform(
    store: &Store,
    entry: &Entry,
    action: Action,
    instance: Option<&str>,
    execute: impl FnOnce(&mut Operation) -> Result<()>,
) -> Result<()> {
    let mut op = Operation {
        entry,
        store,
        id: store.catalog.begin(&entry.config, action, instance)?,
        step_no: 0,
    };
    events::record(
        store,
        entry,
        events::Event {
            operation_id: Some(&op.id),
            instance,
            attributes: json!({"action":action.name()}),
            ..events::Event::new("begin", "info", instance.unwrap_or(&entry.config.name))
        },
    );
    execute(&mut op)?;
    let install =
        (action == Action::Deploy && entry.phase != Phase::Installed).then_some(&entry.config);
    store.catalog.complete(&op.id, install)?;
    events::finish(store, entry, &op.id);
    Ok(())
}

pub fn require_yama(entry: &Entry) -> Result<()> {
    if entry.phase != Phase::Installed {
        return Err(Error::Conflict("Deploy and start the cluster first".into()));
    }
    // A stopped instance's address might now belong to an unrelated process.
    if !statuses(entry, entry.config.yamas())
        .iter()
        .any(serving_yama)
    {
        return Err(Error::Conflict(
            "No managed Yama leader is available. Check the replicas and quorum".into(),
        ));
    }
    Ok(())
}

pub(crate) fn require_stopped(entry: &Entry, i: &Instance) -> Result<()> {
    if process::inspect(&entry.work(i), &entry.bin().join(i.role.binary()))?.is_some() {
        return Err(Error::Conflict(format!(
            "Stop {} before moving or deleting its deployment",
            entry.config.name
        )));
    }
    Ok(())
}

pub fn delete(store: &Store, name: &str, confirmation: Option<&str>) -> Result<Value> {
    let (entry, _guard) = store.lock_entry(name)?;
    let machines = node::machines(&entry.config.instances);
    let distributed = entry.pinned.is_some() || entry.bin().exists();
    if distributed {
        for &index in &machines {
            if node::statuses(&entry, index)?
                .iter()
                .any(|s| s.pid.is_some() || s.health == Health::Unknown)
            {
                let host = entry.config.machines[index].machine.host;
                return Err(Error::Conflict(format!(
                    "Stop {name} on {host} before deleting it"
                )));
            }
        }
    }
    confirm(
        confirmation,
        name,
        Impact::DeleteCluster {
            directory: entry.dir.display().to_string(),
        },
    )?;
    if entry.phase != Phase::Deleting {
        store.catalog.transition(&entry.config, Phase::Deleting)?;
    }
    if distributed {
        for index in machines {
            node::call(&entry, index, node::Operation::Delete)?;
        }
    }
    let catalog = lock(&store.directory())?;
    fs::remove_dir_all(&entry.dir)?;
    store.catalog.remove(&entry.config)?;
    drop(catalog);
    store.refresh_targets()?;
    Ok(json!({"deleted": name}))
}

pub fn logs(entry: &Entry, id: &str, stdout: bool, lines: usize) -> Result<Value> {
    let i = entry.config.instance(id)?;
    node::call(
        entry,
        i.machine,
        node::Operation::Logs {
            id: id.to_owned(),
            stdout,
            lines,
        },
    )
}

pub(crate) fn local_logs(entry: &Entry, i: &Instance, stdout: bool, lines: usize) -> Result<Value> {
    let filename = if stdout {
        "stdout.log".into()
    } else {
        format!("{}.log", i.role.binary())
    };
    let text = process::tail(&entry.work(i).join(&filename), lines)?;
    Ok(json!({"name": entry.config.name, "instance": i.id, "file": filename, "text": text}))
}
