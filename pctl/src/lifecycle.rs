use crate::core;
use crate::error::{Error, Impact, Result, confirm};
use crate::model::{
    Deployment, Health, Instance, Layout, Role, Status, Step, TimedStep, check_ip, now_ms,
};
use crate::store::{Entry, Store, available, lock};
use crate::{events, flags, node, process};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fs;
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
    fn name(self) -> &'static str {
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
        args: core::args(entry, instance, Default::default()),
    }
}

pub fn local_status(entry: &Entry, instance: &Instance) -> Status {
    let dir = entry.work(instance);
    let mut result = inactive(entry, instance);
    result.directory = dir.clone();
    match flags::instance_values(entry, instance) {
        Ok(values) if !values.is_empty() => result.args = core::args(entry, instance, values),
        Ok(_) => {}
        Err(error) => {
            // A damaged override must not hide a running process or prevent a stop.
            result.args.clear();
            result.error = Some(error.to_string());
        }
    }
    match process::inspect(&dir, &entry.bin().join(instance.role.binary())) {
        Ok(Some(task)) => {
            result.pid = Some(task.pid);
            result.uptime_seconds = Some(task.uptime);
            if process::healthy(result.endpoint) {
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
        let mut workers = HashMap::new();
        if entry.bin().exists() {
            for addr in node::machines(entry, instances) {
                workers.insert(addr, scope.spawn(move || node::statuses(entry, addr)));
            }
        }
        let mut result: Vec<_> = instances.iter().map(|i| inactive(entry, i)).collect();
        let local: Vec<_> = instances
            .iter()
            .enumerate()
            .filter(|(_, i)| entry.config.remote(i).is_none())
            .collect();
        for batch in local.chunks(8) {
            let jobs: Vec<_> = batch
                .iter()
                .map(|&(index, i)| (index, scope.spawn(move || local_status(entry, i))))
                .collect();
            for (index, job) in jobs {
                result[index] = job.join().expect("status worker panicked");
            }
        }
        for (addr, job) in workers {
            let response = job.join().expect("machine request panicked");
            for row in result
                .iter_mut()
                .filter(|s| entry.config.remote(&s.instance) == Some(addr))
            {
                match &response {
                    Ok(rows) => {
                        if let Some(remote) = rows
                            .iter()
                            .find(|s| s.instance == row.instance && s.endpoint == row.endpoint)
                        {
                            *row = remote.clone();
                        }
                    }
                    Err(e) => {
                        row.health = Health::Unknown;
                        // Only the owning worker knows this instance's restart overrides.
                        row.args.clear();
                        row.error = Some(e.to_string());
                    }
                }
            }
        }
        result
    })
}

pub fn view(entry: &Entry, details: bool) -> Result<Value> {
    let mut deployment = entry.deployment()?;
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
    let interrupted = !busy && deployment.active();
    if interrupted {
        deployment.interrupt();
    }
    let pinned = core::release(&entry.bin())?;
    let failed = !deployment.installed && deployment.error.is_some();
    let mut state = if busy && !deployment.active() {
        "updating"
    } else if busy {
        match deployment.action.as_deref() {
            Some("stop") => "stopping",
            Some("start") => "starting",
            Some("restart") => "restarting",
            Some("scale") => "scaling",
            _ => "deploying",
        }
    } else if failed {
        "failed"
    } else if !deployment.installed {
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
    if (!busy || !deployment.active())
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
    if !busy && deployment.installed && !interrupted {
        let observed = states
            .iter()
            .map(|s| {
                let online = topology
                    .and_then(|t| t.member(entry, &s.instance))
                    .map(|m| m.online);
                (s.instance.id.clone(), (s.health, online))
            })
            .collect();
        events::observe(entry, observed);
    }
    let mut data = json!({
        "name": config.name, "endpoint": config.yama(),
        "created_at": config.created_at, "state": state, "busy": busy,
        "running": running, "active": active, "total": states.len(),
        "installed": deployment.installed, "editable": !entry.bin().exists() && !busy,
        "cluster_id": topology.map(|t| &t.cluster_id),
        "initialized": topology.map(|t| t.initialized),
        "pool_count": topology.map(|t| t.pools.len()),
        "topology_error": topology_error,
        "core": pinned, "directory": entry.dir,
        "error": deployment.error,
    });
    add_warning(&mut data, stop_warning(entry, &states, None, topology));
    if details {
        data["config"] = json!(config);
        data["pools"] = json!(topology.map(|t| &t.pools));
        data["deployment"] = json!(deployment);
        data["instances"] = json!(states);
        let mut managed = HashSet::new();
        for (row, i) in data["instances"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .zip(&config.instances)
        {
            if busy && deployment.active() {
                match deployment.last() {
                    Some(Step::Start(id)) if *id == i.id => row["transition"] = json!("starting"),
                    Some(Step::Stop(id)) if *id == i.id => row["transition"] = json!("stopping"),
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

pub fn start_local(entry: &Entry, i: &Instance, bootstrap: bool) -> Result<()> {
    let dir = entry.work(i);
    let binary = entry.bin().join(i.role.binary());
    if process::inspect(&dir, &binary)?.is_none() {
        if !available(*entry.config.endpoint(i).ip(), i.port) {
            return Err(Error::Conflict(format!(
                "{}: port {} is occupied",
                i.id, i.port
            )));
        }
        let mut command = Command::new(&binary);
        command.args(core::args(entry, i, flags::instance_values(entry, i)?));
        if i.role == Role::Yama && bootstrap {
            command.arg("--pain_yama_create_if_missing");
        }
        // stdout.log is append-only. Keep output from this attempt only, and
        // return it in the same response even when the launcher is a worker.
        let path = dir.join("stdout.log");
        let offset = path.symlink_metadata().map_or(0, |meta| meta.len());
        return process::spawn(&dir, &mut command)
            .and_then(|_| process::wait_healthy(&dir, &binary, entry.config.endpoint(i)))
            .map_err(|error| match process::tail_from(&path, 40, offset, 8192) {
                Ok(output) if !output.is_empty() => Error::Startup {
                    message: error.to_string(),
                    output,
                },
                _ => error,
            });
    }
    process::wait_healthy(&dir, &binary, entry.config.endpoint(i))
}

pub fn stop_local(entry: &Entry, i: &Instance) -> Result<()> {
    process::stop(&entry.work(i), &entry.bin().join(i.role.binary()))
}

fn add_warning(data: &mut Value, impact: Option<Impact>) {
    data["stop_warning"] = json!(impact.as_ref().map(ToString::to_string));
    data["stop_impact"] = json!(impact);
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
        Role::Yama => Some(Impact::StopYama { cluster, instance }),
    }
}

struct Operation<'a> {
    entry: &'a Entry,
    progress: Deployment,
}

impl Operation<'_> {
    fn step(&mut self, step: Step) -> Result<()> {
        self.progress.steps.push(TimedStep {
            step,
            started_at_ms: now_ms(),
        });
        self.entry.save(&self.progress)
    }

    fn transition(&mut self, i: &Instance, starting: bool) -> Result<()> {
        self.step(if starting {
            Step::Start(i.id.clone())
        } else {
            Step::Stop(i.id.clone())
        })?;
        let bootstrap = !self.progress.installed && i.role == Role::Yama;
        if let Some(addr) = self.entry.config.remote(i) {
            let id = i.id.clone();
            let op = if starting {
                node::Operation::Start { id, bootstrap }
            } else {
                node::Operation::Stop { id }
            };
            node::call(self.entry, addr, op)?;
            Ok(())
        } else if starting {
            start_local(self.entry, i, bootstrap)
        } else {
            stop_local(self.entry, i)
        }
    }

    fn deploy(&mut self, store: &Store, action: Action, confirmation: Option<&str>) -> Result<()> {
        let entry = self.entry;
        self.step(Step::CheckPorts)?;
        for i in entry
            .config
            .instances
            .iter()
            .filter(|i| entry.config.remote(i).is_none())
        {
            check_ip(*entry.config.endpoint(i).ip())?;
            if process::inspect(&entry.work(i), &entry.bin().join(i.role.binary()))?.is_none()
                && !available(*entry.config.endpoint(i).ip(), i.port)
            {
                return Err(Error::Conflict(format!(
                    "{}: port {} is occupied",
                    i.id, i.port
                )));
            }
        }
        crate::daemon::ensure(store)?;
        if entry
            .config
            .instances
            .iter()
            .any(|i| entry.config.remote(i).is_some())
        {
            self.step(Step::Bootstrap)?;
            node::preflight(entry, &entry.config.instances, action.name(), confirmation)?;
        }
        self.step(Step::Install)?;
        core::install(entry, store)?;
        store.refresh_targets()?;
        self.step(Step::Directories)?;
        for i in &entry.config.instances {
            if entry.config.remote(i).is_none() {
                fs::create_dir_all(entry.work(i))?;
            }
        }
        self.distribute(&entry.config.instances)?;
        self.start_instances(None)?;
        self.step(Step::Health)?;
        if let Some(bad) = statuses(entry, &entry.config.instances)
            .iter()
            .find(|s| s.health != Health::Running)
        {
            return Err(Error::Failed(format!(
                "{} failed health check",
                bad.instance.id
            )));
        }
        self.progress.installed = true;
        Ok(())
    }

    fn distribute(&mut self, instances: &[Instance]) -> Result<()> {
        if instances
            .iter()
            .any(|i| self.entry.config.remote(i).is_some())
        {
            self.step(Step::Distribute)?;
            node::distribute(self.entry, instances)?;
        }
        Ok(())
    }

    fn start_members(&mut self, register: &[Instance], start: &[Instance]) -> Result<()> {
        self.step(Step::Register)?;
        for i in register {
            core::register_member(self.entry, i)?;
        }
        for i in start {
            self.transition(i, true)?;
        }
        self.step(Step::Heartbeats)
    }

    fn start_instances(&mut self, target: Option<&Instance>) -> Result<()> {
        let entry = self.entry;
        let yama = &entry.config.instances[0];
        let members = &entry.config.instances[1..];
        if let Some(i) = target.filter(|i| i.role != Role::Yama) {
            let member = std::slice::from_ref(i);
            self.start_members(member, member)?;
        } else {
            self.transition(yama, true)?;
            self.step(Step::Publish)?;
            core::publish(entry)?;
            // Registration is idempotent, including recovery after partial deployment.
            self.start_members(members, if target.is_some() { &[] } else { members })?;
        }
        let states = statuses(entry, &entry.config.instances);
        let active: Vec<_> = states.iter().filter(|s| s.pid.is_some()).collect();
        core::wait_for(entry, "member heartbeats", |t| {
            active.iter().all(|s| t.joined(entry, &s.instance))
        })?;
        if active.len() == states.len() {
            self.step(Step::Initialize)?;
            core::initialize(entry)?;
            core::wait_for(entry, "cluster and pool leaders", |t| t.ready(entry))?;
        }
        Ok(())
    }

    fn execute(
        &mut self,
        store: &Store,
        action: Action,
        target: Option<&Instance>,
        confirmation: Option<&str>,
    ) -> Result<()> {
        if let Some(i) = target {
            if action == Action::Stop || action == Action::Restart {
                self.transition(i, false)?;
            }
            if action == Action::Start || action == Action::Restart {
                self.start_instances(Some(i))?;
            }
        } else if action == Action::Stop {
            for i in self.entry.config.instances.iter().rev() {
                self.transition(i, false)?;
            }
        } else {
            self.deploy(store, action, confirmation)?;
        }
        Ok(())
    }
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
    let previous = entry.deployment()?;
    let cleaning_up = action == Action::Stop && (previous.error.is_some() || previous.active());
    if !previous.installed && action != Action::Deploy && !cleaning_up {
        return Err(Error::Conflict("Deploy this cluster first".into()));
    }
    if let Some(i) = target.filter(|_| matches!(action, Action::Start | Action::Restart)) {
        core::check_release(&entry.bin())?;
        if i.role != Role::Yama {
            require_yama(&entry)?;
        }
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
    perform(&entry, previous, action, id, |op| {
        op.execute(store, action, target, confirmation)
    })?;
    drop(guard);
    view(&entry, true)
}

pub fn scale(
    store: &Store,
    name: &str,
    layout: Layout,
    confirmation: Option<&str>,
) -> Result<Value> {
    let (mut entry, guard) = store.exclusive(name)?;
    require_yama(&entry)?;
    let topology = core::topology(&entry)?;
    if !topology.initialized {
        return Err(Error::Conflict(
            "Initialize the cluster before scaling".into(),
        ));
    }
    crate::daemon::ensure(store)?;
    // Offline external registrations still own their endpoints.
    let registered = topology.nodes.iter().map(|m| m.node.endpoint);
    let added = store.expand(&mut entry, layout, registered, confirmation)?;
    perform(&entry, entry.deployment()?, Action::Scale, None, |op| {
        op.step(Step::Targets)?;
        store.refresh_targets()?;
        op.distribute(&added)?;
        op.start_members(&added, &added)?;
        core::wait_for(&entry, "new member heartbeats", |t| {
            t.cluster_id == topology.cluster_id && added.iter().all(|i| t.joined(&entry, i))
        })
    })?;
    drop(guard);
    view(&entry, true)
}

fn perform(
    entry: &Entry,
    mut previous: Deployment,
    action: Action,
    instance: Option<&str>,
    execute: impl FnOnce(&mut Operation) -> Result<()>,
) -> Result<()> {
    if previous.active() {
        previous.interrupt();
        events::finish(entry, &previous);
    }
    let mut op = Operation {
        entry,
        progress: Deployment {
            installed: previous.installed,
            action: Some(action.name().to_owned()),
            instance: instance.map(String::from),
            started_at_ms: now_ms(),
            ..Deployment::default()
        },
    };
    entry.save(&op.progress)?;
    let result = execute(&mut op);
    // A request for approval is a preview, not a failed deployment.
    if matches!(&result, Err(Error::Confirmation { .. })) {
        entry.save(&previous)?;
        return result;
    }
    op.progress.finished_at_ms = Some(now_ms());
    op.progress.error = result.as_ref().err().map(ToString::to_string);
    if let Err(Error::Startup { output, .. }) = &result {
        op.progress.output = Some(output.clone());
    }
    // Stopping partially started processes must not hide a failed deployment.
    if action == Action::Stop && !previous.installed && result.is_ok() {
        entry.save(&previous)?;
    } else {
        entry.save(&op.progress)?;
    }
    events::finish(entry, &op.progress);
    result
}

pub fn require_yama(entry: &Entry) -> Result<()> {
    if !entry.deployment()?.installed
        || statuses(entry, &entry.config.instances[..1])[0].health != Health::Running
    {
        return Err(Error::Conflict("Deploy and start the cluster first".into()));
    }
    Ok(())
}

pub fn require_stopped(entry: &Entry, i: &Instance) -> Result<()> {
    if process::inspect(&entry.work(i), &entry.bin().join(i.role.binary()))?.is_some() {
        return Err(Error::Conflict(format!(
            "Stop {} before moving or deleting its deployment",
            entry.config.name
        )));
    }
    Ok(())
}

pub fn delete(store: &Store, name: &str, confirmation: Option<&str>) -> Result<Value> {
    let (entry, _guard) = store.exclusive(name)?;
    for i in &entry.config.instances {
        if entry.config.remote(i).is_none() {
            require_stopped(&entry, i)?;
        }
    }
    let remotes = node::machines(&entry, &entry.config.instances);
    if entry.bin().exists() {
        for &addr in &remotes {
            if node::statuses(&entry, addr)?
                .iter()
                .any(|s| s.pid.is_some() || s.health == Health::Unknown)
            {
                return Err(Error::Conflict(format!(
                    "Stop {name} on {addr} before deleting it"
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
    if entry.bin().exists() {
        for addr in remotes {
            node::call(&entry, addr, node::Operation::Delete)?;
        }
    }
    let catalog = lock(&store.directory())?;
    fs::remove_dir_all(&entry.dir)?;
    drop(catalog);
    store.refresh_targets()?;
    Ok(json!({"deleted": name}))
}

pub fn logs(entry: &Entry, id: &str, stdout: bool, lines: usize) -> Result<Value> {
    let i = entry.config.instance(id)?;
    if let Some(addr) = entry.config.remote(i) {
        return node::call(
            entry,
            addr,
            node::Operation::Logs {
                id: id.to_owned(),
                stdout,
                lines,
            },
        );
    }
    local_logs(entry, i, stdout, lines)
}

pub fn local_logs(entry: &Entry, i: &Instance, stdout: bool, lines: usize) -> Result<Value> {
    let filename = if stdout {
        "stdout.log".into()
    } else {
        format!("{}.log", i.role.binary())
    };
    let text = process::tail(&entry.work(i).join(&filename), lines)?;
    Ok(json!({"name": entry.config.name, "instance": i.id, "file": filename, "text": text}))
}
