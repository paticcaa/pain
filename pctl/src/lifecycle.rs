use crate::core;
use crate::error::{Error, Result, confirm};
use crate::model::{Deployment, Health, Instance, Role, Status, Transition, check_ip, now};
use crate::process;
use crate::store::{Entry, Store, available, lock};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::fs;
use std::process::Command;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Deploy,
    Start,
    Stop,
    Restart,
}

impl Action {
    fn name(self) -> &'static str {
        match self {
            Self::Deploy => "deploy",
            Self::Start => "start",
            Self::Stop => "stop",
            Self::Restart => "restart",
        }
    }
}

fn status(entry: &Entry, instance: &Instance) -> Status {
    let dir = entry.work(instance);
    let endpoint = entry.config.endpoint(instance);
    let mut result = Status {
        instance: instance.clone(),
        endpoint,
        health: Health::Stopped,
        pid: None,
        uptime_seconds: None,
        error: None,
    };
    match process::inspect(&dir, &entry.bin().join(instance.role.binary())) {
        Ok(Some(task)) => {
            result.pid = Some(task.pid);
            result.uptime_seconds = Some(task.uptime);
            if process::healthy(endpoint) {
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

fn statuses(entry: &Entry) -> Vec<Status> {
    // Keep latency bounded when multiple endpoints time out.
    std::thread::scope(|scope| {
        let mut result = Vec::new();
        for batch in entry.config.instances.chunks(8) {
            let handles: Vec<_> = batch
                .iter()
                .map(|i| scope.spawn(move || status(entry, i)))
                .collect();
            result.extend(
                handles
                    .into_iter()
                    .map(|h| h.join().expect("status worker panicked")),
            );
        }
        result
    })
}

pub fn view(entry: &Entry, details: bool) -> Result<Value> {
    let deployment = entry.deployment()?;
    let config = &entry.config;
    let states = statuses(entry);
    let running = states
        .iter()
        .filter(|s| s.health == Health::Running)
        .count();
    let active = states
        .iter()
        .filter(|s| s.pid.is_some() || s.health == Health::Unknown)
        .count();
    let busy = entry.busy()?;
    let interrupted = !busy && deployment.action.is_some();
    let pinned = core::release(&entry.bin())?;
    let failed = !deployment.installed && (deployment.error.is_some() || interrupted);
    let mut state = if busy {
        match deployment.action.as_deref() {
            Some("stop") => "stopping",
            Some("start") => "starting",
            Some("restart") => "restarting",
            None if deployment.installed => "updating",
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
    if (!busy || deployment.action.is_none())
        && states
            .iter()
            .any(|s| s.instance.role == Role::Asura && s.health == Health::Running)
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
    let mut data = json!({
        "name": config.name, "host": config.host, "endpoint": config.asura(),
        "created_at": config.created_at, "state": state, "busy": busy,
        "running": running, "active": active, "total": states.len(),
        "installed": deployment.installed, "editable": !entry.bin().exists() && !busy,
        "stop_warning": stop_warning(entry, &states, None, topology),
        "cluster_id": topology.map(|t| &t.cluster_id),
        "initialized": topology.map(|t| t.initialized),
        "pool_count": topology.map(|t| t.pools.len()),
        "topology_error": topology_error,
        "core": pinned, "directory": entry.dir,
        "error": if interrupted {Some("Previous operation interrupted".into())} else {deployment.error.clone()},
    });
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
            if let Some(transition) = deployment
                .transition
                .as_ref()
                .filter(|t| busy && t.instance == i.id)
            {
                row["transition"] = json!(transition.state);
            }
            row["args"] = json!(core::args(entry, i));
            row["directory"] = json!(entry.work(i));
            let member = topology.and_then(|t| t.member(entry, i));
            if let Some(m) = member {
                managed.insert(m.node.endpoint);
            }
            row["membership"] = json!(member);
            row["stop_warning"] = json!(stop_warning(entry, &states, Some(i), topology));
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

fn start(entry: &Entry, i: &Instance) -> Result<()> {
    let dir = entry.work(i);
    let binary = entry.bin().join(i.role.binary());
    if process::inspect(&dir, &binary)?.is_none() {
        if !available(entry.config.host, i.port) {
            return Err(Error::Conflict(format!(
                "{}: port {} is occupied",
                i.id, i.port
            )));
        }
        let mut command = Command::new(&binary);
        command.args(core::args(entry, i));
        process::spawn(&dir, &mut command)?;
    }
    process::wait_healthy(&dir, &binary, entry.config.endpoint(i))
}

fn stop(entry: &Entry, i: &Instance) -> Result<()> {
    process::stop(&entry.work(i), &entry.bin().join(i.role.binary()))
}

// Clients can preview the impact. Always evaluate it again under the cluster
// lock before a mutation, because the set of healthy peers may have changed.
fn stop_warning(
    entry: &Entry,
    states: &[Status],
    target: Option<&Instance>,
    topology: Option<&core::Topology>,
) -> Option<String> {
    let config = &entry.config;
    let Some(i) = target else {
        let active = states.iter().filter(|s| s.pid.is_some()).count();
        return (active > 0).then(|| {
            format!(
                "将停止集群 {} 的 {active} 个活动进程。Asura 的成员和 Pool 路由、Manusya 的内存数据将丢失。",
                config.name
            )
        });
    };
    if !states
        .iter()
        .any(|s| s.instance.id == i.id && s.pid.is_some())
    {
        return None;
    }
    match i.role {
        Role::Manusya => Some(format!(
            "停止或重启 {} 的 {} 会丢失该进程中的全部内存数据。",
            config.name, i.id
        )),
        Role::Deva => {
            let Some(topology) = topology else {
                return Some(format!(
                    "无法从 Asura 确认 {} 的分片多数派，停止 {} 可能影响可用性。",
                    config.name, i.id
                ));
            };
            let endpoint = config.endpoint(i);
            // RS knows about external replicas as well. Exclude the target and
            // any local failures that the heartbeat timeout has not caught yet.
            let unavailable: HashSet<_> = states
                .iter()
                .filter(|s| {
                    s.instance.role == Role::Deva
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
            (affected > 0).then(|| {
                format!(
                    "停止 {} 的 {} 后，{affected} 个分片将无法维持 Raft 多数派。",
                    config.name, i.id
                )
            })
        }
        Role::Asura => Some(format!(
            "停止或重启 {} 的 {} 会丢失成员和全部 Pool 路由。重新启动后需重新创建 Pool，旧数据无法通过新 Pool 访问。",
            config.name, i.id
        )),
    }
}

struct Operation<'a> {
    entry: &'a Entry,
    progress: Deployment,
}

impl Operation<'_> {
    fn step(&mut self, description: impl Into<String>) -> Result<()> {
        self.progress.transition = None;
        self.progress.steps.push(description.into());
        self.progress.updated_at = now();
        self.entry.save(&self.progress)
    }

    fn transition(&mut self, i: &Instance, starting: bool) -> Result<()> {
        let (label, state) = if starting {
            ("启动", "starting")
        } else {
            ("停止", "stopping")
        };
        self.progress.transition = Some(Transition {
            instance: i.id.clone(),
            state: state.into(),
        });
        self.progress.steps.push(format!("{label} {}", i.id));
        self.progress.updated_at = now();
        self.entry.save(&self.progress)?;
        if starting {
            start(self.entry, i)
        } else {
            stop(self.entry, i)
        }
    }

    fn deploy(&mut self, store: &Store) -> Result<()> {
        let entry = self.entry;
        self.step("检查地址和端口")?;
        check_ip(entry.config.host)?;
        for i in &entry.config.instances {
            if process::inspect(&entry.work(i), &entry.bin().join(i.role.binary()))?.is_none()
                && !available(entry.config.host, i.port)
            {
                return Err(Error::Conflict(format!(
                    "{}: port {} is occupied",
                    i.id, i.port
                )));
            }
        }
        self.step("校验并安装核心程序")?;
        core::install(entry, &store.core)?;
        store.refresh_targets()?;
        self.step("初始化实例目录")?;
        for i in &entry.config.instances {
            fs::create_dir_all(entry.work(i))?;
        }
        self.start_instances(None)?;
        self.step("检查实例健康状态")?;
        if let Some(bad) = statuses(entry).iter().find(|s| s.health != Health::Running) {
            return Err(Error::Failed(format!(
                "{} failed health check",
                bad.instance.id
            )));
        }
        self.progress.installed = true;
        Ok(())
    }

    fn start_instances(&mut self, target: Option<&Instance>) -> Result<()> {
        let entry = self.entry;
        let rs = &entry.config.instances[0];
        let members = &entry.config.instances[1..];
        let requested = |i: &Instance| target.is_none_or(|t| t.id == i.id);
        if requested(rs) {
            self.transition(rs, true)?;
            self.step("发布 Asura 服务发现地址")?;
            core::publish(entry)?;
        }
        // A newly started RS has no members. Register before starting any MS or CS.
        self.step("向 Asura 注册 MS 和 CS")?;
        for i in members.iter().filter(|i| requested(rs) || requested(i)) {
            core::register_member(entry, i)?;
        }
        for i in members.iter().filter(|i| requested(i)) {
            self.transition(i, true)?;
        }

        self.step("等待 MS 和 CS 心跳")?;
        let states = statuses(entry);
        let active: Vec<_> = states.iter().filter(|s| s.pid.is_some()).collect();
        core::wait_for(entry, "member heartbeats", |t| {
            active.iter().all(|s| t.joined(entry, &s.instance))
        })?;
        if active.len() == states.len() {
            self.step("完成集群初始化")?;
            core::initialize(entry)?;
            core::wait_for(entry, "cluster and pool leaders", |t| t.ready(entry))?;
        }
        Ok(())
    }

    fn execute(&mut self, store: &Store, action: Action, target: Option<&Instance>) -> Result<()> {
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
            self.deploy(store)?;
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
    let cleaning_up =
        action == Action::Stop && (previous.error.is_some() || previous.action.is_some());
    if !previous.installed && action != Action::Deploy && !cleaning_up {
        return Err(Error::Conflict("Deploy this cluster first".into()));
    }
    if let Some(i) = target.filter(|_| matches!(action, Action::Start | Action::Restart)) {
        core::check_release(&entry.bin())?;
        if i.role != Role::Asura {
            require_asura(&entry)?;
        }
    }
    if matches!(action, Action::Stop | Action::Restart) {
        let states = statuses(&entry);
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
            .filter(|i| i.role == Role::Deva)
            .filter(|_| {
                states
                    .iter()
                    .any(|s| s.instance.role == Role::Asura && s.health == Health::Running)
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
    let mut op = Operation {
        entry: &entry,
        progress: Deployment {
            installed: previous.installed,
            action: Some(action.name().to_owned()),
            updated_at: now(),
            ..Deployment::default()
        },
    };
    entry.save(&op.progress)?;
    let result = op.execute(store, action, target);
    op.progress.updated_at = now();
    op.progress.action = None;
    op.progress.transition = None;
    op.progress.error = result.as_ref().err().map(ToString::to_string);
    // Stopping partially started processes must not hide a failed deployment.
    if action == Action::Stop && !previous.installed && result.is_ok() {
        op.progress.error = previous
            .error
            .or_else(|| Some("Previous operation interrupted".into()));
        op.progress.steps = previous.steps;
    }
    entry.save(&op.progress)?;
    result?;
    drop(guard);
    view(&entry, true)
}

pub fn require_asura(entry: &Entry) -> Result<()> {
    if !entry.deployment()?.installed
        || status(entry, &entry.config.instances[0]).health != Health::Running
    {
        return Err(Error::Conflict("Deploy and start the cluster first".into()));
    }
    Ok(())
}

pub fn delete(store: &Store, name: &str, confirmation: Option<&str>) -> Result<Value> {
    let _catalog = lock(&store.directory())?;
    let entry = store.get(name)?;
    let _guard = lock(&entry.dir)?;
    for i in &entry.config.instances {
        if process::inspect(&entry.work(i), &entry.bin().join(i.role.binary()))?.is_some() {
            return Err(Error::Conflict(format!("Stop {name} before deleting it")));
        }
    }
    confirm(
        confirmation,
        name,
        format!("永久删除 {} 下的配置、数据和日志", entry.dir.display()),
    )?;
    fs::remove_dir_all(&entry.dir)?;
    drop(_catalog);
    store.refresh_targets()?;
    Ok(json!({"deleted": name}))
}

pub fn logs(entry: &Entry, id: &str, stdout: bool, lines: usize) -> Result<Value> {
    let i = entry.config.instance(id)?;
    let filename = if stdout {
        "stdout.log".into()
    } else {
        format!("{}.log", i.role.binary())
    };
    let text = process::tail(&entry.work(i).join(&filename), lines)?;
    Ok(json!({"name": entry.config.name, "instance": id, "file": filename, "text": text}))
}
