//! The adapter for the Pain binary distribution. Keep gflags, sad's JSON
//! format and the supported core contract out of the generic lifecycle code.
use crate::error::{Error, Result};
use crate::model::{Instance, Release, Role};
use crate::store::{Entry, read_json};
use serde_json::Value;
use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::net::SocketAddrV4;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const MANIFEST: &str = "pain-core.json";
const MANAGEMENT_API: u32 = 1;

pub fn release(dir: &Path) -> Result<Option<Release>> {
    read_json(&dir.join(MANIFEST))
}

pub fn check_release(dir: &Path) -> Result<Release> {
    let release = release(dir)?.ok_or_else(|| {
        Error::Failed(format!(
            "No {MANIFEST} in {}. Install the core package or set PCTL_CORE_DIR.",
            dir.display()
        ))
    })?;
    if release.management_api != MANAGEMENT_API {
        return Err(Error::Conflict(format!(
            "Core {} requires management API {}, this pctl supports {}",
            release.version, release.management_api, MANAGEMENT_API
        )));
    }
    for name in ["asura", "deva", "manusya", "sad"] {
        let file = dir.join(name);
        if !file.is_file() || file.metadata()?.permissions().mode() & 0o111 == 0 {
            return Err(Error::Failed(format!(
                "Missing or non-executable {}",
                file.display()
            )));
        }
    }
    Ok(release)
}

/// Once published, the cluster owns its binaries. Installing a different
/// release next to pctl affects only future deployments.
pub fn install(entry: &Entry, source: &Path) -> Result<()> {
    if entry.bin().exists() {
        check_release(&entry.bin())?;
        return Ok(());
    }
    let source_release = check_release(source)?;
    let stage = entry.dir.join(".staging");
    fs::create_dir_all(&stage)?;
    for name in ["asura", "deva", "manusya", "sad", MANIFEST] {
        fs::copy(source.join(name), stage.join(name))?;
    }
    if source_release != check_release(&stage)? || check_release(source)? != source_release {
        return Err(Error::Conflict(
            "Core distribution changed during install".into(),
        ));
    }
    fs::rename(stage, entry.bin())?;
    Ok(())
}

pub fn args(entry: &Entry, instance: &Instance) -> Vec<String> {
    let mut args = vec![
        format!(
            "--{}={}",
            instance.role.listen_flag(),
            entry.config.endpoint(instance)
        ),
        "--log_level=info".into(),
        format!(
            "--base_tracer_otlp_http_exporter_enable={}",
            entry.config.tracing
        ),
    ];
    if instance.role == Role::Deva {
        args.push(format!("--rsm_conf={}", entry.config.peer_list()));
    }
    args
}

fn sad(entry: &Entry, args: &[&str]) -> Result<Value> {
    let mut cmd = Command::new(entry.bin().join("sad"));
    cmd.args(["--log-level", "error"]);
    if !entry.config.tracing {
        cmd.arg("--no-trace-export");
    }
    let mut child = cmd
        .args(args)
        .current_dir(&entry.dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let stdout = child.stdout.take().expect("piped stdout");
    let output = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout
            .take(1024 * 1024)
            .read_to_end(&mut bytes)
            .map(|_| bytes)
    });
    let deadline = Instant::now() + Duration::from_secs(if args[0] == "deva" { 4 } else { 12 });
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Error::Failed(format!("sad {} timed out", args[1])));
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    let bytes = output
        .join()
        .map_err(|_| Error::Failed("Could not read sad output".into()))??;
    let data: Value = serde_json::from_slice(&bytes).map_err(|_| {
        Error::Failed(format!(
            "sad {} returned invalid JSON ({status}). Check sad.log",
            args[1]
        ))
    })?;
    if !status.success() || data["header"]["status"].as_i64() != Some(0) {
        let message = data["header"]["message"]
            .as_str()
            .unwrap_or("invalid response");
        return Err(Error::Failed(format!("sad {}: {message}", args[1])));
    }
    Ok(data)
}

pub fn leader(entry: &Entry) -> Result<SocketAddrV4> {
    let data = sad(
        entry,
        &["deva", "leader", "--peers", &entry.config.peer_list()],
    )?;
    data["leader"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .filter(|addr| entry.config.peers().contains(addr))
        .ok_or_else(|| Error::Failed("No known Deva leader".into()))
}

pub fn wait_for_leader(entry: &Entry) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match leader(entry) {
            Ok(_) => return Ok(()),
            Err(e) if Instant::now() >= deadline => return Err(e),
            Err(_) => std::thread::sleep(Duration::from_millis(400)),
        }
    }
}

fn registered(entry: &Entry) -> Result<HashSet<SocketAddrV4>> {
    let data = sad(
        entry,
        &[
            "asura",
            "list-deva",
            "--host",
            &entry.config.asura().to_string(),
        ],
    )?;
    let mut addresses = HashSet::new();
    if let Some(servers) = data.get("deva_servers") {
        for server in servers
            .as_array()
            .ok_or_else(|| Error::Failed("Invalid deva_servers".into()))?
        {
            let ip = server["ip"].as_str().and_then(|s| s.parse().ok());
            let port = server["port"].as_u64().and_then(|p| p.try_into().ok());
            let addr = ip
                .zip(port)
                .map(|(ip, port)| SocketAddrV4::new(ip, port))
                .ok_or_else(|| Error::Failed("Invalid registered Deva endpoint".into()))?;
            if !addresses.insert(addr) {
                return Err(Error::Conflict(format!(
                    "Duplicate Deva registration: {addr}"
                )));
            }
        }
    }
    Ok(addresses)
}

pub fn reconcile(entry: &Entry) -> Result<()> {
    // register-deva generates a new UUID on every call. Always re-read before
    // retrying so a lost response cannot result in duplicate registrations.
    let known = registered(entry)?;
    let expected: HashSet<_> = entry.config.peers().into_iter().collect();
    for missing in expected.difference(&known) {
        let data = sad(
            entry,
            &[
                "asura",
                "register-deva",
                "--host",
                &entry.config.asura().to_string(),
                "--ip",
                &missing.ip().to_string(),
                "--port",
                &missing.port().to_string(),
            ],
        )?;
        let result = &data["results"][0];
        if !result.is_object() || result["code"].as_i64().unwrap_or(0) != 0 {
            return Err(Error::Failed(format!(
                "Failed to register {missing}: {result}"
            )));
        }
    }
    if registered(entry)? != expected {
        return Err(Error::Conflict(
            "Asura's registrations differ from the configured Deva peers".into(),
        ));
    }
    Ok(())
}
