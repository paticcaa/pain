//! Exercise the actual CLI contract without a Pain install, SSH or Docker.
use serde_json::{Value, json};
use std::fs::{self, File};
use std::net::{Ipv4Addr, TcpListener};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use tempfile::TempDir;

struct Catalog {
    home: TempDir,
    host: String,
}

impl Drop for Catalog {
    fn drop(&mut self) {
        if self.home.path().join("daemon/pid.json").exists() {
            let _ = self.command().args(["daemon", "stop"]).output();
        }
    }
}

impl Catalog {
    fn new() -> Self {
        // Parallel catalogs also probe the same default Pain ports. Keep
        // those real TCP binds separate from each other and the test agents.
        static NEXT: AtomicU32 = AtomicU32::new(Ipv4Addr::new(127, 1, 0, 1).to_bits());
        Self {
            home: tempfile::tempdir().unwrap(),
            host: Ipv4Addr::from_bits(NEXT.fetch_add(1, Ordering::Relaxed)).to_string(),
        }
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pctl"));
        cmd.env("PCTL_HOME", self.home.path())
            .env("PCTL_CORE_DIR", self.home.path().join("core"))
            .env(
                "LD_PRELOAD",
                std::env::var_os("PCTL_TEST_HOST").expect("run ./z.py test test_pctl"),
            )
            .env("TEST_ACCOUNT", self.home.path());
        cmd
    }

    fn run(&self, args: &[&str], success: bool) -> Value {
        let output = self.command().arg("--json").args(args).output().unwrap();
        let response: Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|_| panic!("Invalid response to {args:?}: {output:?}"));
        assert_eq!(response["api_version"], 2);
        assert_eq!(response["ok"], success, "{args:?}: {response}");
        assert_eq!(output.status.success(), success);
        assert!(output.stderr.is_empty(), "unexpected stderr: {output:?}");
        response
    }

    fn ok(&self, args: &[&str]) -> Value {
        self.run(args, true)["data"].take()
    }

    fn fails(&self, args: &[&str], code: &str) -> Value {
        let mut result = self.run(args, false);
        assert_eq!(result["error"]["code"], code, "{args:?}: {result}");
        result["error"].take()
    }

    fn database(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.home.path().join("pctl.sqlite3")).unwrap()
    }

    fn draft(&self) -> Value {
        self.ok(&["cluster", "create", "dev", "--machine", &self.host])
    }
}

#[test]
fn version_reports_the_running_cli_without_a_core() {
    let version = Catalog::new().ok(&["version"]);
    let manifest: toml::Table = toml::from_str(include_str!("../../Cargo.toml")).unwrap();
    assert_eq!(
        version["pctl"],
        manifest["workspace"]["package"]["version"]
            .as_str()
            .unwrap()
    );
    assert_eq!(version["build"].as_str().unwrap().len(), 64);
    assert!(version.get("web").is_none());
    assert!(version["core"].is_null());
}

#[test]
fn cluster_ids_survive_edits_and_are_not_recycled() {
    let cat = Catalog::new();
    let first = cat.draft()["config"]["cluster_id"].as_u64().unwrap();
    assert!(first > 0);
    let edited = cat.ok(&["cluster", "edit", "dev", "--asuras", "1"]);
    assert_eq!(edited["config"]["cluster_id"], first);
    let copy = cat.ok(&["cluster", "copy", "dev", "copy"]);
    let copied = copy["config"]["cluster_id"].as_u64().unwrap();
    assert!(copied > first);
    for name in ["dev", "copy"] {
        cat.ok(&["cluster", "delete", name, "--confirm", name]);
    }
    assert!(cat.draft()["config"]["cluster_id"].as_u64().unwrap() > copied);
    let db = cat.database();
    db.execute("UPDATE catalog SET last_cluster_id=0", [])
        .unwrap();
    cat.fails(&["cluster", "copy", "dev", "stale"], "operation_failed");
    db.execute("UPDATE catalog SET last_cluster_id=4294967295", [])
        .unwrap();
    let exhausted = cat.fails(&["cluster", "copy", "dev", "full"], "conflict");
    assert_eq!(exhausted["status"], 20009);
    let last: u32 = db
        .query_row("SELECT last_cluster_id FROM catalog", [], |r| r.get(0))
        .unwrap();
    assert_eq!(last, u32::MAX);
    db.execute("DELETE FROM catalog", []).unwrap();
    cat.fails(&["cluster", "copy", "dev", "missing"], "conflict");
}

#[test]
fn invalid_input_returns_structured_errors_without_creating_clusters() {
    let cat = Catalog::new();
    cat.fails(&["cluster", "show", "missing"], "not_found");
    cat.fails(&["cluster", "edit", "missing"], "not_found");
    cat.fails(
        &["cluster", "create", "dev", "--unknown"],
        "invalid_argument",
    );
    for name in [
        "",
        ".",
        "../data",
        "-x",
        "_x",
        "dev/a",
        "a b",
        "dev;ls",
        &"a".repeat(49),
    ] {
        cat.fails(&["cluster", "create", name], "invalid_argument");
    }
    for (arg, value) in [
        ("--machine", "0.0.0.0"),
        ("--machine", "192.0.2.1"),
        ("--yamas", "0"),
        ("--yamas", "2"),
        ("--yamas", "4"),
        ("--yamas", "6"),
        ("--asuras", "0"),
        ("--onis", "65"),
        ("--port", "asura-4=8010"),
        ("--port", "bad"),
        ("--machine", "127.0.0.1:80"),
        ("--machine", "203.0.113.5:8080"),
        ("--machine", "node-:8080"),
        ("--machine", "a;b:8080"),
        ("--place", "asura-1=not-an-ip"),
        ("--place", "asura-1=203.0.113.5"),
        ("--package", "../path"),
    ] {
        cat.fails(
            &["cluster", "create", "dev", arg, value],
            "invalid_argument",
        );
    }
    cat.fails(
        &[
            "cluster",
            "create",
            "dev",
            "--port",
            "asura-1=0",
            "--port",
            "asura-1=0",
        ],
        "invalid_argument",
    );
    assert_eq!(
        cat.ok(&["cluster", "list"])["clusters"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn yama_replicas_share_one_peer_list_and_copy_with_fresh_ports() {
    let cat = Catalog::new();
    let draft = cat.ok(&[
        "cluster",
        "create",
        "dev",
        "--machine",
        &cat.host,
        "--yamas",
        "3",
        "--port",
        "yama-2=9123",
    ]);
    assert!(draft["yama_leader"].is_null());
    assert_eq!(draft["instances"][1]["port"], 9123);
    let edited = cat.ok(&["cluster", "edit", "dev", "--yamas", "5"]);
    let copy = cat.ok(&["cluster", "copy", "dev", "copy"]);
    for (config, count) in [(&draft, 3), (&edited, 5), (&copy, 5)] {
        let instances = config["instances"].as_array().unwrap();
        let peers = instances[..count]
            .iter()
            .map(|i| i["endpoint"].as_str().unwrap())
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(config["endpoint"], format!("list://{peers}"));
        for (index, row) in instances.iter().enumerate() {
            let flag = if index < count {
                assert_eq!(row["id"], format!("yama-{}", index + 1));
                format!("--pain_yama_raft_peers={peers}")
            } else {
                let role = row["role"].as_str().unwrap();
                format!(
                    "--pain_{role}_cluster_id={}",
                    config["config"]["cluster_id"]
                )
            };
            assert!(row["args"].as_array().unwrap().contains(&json!(flag)));
        }
    }
    assert_ne!(edited["endpoint"], copy["endpoint"]);
    assert_eq!(edited["instances"][1]["port"], 9123);
    let single = cat.ok(&["cluster", "edit", "dev", "--yamas", "1"]);
    assert_eq!(single["endpoint"], draft["instances"][0]["endpoint"]);
}

#[test]
fn machines_reserve_endpoints_and_copies_preserve_role_placement() {
    let cat = Catalog::new();
    let manager = cat.ok(&["daemon", "start"])["manager_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let worker = |host: &str| {
        let home = Catalog::new();
        let addr = TcpListener::bind((host, 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string();
        home.ok(&[
            "daemon",
            "start",
            "--listen",
            &addr,
            "--manager-id",
            &manager,
        ]);
        (home, addr)
    };
    let (_first, east) = worker("127.0.0.2");
    let (_second, west) = worker("127.0.0.3");
    let draft = cat.ok(&[
        "cluster",
        "create",
        "east",
        "--machine",
        &east,
        "--machine",
        &west,
        "--place",
        "yama-1=127.0.0.3",
        "--place",
        "asura-2=127.0.0.3",
        "--port",
        "asura-1=8001",
        "--port",
        "asura-2=8001",
    ]);
    assert_eq!(draft["endpoint"], "127.0.0.3:8201");
    assert_eq!(draft["instances"][1]["endpoint"], "127.0.0.2:8001");
    assert_eq!(draft["instances"][2]["endpoint"], "127.0.0.3:8001");
    assert_eq!(draft["instances"][3]["endpoint"], "127.0.0.2:8002");
    assert_eq!(draft["instances"][4]["machine"], 0);
    for invalid in [
        ["--machine", "127.0.0.3:8080", "--machine", "127.0.0.3:8081"],
        ["--machine", "127.0.0.1", "--machine", "10.0.0.2:8080"],
        ["--machine", "127.0.0.1", "--machine", "127.0.0.1"],
        ["--place", "oni-1=127.0.0.2", "--place", "oni-1=127.0.0.3"],
    ] {
        let mut args = vec!["cluster", "edit", "east"];
        args.extend(invalid);
        cat.fails(&args, "invalid_argument");
    }
    let occupied = format!("asura-2={}", west.split_once(':').unwrap().1);
    for spec in [occupied.as_str(), "asura-3=8001"] {
        cat.fails(&["cluster", "edit", "east", "--port", spec], "conflict");
    }
    assert_eq!(
        cat.ok(&["cluster", "show", "east"])["config"],
        draft["config"]
    );
    let copy = cat.ok(&["cluster", "copy", "east", "west"]);
    assert_ne!(
        copy["config"]["deployment_id"],
        draft["config"]["deployment_id"]
    );
    assert_eq!(copy["config"]["machines"], draft["config"]["machines"]);
    for (index, original) in draft["instances"].as_array().unwrap().iter().enumerate() {
        let instance = &copy["instances"][index];
        assert_eq!(instance["machine"], original["machine"]);
        assert_ne!(instance["port"], original["port"]);
    }
    assert!(!cat.home.path().join("nodes").exists());
}

#[test]
fn cluster_config_requires_a_deployment_id_and_explicit_placement() {
    let cat = Catalog::new();
    let draft = cat.draft();
    assert!(!cat.home.path().join("clusters/dev/cluster.toml").exists());
    assert_eq!(draft["config"]["schema"], 5);
    assert_eq!(draft["config"]["revision"], 1);
    assert_eq!(draft["config"]["machines"][0]["host"], cat.host);
    assert_eq!(
        draft["config"]["machines"][0]["machine_id"],
        cat.ok(&["daemon", "status"])["machine_id"]
    );
    for key in [
        "deployment_id",
        "cluster_id",
        "machines",
        "machine",
        "machine_id",
    ] {
        let mut incomplete = draft["config"].clone();
        if matches!(key, "machine" | "machine_id") {
            let table = if key == "machine" {
                "instances"
            } else {
                "machines"
            };
            incomplete[table].as_array_mut().unwrap()[0]
                .as_object_mut()
                .unwrap()
                .remove(key);
        } else {
            incomplete.as_object_mut().unwrap().remove(key);
        }
        assert!(serde_json::from_value::<pctl_control::model::Cluster>(incomplete).is_err());
    }
}

#[test]
fn draft_is_editable_and_copy_uses_fresh_ports_and_directories() {
    let cat = Catalog::new();
    let first = cat.draft();
    assert_eq!(first["state"], "draft");
    assert_eq!(first["active"], 0);
    assert_eq!(first["total"], 5);
    cat.fails(&["cluster", "create", "dev"], "conflict");
    cat.fails(&["cluster", "start", "dev"], "conflict");
    cat.fails(&["cluster", "stop", "dev"], "conflict");
    cat.fails(&["cluster", "copy", "dev", "dev"], "conflict");
    let edited = cat.ok(&[
        "cluster",
        "edit",
        "dev",
        "--asuras",
        "1",
        "--onis",
        "2",
        "--tracing",
        "true",
    ]);
    assert_eq!(edited["total"], 4);
    assert_eq!(
        edited["config"]["deployment_id"],
        first["config"]["deployment_id"]
    );
    assert_eq!(edited["endpoint"], first["endpoint"]);
    let copy = cat.ok(&["cluster", "copy", "dev", "test_1"]);
    assert_eq!(copy["total"], edited["total"]);
    assert_eq!(copy["config"]["tracing"], true);
    assert_ne!(copy["directory"], edited["directory"]);
    for row in copy["instances"].as_array().unwrap() {
        assert!(row["pid"].is_null());
        assert!(
            edited["instances"]
                .as_array()
                .unwrap()
                .iter()
                .all(|r| r["port"] != row["port"])
        );
    }
    let reserved = format!("yama-1={}", copy["instances"][0]["port"]);
    cat.fails(&["cluster", "edit", "dev", "--port", &reserved], "conflict");
    assert_eq!(
        cat.ok(&["cluster", "show", "dev"])["config"],
        edited["config"]
    );
}

#[test]
fn conflicting_ports_and_locks_preserve_the_previous_draft() {
    let cat = Catalog::new();
    let old = cat.draft();
    let listener = TcpListener::bind((cat.host.as_str(), 0)).unwrap();
    let spec = format!("asura-1={}", listener.local_addr().unwrap().port());
    cat.fails(&["cluster", "edit", "dev", "--port", &spec], "conflict");
    let same = format!("asura-1={}", old["instances"][0]["port"]);
    cat.fails(&["cluster", "edit", "dev", "--port", &same], "conflict");
    let lock = File::open(cat.home.path().join("clusters/dev")).unwrap();
    lock.try_lock().unwrap();
    cat.fails(&["cluster", "edit", "dev", "--asuras", "1"], "conflict");
    cat.fails(&["cluster", "deploy", "dev"], "conflict");
    cat.fails(
        &["cluster", "delete", "dev", "--confirm", "dev"],
        "conflict",
    );
    assert_eq!(cat.ok(&["cluster", "show", "dev"])["busy"], true);
    drop(lock);
    assert_eq!(cat.ok(&["cluster", "show", "dev"])["config"], old["config"]);
}

#[test]
fn missing_or_incompatible_core_fails_before_any_instance_starts() {
    let cat = Catalog::new();
    cat.draft();
    assert_eq!(cat.ok(&["daemon", "status"])["healthy"], true);
    cat.fails(&["cluster", "deploy", "dev"], "operation_failed");
    let manager = cat.ok(&["daemon", "status"]);
    assert_eq!(manager["role"], "daemon");
    assert_eq!(manager["healthy"], true);
    assert_eq!(cat.ok(&["web", "status"])["running"], false);
    fs::create_dir(cat.home.path().join("core")).unwrap();
    fs::write(
        cat.home.path().join("core/pain-core.json"),
        r#"{"version":"future","management_api":42}"#,
    )
    .unwrap();
    cat.fails(&["cluster", "deploy", "dev"], "conflict");
    let failed = cat.ok(&["cluster", "show", "dev"]);
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["editable"], true);
    assert_eq!(failed["active"], 0);
    assert!(failed["error"].as_str().unwrap().contains("42"));
    assert!(!cat.home.path().join("clusters/dev/bin").exists());
    let repaired = cat.ok(&["cluster", "edit", "dev", "--asuras", "1"]);
    assert_eq!(repaired["state"], "draft");
    assert!(repaired["error"].is_null());
    let history = cat.ok(&["cluster", "events", "dev"]);
    let events = history["events"].as_array().unwrap();
    assert_eq!(events[0]["kind"], "edit");
    assert_eq!(events.last().unwrap()["kind"], "create");
    let failures: Vec<_> = events.iter().filter(|e| e["level"] == "error").collect();
    assert_eq!(failures.len(), 2);
    let detail = |event: &Value| {
        cat.ok(&[
            "cluster",
            "operation",
            "dev",
            event["operation_id"].as_str().unwrap(),
        ])
    };
    assert_eq!(detail(failures[0]), failed["deployment"]);
    assert_eq!(failures[0]["attributes"]["action"], "deploy");
    assert_eq!(failures[0]["attributes"]["status"], "failed");
    assert!(failures[0].get("operation").is_none());
    assert!(
        detail(failures[1])["error"]
            .as_str()
            .unwrap()
            .contains("pain-core.json")
    );
    let list = cat.ok(&["cluster", "operations", "dev", "--limit", "1"]);
    assert_eq!(
        list["operations"][0]["operation_id"],
        failures[0]["operation_id"]
    );
    let cursor = list["next_cursor"].as_str().unwrap();
    let older = cat.ok(&["cluster", "operations", "dev", "--cursor", cursor]);
    assert_eq!(
        older["operations"][0]["operation_id"],
        failures[1]["operation_id"]
    );
    assert!(older["next_cursor"].is_null());
    cat.fails(
        &["cluster", "operations", "dev", "--limit", "0"],
        "invalid_argument",
    );
    cat.fails(
        &["cluster", "operations", "dev", "--cursor", "bad"],
        "invalid_argument",
    );
    cat.ok(&["cluster", "show", "dev"]);
    let poll = cat.ok(&[
        "cluster",
        "events",
        "dev",
        "--after",
        history["checkpoint"].as_str().unwrap(),
    ]);
    assert_eq!(poll["events"], json!([]));
    assert_eq!(
        history["events"],
        cat.ok(&["cluster", "events", "dev"])["events"]
    );
}

#[test]
fn event_pages_follow_a_deployment_even_across_cli_restarts() {
    let cat = Catalog::new();
    let config = cat.draft();
    let events = |opts: &[&str]| cat.ok(&[&["cluster", "events", "dev"][..], opts].concat());
    let edit = || cat.ok(&["cluster", "edit", "dev", "--asuras", "1"]);
    let db = cat.database();
    // The API must preserve every digit past JavaScript's safe integer range.
    db.execute("UPDATE clusters SET last_event_id=9007199254740992", [])
        .unwrap();
    edit();
    let page = events(&[
        "--since", "30m", "--source", "pctl", "--level", "success", "--object", "dev", "--limit",
        "1",
    ]);
    assert_eq!(page["deployment_id"], config["config"]["deployment_id"]);
    assert_eq!(page["events"][0]["id"], "9007199254740993");
    let cursor = page["next_cursor"].as_str().unwrap();
    edit();
    let last = events(&["--cursor", cursor]);
    assert_eq!(last["events"][0]["kind"], "create");
    assert_eq!(last["from_ms"], page["from_ms"]);
    assert!(last["next_cursor"].is_null());
    let checkpoint = last["checkpoint"].as_str().unwrap();
    let delta = events(&["--after", checkpoint]);
    assert_eq!(delta["events"][0]["id"], "9007199254740994");
    assert!(delta["next_cursor"].is_null());
    assert!(!cat.home.path().join("clusters/dev/events.json").exists());

    for invalid in [
        vec!["--limit", "0"],
        vec!["--limit", "501"],
        vec!["--since", "0d"],
        vec!["--since", "30s"],
        vec!["--since", "18446744073709551615h"],
        vec!["--since", "1", "--until", "1"],
        vec!["--level", "unknown"],
        vec!["--kind", ""],
        vec!["--cursor", "bad!"],
        vec!["--cursor", cursor, "--after", checkpoint],
        vec!["--after", checkpoint, "--source", "pctl"],
        vec!["--after", cursor],
        vec!["--cursor", checkpoint],
    ] {
        cat.fails(
            &[&["cluster", "events", "dev"][..], &invalid].concat(),
            "invalid_argument",
        );
    }
    cat.ok(&["cluster", "delete", "dev", "--confirm", "dev"]);
    cat.draft();
    for (option, token) in [("--cursor", cursor), ("--after", checkpoint)] {
        cat.fails(
            &["cluster", "events", "dev", option, token],
            "cursor_expired",
        );
    }
    cat.ok(&["daemon", "stop"]);
    let fresh = events(&[]);
    assert_ne!(fresh["deployment_id"], page["deployment_id"]);
    assert_eq!(fresh["events"].as_array().unwrap().len(), 1);
    assert_eq!(fresh["events"][0]["id"], "1");
}

#[test]
fn event_retention_uses_receipt_time_and_rejects_invalid_settings() {
    let cat = Catalog::new();
    let path = cat.home.path().join("pctl.toml");
    let set =
        |days: &str| fs::write(&path, format!("[events]\nretention_days = {days}\n")).unwrap();
    set("30");
    cat.draft();
    let db = cat.database();
    db.execute(
        "UPDATE events SET received_ms=received_ms-345600000, time_ms=1",
        [],
    )
    .unwrap();
    let args = ["cluster", "events", "dev"];
    assert_eq!(cat.ok(&args)["events"][0]["time_ms"], 1);
    set("3");
    let short = cat.ok(&["cluster", "events", "dev", "--since", "7d"]);
    assert_eq!(short["events"], json!([]));
    assert_eq!(short["history_limited"], true);
    for invalid in ["0", "-1", "1.5", "'7d'", "9223372036854775807"] {
        set(invalid);
        cat.fails(&args, "invalid_argument");
    }
    set("7");
    assert_eq!(cat.ok(&args)["events"][0]["id"], "1");
    set("3");
    cat.ok(&["cluster", "edit", "dev", "--asuras", "1"]);
    set("90");
    assert_eq!(cat.ok(&args)["events"].as_array().unwrap().len(), 1);
    assert_eq!(
        db.query_row("SELECT event_id FROM events", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn package_import_requires_one_unambiguous_source() {
    let cat = Catalog::new();
    for options in [
        vec![],
        vec!["--host", "build"],
        vec!["--path", "/file.tgz"],
        vec!["--url", "file:///file.tgz"],
        vec!["--name", "file.tgz", "--url", "http://example.org/file.tgz"],
        vec![
            "--url",
            "http://example.org",
            "--host",
            "build",
            "--path",
            "/file.tgz",
        ],
    ] {
        let mut args = vec!["package", "import"];
        args.extend(options);
        cat.fails(&args, "invalid_argument");
    }
    assert_eq!(
        cat.ok(&["package", "list"])["packages"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn delete_requires_an_exact_confirmation_and_only_removes_the_target() {
    let cat = Catalog::new();
    let draft = cat.draft();
    cat.ok(&["cluster", "copy", "dev", "prod"]);
    let warning = cat.fails(&["cluster", "delete", "dev"], "confirmation_required");
    assert_eq!(warning["confirm"], "dev");
    assert_eq!(warning["impact"]["kind"], "delete_cluster");
    assert_eq!(warning["impact"]["directory"], draft["directory"]);
    assert!(warning["reason"].as_str().unwrap().contains("永久删除"));
    cat.fails(
        &["cluster", "delete", "dev", "--confirm", "prod"],
        "confirmation_required",
    );
    assert_eq!(
        cat.ok(&["cluster", "delete", "dev", "--confirm", "dev"])["deleted"],
        "dev"
    );
    cat.fails(&["cluster", "show", "dev"], "not_found");
    assert_eq!(cat.ok(&["cluster", "list"])["clusters"][0]["name"], "prod");
}

#[test]
fn invalid_layout_or_symlink_cannot_hide_or_modify_a_valid_cluster() {
    let cat = Catalog::new();
    cat.draft();
    cat.ok(&["cluster", "copy", "dev", "future"]);
    cat.database()
        .execute(
            "UPDATE instances SET instance_id='invalid' WHERE instance_id='yama-1'
        AND deployment_id=(SELECT deployment_id FROM clusters WHERE name='future')",
            [],
        )
        .unwrap();
    let list = cat.ok(&["cluster", "list"]);
    assert_eq!(list["clusters"][0]["name"], "dev");
    assert_eq!(list["unavailable"][0]["name"], "future");
    cat.fails(
        &["cluster", "delete", "future", "--confirm", "future"],
        "invalid_argument",
    );
    std::os::unix::fs::symlink(
        cat.home.path(),
        cat.home.path().join("clusters/dev/asura-1"),
    )
    .unwrap();
    cat.fails(
        &["instance", "logs", "asura-1", "--cluster", "dev"],
        "invalid_argument",
    );
    cat.fails(
        &["cluster", "delete", "dev", "--confirm", "dev"],
        "invalid_argument",
    );
    assert!(cat.home.path().join("clusters/dev").is_dir());
}

#[test]
fn instance_logs_only_expose_permitted_files() {
    let cat = Catalog::new();
    let draft = cat.draft();
    let logs = ["instance", "logs", "asura-1", "--cluster", "dev"];
    cat.fails(&logs, "not_found");
    // Populate only the daemon's deployment, without installing a core.
    let node = cat
        .home
        .path()
        .join("nodes")
        .join(draft["config"]["deployment_id"].as_str().unwrap());
    fs::create_dir_all(&node).unwrap();
    fs::write(
        node.join("cluster.json"),
        serde_json::to_vec(&draft["config"]).unwrap(),
    )
    .unwrap();
    assert_eq!(cat.ok(&logs)["text"], "");
    let dir = node.join("asura-1");
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("asura.log"), "first\nsecond\nthird\n").unwrap();
    fs::write(dir.join("stdout.log"), "hello").unwrap();
    assert_eq!(
        cat.ok(&[logs.as_slice(), &["--tail", "2"]].concat())["text"],
        "second\nthird"
    );
    assert_eq!(
        cat.ok(&[logs.as_slice(), &["--source", "stdout"]].concat())["text"],
        "hello"
    );
    cat.fails(
        &[logs.as_slice(), &["--tail", "0"]].concat(),
        "invalid_argument",
    );
    cat.fails(
        &[logs.as_slice(), &["--source", "../cluster.toml"]].concat(),
        "invalid_argument",
    );
    cat.fails(
        &["instance", "logs", "../dev", "--cluster", "dev"],
        "not_found",
    );
}

#[test]
fn role_flags_resolve_once_and_survive_edit_and_copy_without_a_core() {
    let cat = Catalog::new();
    let template = r#"{"asura":{"pain_asura_log_level":"warn","pain_asura_raft_snapshot_interval_s":"60"},"yama":{"pain_yama_heartbeat_interval_ms":"700"}}"#;
    let saved = cat.ok(&[
        "template",
        "create",
        "quiet",
        "--roles",
        r#"[{"yama":1,"asura":3,"oni":1}]"#,
        "--flags",
        template,
    ]);
    let values = &saved["templates"][0]["flags"];
    let overrides =
        r#"{"asura":{"pain_asura_log_level":"debug"},"yama":{"pain_yama_log_level":"error"}}"#;
    let draft = cat.ok(&[
        "cluster",
        "create",
        "dev",
        "--machine",
        &cat.host,
        "--template-flags",
        &values.to_string(),
        "--flags",
        overrides,
    ]);
    cat.ok(&["template", "delete", "quiet"]);
    assert_eq!(draft["config"]["template_flags"], *values);
    let edited = cat.ok(&["cluster", "edit", "dev", "--asuras", "4"]);
    let copy = cat.ok(&["cluster", "copy", "dev", "copy"]);
    for cluster in [draft, edited, copy] {
        for row in cluster["instances"].as_array().unwrap() {
            let args: Vec<_> = row["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            let mut names = std::collections::HashSet::new();
            assert!(
                args.iter()
                    .all(|s| names.insert(s.split_once('=').unwrap().0))
            );
            let role = row["role"].as_str().unwrap();
            let cluster_id = &cluster["config"]["cluster_id"];
            assert!(args.contains(&format!("--pain_{role}_cluster_id={cluster_id}").as_str()));
            if role != "yama" {
                assert!(
                    !args
                        .iter()
                        .any(|a| a.contains("heartbeat") || a.contains("yama_address"))
                );
            }
            match role {
                "asura" => {
                    assert!(args.contains(&"--pain_asura_log_level=debug"));
                    assert!(args.contains(&"--pain_asura_raft_snapshot_interval_s=60"));
                }
                "oni" => assert!(args.contains(&"--pain_oni_store=memory://")),
                "yama" => {
                    assert!(args.contains(&"--pain_yama_log_level=error"));
                    assert!(args.contains(&"--pain_yama_heartbeat_interval_ms=700"));
                    assert!(args.contains(&"--pain_yama_heartbeat_timeout_ms=5000"));
                }
                other => panic!("unknown role {other}"),
            }
        }
    }
    let reset = cat.ok(&["cluster", "edit", "dev", "--flags", "{}"]);
    assert!(
        reset["instances"][1]["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a == "--pain_asura_log_level=warn")
    );
    cat.fails(
        &[
            "instance",
            "flags",
            "asura-1",
            "--cluster",
            "dev",
            "--persist",
        ],
        "invalid_argument",
    );
}

#[test]
fn invalid_flags_never_replace_a_draft_or_create_a_template() {
    let cat = Catalog::new();
    let old = cat.draft();
    for flags in [
        r#"{"other":{"enable_rpcz":"false"}}"#,
        r#"{"asura":{"pain_oni_log_level":"info"}}"#,
        r#"{"asura":{"pain_asura_listen_address":"127.0.0.1:9999"}}"#,
        r#"{"asura":{"pain_asura_data_path":"/tmp/shared"}}"#,
        r#"{"oni":{"pain_oni_id":"1"}}"#,
        r#"{"asura":{"pain_asura_cluster_id":"2"}}"#,
        r#"{"oni":{"pain_oni_store":"local://../outside"}}"#,
        r#"{"yama":{"flagfile":"/tmp/flags"}}"#,
        r#"{"yama":{"pain_yama_log_level":"verbose"}}"#,
        r#"{"yama":{"pain_yama_heartbeat_timeout_ms":"1000"}}"#,
        r#"{"yama":{"pain_yama_heartbeat_interval_ms":"0"}}"#,
        r#"{"asura":{"pain_yama_heartbeat_interval_ms":"500"}}"#,
        r#"{"asura":{"pain_asura_raft_disable_cli":"yes"}}"#,
        r#"{"asura":{"pain_asura_raft_election_timeout_ms":"010"}}"#,
        r#"{"oni":{"pain_oni_idle_timeout_s":"-2"}}"#,
        r#"{"oni":{"pain_oni_idle_timeout_s":"2147483648"}}"#,
        r#"{"oni":{"pain_oni_idle_timeout_s":123}}"#,
        r#"{"oni":{"pain_oni_log_level":"warn\n--help"}}"#,
    ] {
        cat.fails(
            &["cluster", "edit", "dev", "--flags", flags],
            "invalid_argument",
        );
        cat.fails(
            &[
                "template",
                "create",
                "bad",
                "--roles",
                r#"[{"yama":1,"asura":3,"oni":1}]"#,
                "--flags",
                flags,
            ],
            "invalid_argument",
        );
    }
    assert_eq!(cat.ok(&["cluster", "show", "dev"])["config"], old["config"]);
    assert!(
        cat.ok(&["template", "list"])["templates"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}
