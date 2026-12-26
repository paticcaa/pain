use super::*;
use crate::events::{Event, Query};
use crate::lifecycle::Action;
use crate::model::{Cluster, Instance, Machine, Node, Package, Release, Role, SCHEMA_VERSION};
use crate::store::Phase;
use crate::template::Command;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::os::unix::fs::PermissionsExt;
use std::thread;

fn layout(db: &Catalog, name: &str, machines: &[Node], offset: u16) -> Cluster {
    let instances = [Role::Yama, Role::Asura, Role::Oni]
        .into_iter()
        .enumerate()
        .map(|(index, role)| Instance {
            id: format!("{}-1", role.binary()),
            role,
            machine: index % machines.len(),
            port: 8100 + index as u16 + offset,
            overrides: Default::default(),
        })
        .collect();
    Cluster {
        schema: SCHEMA_VERSION,
        name: name.into(),
        deployment_id: new_id().unwrap(),
        revision: 1,
        cluster_id: db.allocate().unwrap(),
        created_at: 100,
        machines: machines.to_vec(),
        instances,
        tracing: false,
        package: None,
        template_flags: Default::default(),
        flags: Default::default(),
    }
}

// External URLs must point to empty, disposable databases. CI provisions
// them for this job only. Do not drop tables on an operator-supplied server.
fn contract(url_file: Option<PathBuf>) {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    if let Some(path) = &url_file {
        fs::write(
            home.join("pctl.toml"),
            format!("[database]\nurl_file = {:?}\n", path),
        )
        .unwrap();
    }
    let db = Catalog::new(home);
    let manager = db.manager().unwrap();
    assert_eq!(home.join(SQLITE).exists(), url_file.is_none());
    let machines = [
        Node {
            machine: Machine {
                host: "10.0.0.2".parse().unwrap(),
                pctl_port: Some(8080),
            },
            machine_id: new_id().unwrap(),
        },
        Node {
            machine: Machine::local("10.0.0.1".parse().unwrap()),
            machine_id: new_id().unwrap(),
        },
    ];
    for node in &machines {
        db.register(&node.machine_id, node.machine).unwrap();
    }
    let first = &machines[0];
    db.register(&first.machine_id, first.machine).unwrap();
    assert!(
        db.register(
            &first.machine_id,
            Machine {
                pctl_port: Some(8081),
                ..first.machine
            }
        )
        .is_err()
    );
    assert!(
        db.register(
            &first.machine_id,
            Machine::local("10.0.0.7".parse().unwrap())
        )
        .is_err()
    );
    assert!(db.register(&new_id().unwrap(), first.machine).is_err());
    assert_eq!(db.machines().unwrap().len(), 2);
    assert!(db.has_local().unwrap());

    let release = Release {
        version: "1.0.0".into(),
        management_api: 7,
    };
    let package = Package {
        id: "a".repeat(64),
        name: "部署包 '1'.tgz".into(),
        release: release.clone(),
    };
    db.publish(package.clone()).unwrap();
    let copy = Package {
        name: "other.tgz".into(),
        ..package.clone()
    };
    assert_eq!(db.publish(copy).unwrap(), package);
    assert_eq!(db.packages().unwrap(), vec![package.clone()]);
    for name in ["集群 'A'", "集群 'a'"] {
        let create = || Command::Create {
            name: name.into(),
            roles: serde_json::from_str(r#"[{"yama":1},{"asura":3,"oni":1}]"#).unwrap(),
            flags: Default::default(),
        };
        db.templates(create()).unwrap();
        assert!(matches!(db.templates(create()), Err(Error::Conflict(_))));
    }
    assert_eq!(
        db.templates(Command::Delete {
            name: "集群 'a'".into()
        })
        .unwrap()[0]
            .name,
        "集群 'A'"
    );

    let mut a = layout(&db, "Demo", &machines, 0);
    a.package = Some(package);
    a.tracing = true;
    a.flags = serde_json::from_str(r#"{"asura":{"pain_asura_log_level":"warn"}}"#).unwrap();
    a.template_flags = serde_json::from_str(r#"{"oni":{"enable_rpcz":"true"}}"#).unwrap();
    let mut b = layout(&db, "demo", &machines, 20);
    db.save(&a).unwrap();
    db.save(&b).unwrap();
    let load = |name| Catalog::new(home).get(name, home.join(name)).unwrap();
    assert_eq!(load("Demo").config, a);
    assert_eq!(load("demo").config, b);
    assert_eq!(db.names().unwrap(), ["Demo", "demo"]);
    assert_eq!(db.ports(Some(&a.deployment_id)).unwrap().len(), 3);
    let mut edit = b.clone();
    edit.revision += 1;
    edit.instances[2].port = a.instances[2].port;
    assert!(matches!(db.save(&edit), Err(Error::Conflict(_))));
    assert_eq!(load("demo").config, b);
    edit.instances[2].port += 30;
    edit.machines[1].machine_id = new_id().unwrap();
    assert!(db.save(&edit).is_err());
    assert_eq!(load("demo").config, b);

    // Use separate connections for real competing commits. The losing
    // transaction must not release any of the winner's reservations.
    thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    let db = Catalog::new(home);
                    (0..4).map(|_| db.allocate().unwrap()).collect::<Vec<_>>()
                })
            })
            .collect();
        let ids: HashSet<_> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        assert_eq!(ids, (3..=18).collect());
    });
    let race = |left: &Cluster, right: &Cluster| {
        thread::scope(|scope| {
            let a = scope.spawn(|| Catalog::new(home).save(left));
            let b = scope.spawn(|| Catalog::new(home).save(right));
            let results = [a.join().unwrap(), b.join().unwrap()];
            assert!(
                matches!(
                    &results,
                    [Ok(()), Err(Error::Conflict(_))] | [Err(Error::Conflict(_)), Ok(())]
                ),
                "{results:?}"
            );
        });
    };
    b.revision += 1;
    race(&b, &b);
    assert_eq!(load("demo").config, b);
    let mut a2 = a.clone();
    a2.revision += 1;
    a2.instances[0].port = 9000;
    let mut b2 = b.clone();
    b2.revision += 1;
    b2.instances[0].port = 9000;
    race(&a2, &b2);
    let saved = load("Demo").config;
    let other = load("demo").config;
    assert!((saved == a && other == b2) || (saved == a2 && other == b));

    assert!(db.event_sources().unwrap().is_empty());
    db.pin(&saved, &release).unwrap();
    assert_eq!(db.event_sources().unwrap(), [saved.machines[0].clone()]);
    let deploy = db.begin(&saved, Action::Deploy, None).unwrap();
    db.start_step(&deploy, 1, "health", None).unwrap();
    db.end_step(&deploy, 1, None).unwrap();
    db.complete(&deploy, Some(&saved)).unwrap();
    assert_eq!(
        db.operation(&saved.deployment_id, &deploy)
            .unwrap()
            .summary
            .status,
        "succeeded"
    );
    let mut i = saved.instances[1].clone();
    i.overrides.insert("enable_rpcz".into(), "true".into());
    db.overrides(&saved, &i).unwrap();
    let updated = load("Demo");
    assert_eq!(db.targets().unwrap().len(), 3);
    assert_eq!(updated.phase, Phase::Installed);
    assert_eq!(updated.pinned, Some(release));
    assert_eq!(updated.config.instances[1], i);
    assert!(db.overrides(&saved, &i).is_err());
    let scaled = operations(&db, &updated.config, &other.deployment_id);
    event_history(&db, &scaled, &other, &deploy);
    assert_eq!(load("Demo").config, scaled);
    assert_eq!(db.event_sources().unwrap(), [scaled.machines[0].clone()]);
    for config in [&scaled, &other] {
        db.transition(config, Phase::Deleting).unwrap();
        db.remove(config).unwrap();
    }
    assert!(db.names().unwrap().is_empty());
    assert!(db.event_sources().unwrap().is_empty());
    for table in ["operations", "operation_steps", "events"] {
        assert!(
            db.read(|sql| sql.one(
                &format!("SELECT operation_id FROM {table}"),
                &[],
                |_| Ok(())
            ))
            .unwrap()
            .is_none()
        );
    }
    assert!(db.ports(None).unwrap().is_empty());
    assert_eq!(db.machines().unwrap().len(), 2);
    assert_eq!(Catalog::new(home).allocate().unwrap(), 19);
    write_json(&home.join("catalog-id.json"), &new_id().unwrap()).unwrap();
    assert!(db.allocate().is_err());
    write_json(&home.join("catalog-id.json"), &manager).unwrap();
    assert_eq!(Catalog::new(home).allocate().unwrap(), 20);
}

const DAY: i64 = 86_400_000;
const NOW: i64 = 100 * DAY;

fn event_history(db: &Catalog, config: &Cluster, other: &Cluster, operation: &str) {
    let deployment = &config.deployment_id;
    let read = |options: Value| {
        let query: Query = serde_json::from_value(options).unwrap();
        db.read(|sql| sql.events(&config.name, query, NOW, 7 * DAY))
    };
    let sample = || Event {
        time_ms: 1,
        operation_id: Some(operation),
        instance: Some("asura-1"),
        attributes: json!({"action":"start"}),
        ..Event::new("step", "success", "asura-1")
    };
    let post = |writer: &Catalog, events: &[Event<'_>]| {
        writer
            .transaction(Access::Events, |sql| {
                sql.append(deployment, events, NOW, 7 * DAY)
            })
            .unwrap()
    };
    let empty = read(json!({})).unwrap();
    assert_eq!(empty["events"], json!([]));
    assert_eq!(empty["from_ms"], NOW - 7 * DAY);
    assert_eq!(empty["history_limited"], false);

    // Each connection writes eight records at exactly the same receive time.
    let start = std::sync::Barrier::new(6);
    thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                let writer = Catalog::new(&db.home);
                start.wait();
                for _ in 0..4 {
                    post(&writer, &[sample(), sample()]);
                }
            });
        }
    });
    let mut page = read(
        json!({"limit":7,"since":"24h","kind":"step","level":"success",
        "object":"asura-1","source":"pctl","instance":"asura-1"}),
    )
    .unwrap();
    assert_eq!(page["events"].as_array().unwrap().len(), 7);
    assert_eq!(page["events"][0]["time_ms"], 1);
    assert_eq!(page["events"][0]["received_ms"], NOW);
    assert_eq!(page["from_ms"], NOW - DAY);
    let cursor = page["next_cursor"].clone();
    let head = page["head_checkpoint"].clone();
    assert!(head.is_string());
    let bounded = read(json!({"limit":1,"until":NOW+1})).unwrap();
    assert!(bounded["next_cursor"].is_string());
    assert!(bounded["head_checkpoint"].is_null());
    assert!(matches!(
        read(json!({"after":cursor})),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        read(json!({"cursor":cursor,"limit":1})),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        db.read(|sql| sql.events(
            &other.name,
            Query {
                cursor: Some(cursor.as_str().unwrap().into()),
                ..Query::default()
            },
            NOW,
            7 * DAY
        )),
        Err(Error::CursorExpired)
    ));

    let unmatched = read(json!({"kind":"pain.member.offline","since":"30m"})).unwrap();
    assert_eq!(unmatched["from_ms"], NOW - 30 * 60_000);
    assert_eq!(unmatched["events"], json!([]));
    // The first page fixes the read ceiling. Keep all filters on later
    // pages and advance past the highest ID even if it does not match.
    post(
        db,
        &[
            sample(),
            sample(),
            Event::new("edit", "success", &config.name),
        ],
    );
    let live = read(json!({"after":head})).unwrap();
    let mut ids = vec![];
    loop {
        ids.extend(
            page["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["id"].as_str().unwrap().parse::<i64>().unwrap()),
        );
        if page["next_cursor"].is_null() {
            break;
        }
        assert!(page["checkpoint"].is_null());
        page = read(json!({"cursor":page["next_cursor"]})).unwrap();
        assert!(page["head_checkpoint"].is_null());
    }
    assert_eq!(ids, (1..=48).rev().collect::<Vec<_>>());
    let delta = read(json!({"after":page["checkpoint"]})).unwrap();
    assert_eq!(live, delta);
    assert_eq!(delta["events"].as_array().unwrap().len(), 2);
    assert_eq!(delta["events"][0]["id"], "50");
    assert_eq!(delta["events"][1]["id"], "49");
    let none = read(json!({"after":unmatched["checkpoint"]})).unwrap();
    assert_eq!(none["events"], json!([]));
    assert_ne!(none["checkpoint"], unmatched["checkpoint"]);
    let all = read(json!({"after":empty["checkpoint"]})).unwrap();
    assert_eq!(all["events"].as_array().unwrap().len(), 51);
    assert_eq!(all["events"][0]["id"], "51");
    assert_eq!(read(json!({"source":"PCTL"})).unwrap()["events"], json!([]));
    assert_eq!(
        read(json!({"instance":"asura-2"})).unwrap()["events"],
        json!([])
    );
    let history = read(json!({"until":NOW})).unwrap();
    assert_eq!(history["events"], json!([]));
    assert!(history["checkpoint"].is_null());
    let range = read(json!({"since":NOW.to_string(),"until":NOW+1})).unwrap();
    assert_eq!(range["events"], all["events"]);

    // A foreign operation rejects the whole batch, including its counter.
    let peer = &other.deployment_id;
    assert!(
        db.append_events(
            peer,
            &[Event::new("edit", "success", "demo"), sample()],
            None
        )
        .is_err()
    );
    retention(db, other);
    assert_eq!(db.operation(deployment, operation).unwrap().steps.len(), 1);
    assert_eq!(read(json!({})).unwrap()["events"], all["events"]);
}

fn retention(db: &Catalog, config: &Cluster) {
    let key = &config.deployment_id;
    let event = || Event::new("create", "success", &config.name);
    let post = |time, days, rows: &[Event<'_>]| {
        db.transaction(Access::Events, |sql| {
            sql.append(key, rows, time, days * DAY)
        })
        .unwrap()
    };
    let read = |time, days, query| db.read(|sql| sql.events(&config.name, query, time, days * DAY));
    let count = || {
        db.read(|sql| {
            sql.query(
                "SELECT event_id FROM events WHERE deployment_id=?",
                &[key],
                |_| Ok(()),
            )
        })
        .unwrap()
        .len()
    };
    let bookmark = read(NOW, 90, Query::default()).unwrap()["checkpoint"]
        .as_str()
        .unwrap()
        .to_owned();
    let initial: Vec<_> = (0..512).map(|_| event()).collect();
    post(NOW, 90, &initial);
    let first = read(NOW, 90, Query::default()).unwrap();
    assert_eq!(first["events"].as_array().unwrap().len(), 100);
    assert_eq!(first["events"][0]["id"], "512");
    let cursor = || Query {
        cursor: Some(first["next_cursor"].as_str().unwrap().into()),
        ..Query::default()
    };
    for days in [3, 7, 30, 90] {
        let boundary = NOW + days * DAY;
        let exact = read(boundary, days, cursor()).unwrap();
        assert_eq!(exact["events"][0]["id"], "412");
        assert_eq!(exact["history_limited"], true);
        assert!(matches!(
            read(
                boundary + 1,
                days,
                Query {
                    after: Some(bookmark.clone()),
                    ..Query::default()
                }
            ),
            Err(Error::CursorExpired)
        ));
        assert!(matches!(
            read(boundary + 1, days, cursor()),
            Err(Error::CursorExpired)
        ));
        let hidden = read(
            boundary + 1,
            days,
            Query {
                since: Some("0".into()),
                ..Query::default()
            },
        )
        .unwrap();
        assert_eq!(hidden["history_limited"], true);
        assert_eq!(hidden["events"], json!([]));
    }
    assert_eq!(count(), 512); // Reads never drive cleanup.
    let now = NOW + 3 * DAY + 1;
    post(now, 3, &[event()]);
    assert_eq!(count(), 257);
    // Extending retention cannot expose old rows still awaiting a batch delete.
    let retained = read(now, 90, Query::default()).unwrap();
    assert_eq!(retained["from_ms"], NOW + 1);
    assert_eq!(retained["events"].as_array().unwrap().len(), 1);
    assert_eq!(retained["events"][0]["id"], "513");
    // The sweep finishes an earlier bounded delete even after extending retention.
    db.expire_events(now).unwrap();
    assert_eq!(count(), 1);
    post(now, 90, &[event()]);
    assert_eq!(count(), 2);
    db.write(|sql| sql.exec("DELETE FROM events WHERE deployment_id=?", &[key]))
        .unwrap();
    post(now, 90, &[event()]);
    assert_eq!(
        read(now, 90, Query::default()).unwrap()["events"][0]["id"],
        "515"
    );
}

fn operations(db: &Catalog, config: &Cluster, other: &str) -> Cluster {
    let deployment = &config.deployment_id;
    let failed = db.begin(config, Action::Restart, Some("oni-1")).unwrap();
    db.start_step(&failed, 1, "stop", Some("oni-1")).unwrap();
    db.end_step(&failed, 1, None).unwrap();
    db.start_step(&failed, 2, "start", Some("oni-1")).unwrap();
    let error = Error::Startup {
        message: "launch failed".into(),
        output: "old\n".repeat(60) + &"启".repeat(3000) + &"\nline".repeat(39) + "\0end",
    };
    db.end_step(&failed, 2, Some(&error)).unwrap();
    let op = db.operation(deployment, &failed).unwrap();
    assert_eq!(op.summary.status, "failed");
    assert_eq!(op.summary.error_code.as_deref(), Some("operation_failed"));
    assert_eq!(op.steps[0].status, "succeeded");
    assert_eq!(op.steps[1].error, op.summary.error);
    let output = op.output.unwrap();
    assert_eq!(output.lines().count(), 40);
    assert!(output.len() <= 8192 && output.ends_with("�end"));
    assert!(db.complete(&failed, None).is_err());
    assert!(db.start_step(&failed, 3, "health", None).is_err());
    assert!(matches!(
        db.operation(other, &failed),
        Err(Error::NotFound(_))
    ));

    let mut next = config.clone();
    next.revision += 1;
    let mut extra = next.instances[2].clone();
    extra.id = "oni-2".into();
    extra.port = 9102;
    next.instances.push(extra);
    let scale = db.begin(&next, Action::Scale, None).unwrap();
    assert!(db.begin(config, Action::Start, None).is_err());
    db.start_step(&scale, 1, "distribute", None).unwrap();
    db.end_step(&scale, 1, None).unwrap();
    db.start_step(&scale, 2, "start", Some("oni-2")).unwrap();
    let reader = Catalog::new(&db.home);
    assert_eq!(
        reader.operation(deployment, &scale).unwrap().steps[1].status,
        "running"
    );
    assert_eq!(reader.interrupt(deployment).unwrap(), Some(scale.clone()));
    assert!(db.interrupt(deployment).unwrap().is_none());
    let op = db.operation(deployment, &scale).unwrap();
    assert_eq!(op.summary.revision, next.revision);
    assert_eq!(op.summary.status, "interrupted");
    assert_eq!(op.steps[0].status, "succeeded");
    assert_eq!(op.steps[1].status, "interrupted");
    assert_eq!(op.steps[1].finished_at_ms, op.summary.finished_at_ms);

    // Force a tie to test the second component of the pagination key.
    db.write(|sql| sql.exec("UPDATE operations SET started_ms=10", &[]))
        .unwrap();
    let first = db.operations(deployment, 2, None).unwrap();
    let rows = first["operations"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].get("output").is_none() && rows[0].get("steps").is_none());
    let after = first["next_cursor"].as_str().unwrap();
    assert!(db.operations(other, 2, Some(after)).is_err());
    let last = db.operations(deployment, 2, Some(after)).unwrap();
    assert!(last["next_cursor"].is_null());
    assert_eq!(last["operations"].as_array().unwrap().len(), 1);
    let id = |row: &serde_json::Value| row["operation_id"].as_str().unwrap().to_owned();
    assert!(id(&rows[0]) > id(&rows[1]) && id(&rows[1]) > id(&last["operations"][0]));
    next
}

#[test]
fn management_catalog_contract() {
    contract(None);
    for key in ["PCTL_TEST_MYSQL_URL_FILE", "PCTL_TEST_POSTGRES_URL_FILE"] {
        if let Some(file) = std::env::var_os(key) {
            contract(Some(file.into()));
        }
    }
}

#[test]
fn never_reset_or_fall_back_to_an_empty_catalog() {
    for marker in [
        "templates.json",
        "cluster-sequence.json",
        "machines/host/prepared.json",
        "clusters/dev/cluster.toml",
        "catalog-id.json",
    ] {
        let home = tempfile::tempdir().unwrap();
        let file = home.path().join(marker);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, "{}").unwrap();
        assert!(Catalog::new(home.path()).allocate().is_err());
        assert!(!home.path().join(SQLITE).exists());
    }
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    let db = Catalog::new(home);
    db.manager().unwrap();
    assert_eq!(
        fs::metadata(home.join(SQLITE)).unwrap().mode() & 0o777,
        0o600
    );
    fs::rename(home.join(SQLITE), home.join("missing")).unwrap();
    assert!(db.allocate().is_err());
    assert!(Catalog::new(home).allocate().is_err());
    assert!(!home.join(SQLITE).exists());
}

#[test]
fn reject_incomplete_schema_before_writing() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    assert_eq!(Catalog::new(home).allocate().unwrap(), 1);
    let db = rusqlite::Connection::open(home.join(SQLITE)).unwrap();
    db.execute("UPDATE catalog SET schema_version=999", [])
        .unwrap();
    assert!(Catalog::new(home).allocate().is_err());
    db.execute("UPDATE catalog SET schema_version=?", [SCHEMA])
        .unwrap();
    db.execute("DROP TABLE operation_steps", []).unwrap();
    assert!(Catalog::new(home).allocate().is_err());
    let last: i64 = db
        .query_row("SELECT last_cluster_id FROM catalog", [], |r| r.get(0))
        .unwrap();
    assert_eq!(last, 1);
}

#[test]
fn private_url_files_and_redacted_errors() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    let settings = home.join("pctl.toml");
    std::os::unix::fs::symlink(home.join("missing"), &settings).unwrap();
    assert!(Catalog::new(home).names().is_err());
    assert!(!home.join(SQLITE).exists());
    fs::remove_file(&settings).unwrap();
    fs::write(settings, "[database]\nurl_file='db.url'\n").unwrap();
    let path = home.join("db.url");
    let db = Catalog::new(home);
    assert!(db.names().is_err());
    let secret = "example-secret";
    for url in [
        format!("mysql://u:{secret}@127.0.0.1:0/test"),
        format!("postgresql://u:{secret}@127.0.0.1:0/test"),
    ] {
        fs::write(&path, url).unwrap();
        for mode in [0o644, 0o600] {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            let err = db.names().unwrap_err();
            assert!(!err.to_string().contains(secret));
            assert_eq!(matches!(err, Error::Invalid(_)), mode == 0o644);
            assert!(!home.join(SQLITE).exists());
            assert!(!home.join("catalog-id.json").exists());
        }
    }
}
