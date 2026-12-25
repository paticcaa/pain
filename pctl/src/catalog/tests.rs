use super::*;
use crate::model::{Cluster, Instance, Machine, Node, Package, Release, Role, SCHEMA_VERSION};
use crate::store::Phase;
use crate::template::Command;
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

    db.pin(&saved, &release).unwrap();
    db.transition(&saved, Phase::Installed).unwrap();
    let mut i = saved.instances[1].clone();
    i.overrides.insert("enable_rpcz".into(), "true".into());
    db.overrides(&saved, &i).unwrap();
    let updated = load("Demo");
    assert_eq!(db.targets().unwrap().len(), 3);
    assert_eq!(updated.phase, Phase::Installed);
    assert_eq!(updated.pinned, Some(release));
    assert_eq!(updated.config.instances[1], i);
    assert!(db.overrides(&saved, &i).is_err());
    for config in [&updated.config, &other] {
        db.transition(config, Phase::Deleting).unwrap();
        db.remove(config).unwrap();
    }
    assert!(db.names().unwrap().is_empty());
    assert!(db.ports(None).unwrap().is_empty());
    assert_eq!(db.machines().unwrap().len(), 2);
    assert_eq!(Catalog::new(home).allocate().unwrap(), 19);
    write_json(&home.join("catalog-id.json"), &new_id().unwrap()).unwrap();
    assert!(db.allocate().is_err());
    write_json(&home.join("catalog-id.json"), &manager).unwrap();
    assert_eq!(Catalog::new(home).allocate().unwrap(), 20);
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
    db.execute("UPDATE catalog SET schema_version=1", [])
        .unwrap();
    db.execute("DROP TABLE templates", []).unwrap();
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
