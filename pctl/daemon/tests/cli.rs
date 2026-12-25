use serde_json::Value;
use std::process::Command;

#[test]
fn standalone_daemon_reports_its_own_build_without_a_catalog() {
    let binary = env!("CARGO_BIN_EXE_pctl-daemon");
    let output = Command::new(binary)
        .env_remove("HOME")
        .env_remove("PCTL_HOME")
        .args(["--json", "version"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["data"]["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        report["data"]["build"],
        pctl_control::agent::digest(binary.as_ref()).unwrap()
    );
}
