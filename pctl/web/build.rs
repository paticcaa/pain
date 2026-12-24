use std::process::Command;

fn main() {
    for path in ["build.mjs", "package.json", "package-lock.json", "snow"] {
        println!("cargo:rerun-if-changed={path}");
    }
    let status = Command::new("node")
        .arg("build.mjs")
        .status()
        .expect("building Rinne requires Node.js and npm");
    assert!(status.success(), "failed to bundle the SnowUI components");
}
