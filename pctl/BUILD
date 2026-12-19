load("@crates//:crates.bzl", "all_crate_deps", "crate_edition")
load("@rules_pkg//pkg:install.bzl", "pkg_install")
load("@rules_pkg//pkg:mappings.bzl", "pkg_attributes", "pkg_files")
load("@rules_rust//cargo:defs.bzl", "cargo_toml_env_vars")
load("@rules_rust//rust:defs.bzl", "rust_binary", "rust_test")

cargo_toml_env_vars(
    name = "cargo_env",
    src = "Cargo.toml",
)

rust_binary(
    name = "pctl",
    srcs = glob(["src/**/*.rs"]),
    edition = crate_edition(),
    rustc_env_files = [":cargo_env"],
    deps = ["//pctl/web:pain_web"] + all_crate_deps(),
)

pkg_files(
    name = "pctl_binary",
    srcs = [":pctl"],
    attributes = pkg_attributes(mode = "0755"),
    prefix = "bin",
)

pkg_install(
    name = "install",
    srcs = [":pctl_binary"],
    destdir = "output",
)

rust_test(
    name = "unit_test",
    crate = ":pctl",
    deps = all_crate_deps(normal_dev = True),
)

rust_test(
    name = "cli_test",
    srcs = ["tests/cli.rs"],
    compile_data = [
        "Cargo.toml",
        "//pctl/web:Cargo.toml",
    ],
    data = [":pctl"],
    edition = crate_edition(),
    deps = all_crate_deps(
        normal = True,
        normal_dev = True,
    ),
)

test_suite(
    name = "test_pctl",
    tests = [
        ":cli_test",
        ":unit_test",
        "//pctl/web:web_test",
    ],
)
