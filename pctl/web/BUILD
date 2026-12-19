load("@crates//:crates.bzl", "all_crate_deps", "crate_edition")
load("@rules_rust//cargo:defs.bzl", "cargo_toml_env_vars")
load("@rules_rust//rust:defs.bzl", "rust_library", "rust_test")

exports_files(
    ["Cargo.toml"],
    visibility = ["//pctl:__pkg__"],
)

cargo_toml_env_vars(
    name = "cargo_env",
    src = "Cargo.toml",
)

rust_library(
    name = "rinne",
    srcs = glob(["src/**/*.rs"]),
    compile_data = glob(["assets/**"]),
    edition = crate_edition(),
    rustc_env_files = [":cargo_env"],
    visibility = ["//pctl:__pkg__"],
    deps = all_crate_deps(),
)

rust_test(
    name = "web_test",
    crate = ":rinne",
    visibility = ["//pctl:__pkg__"],
)
