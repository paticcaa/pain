#!/usr/bin/env python3
"""Build, test and install Pain from the repository root."""

import argparse
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import tempfile
from pathlib import Path

EXTRA_BUILDS = {"docs": ["mkdocs", "build", "--strict"]}
EXTRA_TESTS = {
    "test_docs": ["python3", "tools/docs/test_docs.py"],
    "test_docs_browser": ["node", "tools/docs/browser.cjs"],
    "test_pctl_package": ["python3", "pctl/tests/integration.py", "ManagementPackage"],
    "test_pctl_integration": ["python3", "pctl/tests/integration.py"],
    "test_pctl_network": ["python3", "pctl/tests/network.py"],
    "test_pctl_browser": ["node", "pctl/tests/browser.cjs"],
    "test_pctl_monitoring": ["python3", "pctl/tests/monitoring.py"],
}

DEFAULT_PRESET = "debug+asan"
INSTALL_PRESET = "relwithdbg"
HARDWARE_EXAMPLES = ("dpdk_hello_world", "ec_demo", "spdk_nvme_hello_world", "nvmf_tgt")
CPP_TARGETS = (
    "pain-binary", "pain-sdk", "yama", "asura", "oni", "sad", "pain", "pain_demo",
    "yama_core", "asura_core", "oni_core", "pain_yama_sdk", "pain_asura_sdk",
    "pain_base", "pain_proto", "pain_server_proto", "pain_cluster", "pain_rsm", "pain_store",
    *HARDWARE_EXAMPLES,
)
CPP_TESTS = ("test_pain_base", "test_pain_common", "test_pain", "test_yama", "test_asura", "test_oni")
MANAGEMENT_BINARIES = ("pctl-daemon", "pctl", "rinne")


def rust_packages(targets):
    return [f"--package={name}" for name in MANAGEMENT_BINARIES if name in targets]


def run(*cmd, **kwargs):
    print("> " + shlex.join(map(str, cmd)), flush=True)
    subprocess.run(cmd, check=True, **kwargs)


def show_targets(args):
    modules = {name: f"cmake --build --preset {DEFAULT_PRESET} --target {name}" for name in CPP_TARGETS}
    modules.update({name: f"ctest --preset {DEFAULT_PRESET} -R ^{name}$" for name in CPP_TESTS})
    modules.update({name: "cargo build --manifest-path pctl/Cargo.toml --locked " +
                    shlex.join(rust_packages({name})) for name in MANAGEMENT_BINARIES})
    modules["test_sdk"] = "Build and run the standalone vcpkg consumer in tests/sdk"
    modules["test_pctl"] = "cargo test --manifest-path pctl/Cargo.toml --locked --workspace"
    modules.update({name: shlex.join(command) for name, command in {**EXTRA_BUILDS, **EXTRA_TESTS}.items()})
    print(json.dumps(modules, indent=4))


def vcpkg_root():
    if os.environ.get("VCPKG_ROOT"):
        return Path(os.environ["VCPKG_ROOT"]).expanduser().resolve()

    root = Path.home() / "vcpkg"
    if not root.exists():
        # A baseline can reference port trees from older commits.
        with tempfile.TemporaryDirectory(prefix=".vcpkg-", dir=root.parent) as checkout:
            run("git", "clone", "https://github.com/microsoft/vcpkg.git", checkout)
            Path(checkout).rename(root)
    return root


def prepare_vcpkg(args):
    if args.cache_dir:
        cache = Path(args.cache_dir).resolve()
        cache.mkdir(parents=True, exist_ok=True)
        os.environ["VCPKG_DEFAULT_BINARY_CACHE"] = str(cache)
    os.environ.setdefault("VCPKG_MAX_CONCURRENCY", str(min(os.cpu_count() or 1, 8)))
    os.environ.setdefault("CMAKE_BUILD_PARALLEL_LEVEL", str(min(os.cpu_count() or 1, 6)))

    root = vcpkg_root()
    if not (root / "scripts/buildsystems/vcpkg.cmake").is_file():
        raise SystemExit(f"Invalid VCPKG_ROOT: {root} (see README.md)")
    os.environ["VCPKG_ROOT"] = str(root)
    if not (root / "vcpkg").is_file():
        run(root / "bootstrap-vcpkg.sh", "-disableMetrics")
    for tool in ("cmake", "ninja"):
        if not shutil.which(tool):
            binary = subprocess.check_output([root / "vcpkg", "fetch", tool, "--x-stderr-status"], text=True)
            os.environ["PATH"] = str(Path(binary.strip()).parent) + os.pathsep + os.environ["PATH"]
    return root


def configure(args, *, hardware=False, clean=False, defines=()):
    prepare_vcpkg(args)
    options = []
    if clean:
        options.append("--fresh")
    if hardware:
        options.append("-DPAIN_BUILD_HARDWARE_EXAMPLES=ON")
    run("cmake", "--preset", args.mode, *options, *defines)


def config_project(args):
    configure(args, hardware=args.hardware, clean=args.clean, defines=args.defines)


def cmake_build(args, targets):
    hardware = not targets or any(name in HARDWARE_EXAMPLES for name in targets)
    configure(args, hardware=hardware)
    options = ["--target", *targets] if targets else []
    run("cmake", "--build", "--preset", args.mode, *options)


def cargo(args, action, *options, env=None):
    profile = ["--release"] if args.mode == INSTALL_PRESET else []
    run("cargo", action, "--manifest-path", "pctl/Cargo.toml", "--locked", *profile, *options, env=env)


def build_project(args):
    targets = set(args.rest)
    unknown = targets.difference(CPP_TARGETS, CPP_TESTS, MANAGEMENT_BINARIES, EXTRA_BUILDS, {"test_pctl"})
    if unknown:
        raise SystemExit(f"Unknown build target: {sorted(unknown)[0]} (see ./z.py show)")

    cpp = [name for name in (*CPP_TARGETS, *CPP_TESTS) if name in targets]
    if cpp or not targets:
        cmake_build(args, cpp)
    packages = rust_packages(targets)
    if not targets:
        cargo(args, "build", "--workspace")
    elif packages:
        cargo(args, "build", *packages)
    if "test_pctl" in targets:
        cargo(args, "test", "--workspace", "--no-run")
    for name, command in EXTRA_BUILDS.items():
        if name in targets:
            run(*command)


def stage_sdk_port():
    # The port reads the local checkout. Include source changes in vcpkg's
    # binary cache key until a released source archive replaces this overlay.
    port = Path("ports/pain").resolve()
    overlay = Path("build/ports/pain").resolve()
    digest = hashlib.sha256()
    for name in ("CMakeLists.txt", "LICENSE", "cmake", "include", "src", "protocols", "ports/pain"):
        path = Path(name)
        files = sorted(path.rglob("*")) if path.is_dir() else [path]
        for file in files:
            if file.is_file():
                digest.update(str(file).encode())
                digest.update(file.read_bytes())
    overlay.mkdir(parents=True, exist_ok=True)
    shutil.copy(port / "vcpkg.json", overlay)
    (overlay / "portfile.cmake").write_text(f'# {digest.hexdigest()}\ninclude("{port}/portfile.cmake")\n')
    return overlay.parent


def test_sdk(args):
    vcpkg = prepare_vcpkg(args)
    overlay = stage_sdk_port()
    triplet = os.getenv("VCPKG_DEFAULT_TRIPLET", "x64-linux-release")
    host_triplet = os.getenv("VCPKG_DEFAULT_HOST_TRIPLET", triplet)
    with tempfile.TemporaryDirectory(prefix="pain-sdk-") as directory:
        root = Path(directory)
        app = root / "tests/sdk"
        build = root / "build"
        shutil.copytree("tests/sdk", app)
        shutil.copytree("src/examples/pain_demo", root / "src/examples/pain_demo")
        shutil.copy("vcpkg-configuration.json", app)
        manifest = json.loads((app / "vcpkg.json").read_text())
        manifest["builtin-baseline"] = json.loads(Path("vcpkg.json").read_text())["builtin-baseline"]
        (app / "vcpkg.json").write_text(json.dumps(manifest))

        run(
            "cmake", "-S", app, "-B", build, "-G", "Ninja",
            "-DCMAKE_BUILD_TYPE=Release",
            f"-DCMAKE_TOOLCHAIN_FILE={vcpkg}/scripts/buildsystems/vcpkg.cmake",
            f"-DVCPKG_OVERLAY_PORTS={overlay}",
            f"-DVCPKG_TARGET_TRIPLET={triplet}",
            f"-DVCPKG_HOST_TRIPLET={host_triplet}",
        )
        run("cmake", "--build", build)
        run("ctest", "--test-dir", build, "--output-on-failure", "--no-tests=error")


def test_project(args):
    targets = set(args.rest or (*CPP_TESTS, "test_pctl"))
    unknown = targets.difference(CPP_TESTS, EXTRA_TESTS, {"test_pctl", "test_sdk"})
    if unknown:
        raise SystemExit(f"Unknown test target: {sorted(unknown)[0]} (see ./z.py show)")

    cpp = [name for name in CPP_TESTS if name in targets]
    if cpp:
        cmake_build(args, cpp)
        if args.mode == "cov":
            run("lcov", "--zerocounters", "--directory", f"build/{args.mode}/src")
        run("ctest", "--preset", args.mode, "--output-on-failure", "--no-tests=error",
            "-R", "^(" + "|".join(cpp) + ")$")
        if args.mode == "cov":
            run("tools/coverage.sh", f"build/{args.mode}")
    demo = Path("build", args.mode, "bin/pain_demo").resolve()
    with tempfile.TemporaryDirectory() as tmp:
        env = dict(os.environ, PAIN_DEMO=str(demo))
        if any(t.startswith("test_pctl") and t != "test_pctl_network" for t in targets):
            fixture = Path(tmp, "host.so")
            run(*shlex.split(os.getenv("CC") or "cc"), "-shared", "-fPIC",
                "pctl/tests/host.c", "-ldl", "-o", fixture)
            # A loader that ignores LD_PRELOAD must never touch the real account.
            account = subprocess.check_output(
                ["getent", "passwd", str(os.geteuid())], text=True,
                env=dict(env, LD_PRELOAD=str(fixture), TEST_ACCOUNT=tmp))
            if account.split(":")[5] != tmp:
                raise SystemExit("Cannot isolate the pctl test account")
            env["PCTL_TEST_HOST"] = str(fixture)
        if "test_pctl" in targets:
            cargo(args, "test", "--workspace", env=env)
        if "test_sdk" in targets:
            test_sdk(args)
        for name, command in EXTRA_TESTS.items():
            if name in targets:
                run(*command, env=env)


def lint_project(args):
    if args.target == "pctl":
        run("cargo", "fmt", "--manifest-path", "pctl/Cargo.toml", "--all", "--check")
        run("cargo", "clippy", "--manifest-path", "pctl/Cargo.toml", "--workspace",
            "--locked", "--all-targets", "--", "-D", "warnings")
        return

    # TODO: Let CMake run clang-tidy via CXX_CLANG_TIDY on the selected targets.
    cmake_build(args, ["pain_proto", "pain_server_proto"])
    source = re.escape(str(Path.cwd()))
    run(
        "run-clang-tidy", "-p", f"build/{args.mode}", "-j", os.environ["CMAKE_BUILD_PARALLEL_LEVEL"],
        "-header-filter", f"^{source}/(include|src)/",
        "-warnings-as-errors", "readability-*,modernize-*,cppcoreguidelines-*",
        f"^{source}/src/(?!examples/).*\\.cc$",
    )


def source_files(folders, extensions):
    return sorted(file for folder in folders for file in Path(folder).rglob("*") if file.suffix in extensions)


def format_project(args):
    files = source_files(("include", "src", "protocols", "tests/sdk"), {".cc", ".h", ".proto"})
    subprocess.run(["clang-format", "-i", "--style=file", "--fallback-style=none", *files], check=True)


def line_project(args):
    files = source_files(("include", "src"), {".h", ".cc", ".c"})
    subprocess.run(["wc", "-l", *files], check=True)


def install_project(args):
    # DESTDIR names the final staging root for both CMake and Cargo.
    prefix = Path(os.environ.pop("DESTDIR", "") or "output").resolve()
    if args.component in ("all", "core"):
        cmake_build(args, ["pain-binary"])
        run("cmake", "--install", f"build/{args.mode}", "--component", "pain-binary", "--prefix", prefix)
    if args.component != "core":
        binaries = MANAGEMENT_BINARIES if args.component in ("all", "management") else (args.component,)
        target = Path(os.getenv("CARGO_TARGET_DIR", "pctl/target"))
        cargo(args, "build", *rust_packages(binaries), "--target-dir", target)
        bindir = prefix / "bin"
        bindir.mkdir(parents=True, exist_ok=True)
        # Replace a running manager without truncating its executable.
        with tempfile.TemporaryDirectory(dir=bindir) as stage:
            for name in binaries:
                shutil.copy(target / "release" / name, stage)
            for name in binaries:
                (Path(stage) / name).replace(bindir / name)


def add_cache(parser):
    parser.add_argument("--cache-dir", help="vcpkg binary cache directory")


def add_mode(parser):
    parser.add_argument("-m", "--mode", "--preset", default=DEFAULT_PRESET,
                        choices=["debug", DEFAULT_PRESET, "cov", INSTALL_PRESET])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Build, test and install Pain')
    subparsers = parser.add_subparsers(dest="subparser_name", required=True)
    format_parser = subparsers.add_parser('format', aliases=['f'])
    format_parser.set_defaults(func=format_project)

    config_parser = subparsers.add_parser('config')
    config_parser.set_defaults(func=config_project)
    config_parser.add_argument('-c', '--clean', action='store_true')
    config_parser.add_argument('--hardware', action='store_true', help="include the hardware examples")
    config_parser.add_argument("-D", dest="defines", action="append", default=[], metavar="NAME=VALUE",
                               type=lambda value: "-D" + value, help="set a CMake cache variable")
    add_mode(config_parser)
    add_cache(config_parser)

    for action, handler in (("build", build_project), ("test", test_project)):
        action_parser = subparsers.add_parser(action, aliases=[action[0]])
        action_parser.set_defaults(func=handler)
        add_mode(action_parser)
        add_cache(action_parser)
        action_parser.add_argument("rest", metavar="target", nargs="*")

    line_parser = subparsers.add_parser('line')
    line_parser.set_defaults(func=line_project)

    install_parser = subparsers.add_parser('install', aliases=['i'])
    install_parser.set_defaults(func=install_project, mode=INSTALL_PRESET)
    add_cache(install_parser)
    install_parser.add_argument('component', nargs='?', choices=['core', 'management', *MANAGEMENT_BINARIES, 'all'], default='all')

    lint_parser = subparsers.add_parser('lint', aliases=['l'])
    lint_parser.set_defaults(func=lint_project)
    add_mode(lint_parser)
    add_cache(lint_parser)
    lint_parser.add_argument("target", nargs="?", choices=["pctl"])

    show_parser = subparsers.add_parser('show', aliases=['s'])
    show_parser.set_defaults(func=show_targets)

    args = parser.parse_args()
    try:
        args.func(args)
    except subprocess.CalledProcessError as error:
        if error.stdout:
            print(error.stdout)
        raise SystemExit(error.returncode) from None
    except FileNotFoundError as error:
        raise SystemExit(f"Not found: {error.filename} (see README.md)") from None
