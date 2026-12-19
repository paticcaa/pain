"""Opt-in test of the installed release and real processes, on loopback only."""

import http.server
import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path


class InstalledManager(unittest.TestCase):
    def setUp(self):
        # Let unittest tear down the detached services even if a job is cancelled.
        def terminate(signum, frame):
            # selectors transparently retries InterruptedError while waiting
            # for a child process, which would swallow the cancellation.
            raise RuntimeError(f"Received signal {signum}")

        previous = signal.signal(signal.SIGTERM, terminate)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        self.tmp = tempfile.TemporaryDirectory(prefix="pctl-integration-")
        self.root = Path(self.tmp.name)
        self.bin = Path("output/bin").resolve()
        self.env = dict(os.environ, PCTL_HOME=str(self.root), PCTL_CORE_DIR=str(self.bin))
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.shutdown)

    def call(self, *args, error=None):
        result = subprocess.run([self.bin / "pctl", "--json", *args], capture_output=True, text=True,
                                env=self.env, timeout=180)
        body = json.loads(result.stdout)
        self.assertEqual(body["api_version"], 1)
        self.assertEqual(result.returncode == 0, body["ok"])
        if error:
            self.assertEqual(body.get("error", {}).get("code"), error, body)
            return body["error"]
        if not body["ok"]:
            for log in self.root.glob("clusters/*/*/*.log"):
                print(log, log.read_text(errors="replace")[-2400:], flush=True)
        self.assertTrue(body["ok"], (args, body, result.stderr))
        return body["data"]

    def shutdown(self):
        for name in ["dev", "test"]:
            subprocess.run([self.bin / "pctl", "cluster", "stop", name, "--confirm", name],
                           capture_output=True, env=self.env, timeout=120)
        subprocess.run([self.bin / "pctl", "web", "stop"], capture_output=True, env=self.env, timeout=30)

    def check_diagnostics(self, name):
        for path in (self.root / "clusters" / name).glob("*/stdout.log"):
            diagnostics = path.read_text(errors="replace")
            for marker in ("ERROR: AddressSanitizer", "ERROR: LeakSanitizer"):
                pos = diagnostics.find(marker)
                if pos >= 0:
                    self.fail(f"{path}\n{diagnostics[pos:pos + 12000]}\n{diagnostics[-250:]}")

    def get(self, path):
        with urllib.request.urlopen(self.url + "/api/v1" + path, timeout=10) as response:
            return json.load(response)["data"]

    def deploy(self, name):
        print("Deploying", name, flush=True)
        result = self.call("cluster", "deploy", name)
        self.assertEqual(result["state"], "running")
        self.assertTrue(result["initialized"])
        self.assertTrue(result["cluster_id"])
        self.assertIsNone(result["instances"][0]["membership"])
        self.assertFalse((Path(result["instances"][0]["directory"]) / "data").exists())
        for node in result["instances"]:
            module = node["role"]
            self.assertIn(f"--{module}_listen_address={node['endpoint']}", node["args"])
            self.assertIn(f"--{module}_log_level=info", node["args"])
        for node in result["instances"][1:]:
            member = node["membership"]
            self.assertTrue(member["online"])
            self.assertGreater(member["last_heartbeat_ms"], 0)
            self.assertEqual(member["node"]["endpoint"], node["endpoint"])
            self.assertEqual(member["node"]["role"], "MS" if node["role"] == "asura" else "CS")
            self.assertFalse((Path(node["directory"]) / "identity.pb").exists())
        return result

    def sad(self, *args, success=True):
        result = subprocess.run([self.bin / "sad", "--log-level", "error", "--no-trace-export", *args],
                                cwd=self.root, env=self.env, capture_output=True, text=True, timeout=20)
        body = json.loads(result.stdout)
        self.assertEqual(result.returncode == 0, success, (args, result.stderr, body))
        self.assertEqual(body["header"]["status"] == 0, success, body)
        return body

    def sdk(self, cluster, pool, path, create=True, success=True):
        uri = (Path(cluster["directory"]) / "yama.servers").as_uri()
        result = subprocess.run([Path("bazel-bin/src/examples/pain_demo/pain_demo").resolve(),
                                 "--pain_demo_filesystem", uri, "--pain_demo_pool", pool,
                                 "--pain_demo_path", path,
                                 f"--pain_demo_create={str(create).lower()}",
                                 "--base_tracer_otlp_http_exporter_enable=false"],
                                cwd=self.root, env=self.env, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0 if success else 1, (result.stdout, result.stderr))
        if success:
            self.assertIn(f"opened {pool} {path}", result.stdout)
            self.assertEqual("append success, offset:" in result.stdout, create, result.stdout)
        return result

    def start_console(self, *options):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            addr = "127.0.0.1:" + str(listener.getsockname()[1])
        self.url = self.call("web", "start", "--listen", addr, *options)["url"]
        return addr


class ManagementPackage(InstalledManager):
    def test_management_package_can_run_and_be_replaced_without_a_core(self):
        local = self.root / "tools"
        local.mkdir()
        installed = local / "pctl"
        shutil.copy2(self.bin / "pctl", installed)
        self.bin = local
        self.env["PCTL_CORE_DIR"] = str(local)
        # Capture --open without launching a real browser on the test host.
        opener = local / "xdg-open"
        opener.write_text('#!/bin/sh\necho "$1" > "$PCTL_HOME/opened"\n')
        opener.chmod(0o755)
        self.env["PATH"] = f"{local}:{self.env['PATH']}"
        self.start_console("--open")
        self.assertIsNone(self.get("/version")["core"])
        types = {".html": "text/html", ".js": "text/javascript", ".svg": "image/svg+xml", ".css": "text/css"}
        for asset in Path("pctl/web/assets").iterdir():
            route = "/" if asset.name == "index.html" else "/" + asset.name
            with urllib.request.urlopen(self.url + route, timeout=10) as response:
                self.assertEqual(response.headers.get_content_type(), types[asset.suffix], route)
                self.assertEqual(response.read(), asset.read_bytes(), route)
        for _ in range(50):
            if (self.root / "opened").is_file():
                break
            time.sleep(.05)
        self.assertEqual((self.root / "opened").read_text().strip(), self.url)
        pid = self.call("web", "status")["pid"]
        self.call("cluster", "create", "dev", "--host", "127.0.0.1")
        # An atomic upgrade unlinks the old executable. That running console
        # must still issue its own CLI commands, and remain stoppable.
        replacement = local / ".next"
        shutil.copy2(installed, replacement)
        replacement.replace(installed)
        self.assertEqual(self.get("/clusters/dev")["state"], "draft")
        self.assertEqual(self.call("web", "status")["pid"], pid)
        self.call("web", "stop")
        self.assertFalse(self.call("web", "status")["running"])


class LocalClusters(InstalledManager):
    def add_external(self, cluster, role, discovery):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            endpoint = "127.0.0.1:" + str(sock.getsockname()[1])
        directory = self.root / f"external-{endpoint}"
        directory.mkdir()
        binary = {"ms": "asura", "cs": "oni"}[role]
        registration = self.sad("yama", "register-node", "--host", cluster["endpoint"],
                                "--role", role, "--endpoint", endpoint)
        members = self.sad("yama", "get-cluster", "--host", cluster["endpoint"])["nodes"]
        member = next(m for m in members if m["node"]["endpoint"] == endpoint)
        self.assertEqual(member["node"], registration["node"])
        self.assertFalse(member["online"])
        self.assertEqual(member["last_heartbeat_ms"], 0)
        cmd = [self.bin / binary, f"--{binary}_listen_address={endpoint}",
               "--common_cluster_rs_address=consul://pain-dev-yama",
               f"--consul_agent_addr=http://127.0.0.1:{discovery.server_port}",
               "--base_tracer_otlp_http_exporter_enable=false"]
        log = directory / "stdout.log"
        with log.open("w") as output:
            proc = subprocess.Popen(cmd, cwd=directory, stdout=output, stderr=subprocess.STDOUT)

        def stop():
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                    raise
            self.assertEqual(proc.returncode, 0, log.read_text(errors="replace")[-6000:])

        self.addCleanup(stop)
        for _ in range(20):
            if proc.poll() is not None:
                self.fail(log.read_text(errors="replace")[-2400:])
            members = self.call("cluster", "show", cluster["name"])["external_members"]
            if any(m["node"] == registration["node"] and m["online"] for m in members):
                return endpoint
            time.sleep(.25)
        self.fail(f"Missing heartbeat for {endpoint}: {members}")

    def test_mock_consul_discovery_and_explicit_registration(self):
        self.call("cluster", "create", "dev", "--host", "127.0.0.1", "--asuras", "1")
        dev = self.deploy("dev")
        host, port = dev["endpoint"].split(":")
        # Serve only the Consul health lookup, with no external agent or fixed ports.
        class Discovery(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path.split("?")[0] != "/v1/health/service/pain-dev-yama":
                    self.send_error(404)
                    return
                body = json.dumps([{"Service": {"Address": host, "Port": int(port)}}]).encode()
                self.send_response(200)
                self.send_header("X-Consul-Index", "1")
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Discovery)
        listener = threading.Thread(target=server.serve_forever, daemon=True)
        listener.start()
        self.addCleanup(server.server_close)
        self.addCleanup(listener.join, 5)
        self.addCleanup(server.shutdown)
        cs = self.add_external(dev, "cs", server)
        peers = {dev["instances"][1]["endpoint"], self.add_external(dev, "ms", server),
                 self.add_external(dev, "ms", server)}
        pool = self.call("pool", "create", "mixed", "--cluster", "dev", "--split-key", "/m")
        self.assertTrue(pool["ready"])
        for partition in pool["partitions"]:
            self.assertEqual(set(partition["peers"]), peers)
            self.assertNotIn(cs, partition["peers"])
        self.sdk(dev, "mixed", "/a/stream")
        for _ in range(20):
            current = self.call("cluster", "show", "dev")
            if all(set(p["active_peers"]) == peers for p in current["pools"][0]["partitions"]):
                break
            time.sleep(.25)
        else:
            self.fail(f"Waiting for local and external MS replicas: {current['pools']}")
        self.assertEqual(len(current["external_members"]), 3)
        self.assertEqual(len(current["instances"]), 3)
        self.assertEqual(sorted(m["replica_count"] for m in current["external_members"]), [0, 2, 2])
        self.assertIsNone(current["instances"][1]["stop_warning"])

    def test_membership_and_timeout(self):
        self.call("cluster", "create", "dev", "--host", "127.0.0.1", "--asuras", "1")
        dev = self.deploy("dev")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            endpoint = "127.0.0.1:" + str(sock.getsockname()[1])
        cmd = [self.bin / "oni", f"--oni_listen_address={endpoint}",
               f"--common_cluster_rs_address={dev['endpoint']}",
               "--base_tracer_otlp_http_exporter_enable=false"]
        # Neither an unknown address nor an MS registration permits this CS to join.
        self.assertNotEqual(subprocess.run(cmd, cwd=self.root, capture_output=True, timeout=10).returncode, 0)
        members = self.sad("yama", "get-cluster", "--host", dev["endpoint"])["nodes"]
        self.assertEqual(len(members), 2)
        args = ("yama", "register-node", "--host", dev["endpoint"], "--endpoint", endpoint)
        for _ in range(2):
            registered = self.sad(*args, "--role", "ms")
            self.assertEqual(registered["node"], {"role": "MS", "endpoint": endpoint})
        self.sad(*args, "--role", "cs", success=False)
        self.assertNotEqual(subprocess.run(cmd, cwd=self.root, capture_output=True, timeout=10).returncode, 0)
        members = self.sad("yama", "get-cluster", "--host", dev["endpoint"])["nodes"]
        self.assertEqual(len(members), 3)
        external = next(m for m in members if m["node"]["endpoint"] == endpoint)
        self.assertFalse(external["online"])
        self.assertEqual(external["last_heartbeat_ms"], 0)
        original = dev["instances"][-1]["membership"]
        self.call("instance", "stop", "oni-1", "--cluster", "dev", "--confirm", "oni-1")
        for _ in range(25):
            latest = self.call("cluster", "show", "dev")["instances"][-1]["membership"]
            if not latest["online"]:
                break
            time.sleep(.3)
        self.assertFalse(latest["online"])
        self.assertEqual(latest["node"], original["node"])
        started = self.call("instance", "start", "oni-1", "--cluster", "dev")
        current = started["instances"][-1]["membership"]
        self.assertTrue(current["online"])
        self.assertEqual(current["node"], original["node"])
        self.assertGreater(current["last_heartbeat_ms"], original["last_heartbeat_ms"])

    def test_custom_topology(self):
        self.call("cluster", "create", "dev", "--host", "127.0.0.1", "--asuras", "1", "--onis", "2")
        dev = self.deploy("dev")
        self.assertEqual(dev["running"], 4)
        self.assertEqual([i["id"] for i in dev["instances"]], ["yama-1", "asura-1", "oni-1", "oni-2"])
        _, asura, oni, _ = dev["instances"]
        self.assertEqual(dev["pools"], [])
        demo = self.sdk(dev, "streams", "/db/t042/wal", success=False)
        self.assertIn("Pool does not exist", demo.stderr)
        self.assertIsNone(asura["stop_warning"])
        self.call("pool", "create", "streams", "--cluster", "dev", error="conflict")
        self.call("pool", "create", "streams", "--cluster", "dev", "--replicas", "1",
                  "--split-key", "/z", "--split-key", "/a", error="invalid_argument")
        args = ("pool", "create", "streams", "--cluster", "dev", "--replicas", "1",
                "--split-key", "/a", "--split-key", "/z")
        pool = self.call(*args)
        self.assertTrue(pool["ready"])
        self.assertEqual([p["start_key"] for p in pool["partitions"]], ["", "/a", "/z"])
        self.assertEqual([p["end_key"] for p in pool["partitions"]], ["/a", "/z", ""])
        self.assertTrue(all(p["leader"] == asura["endpoint"] for p in pool["partitions"]))
        self.assertEqual(self.call(*args), pool)
        groups = pool["partitions"]
        chunk = self.sad("oni", "create-chunk", "--host", oni["endpoint"], "--partition-id",
                         str(groups[0]["id"]))
        self.assertTrue(chunk["chunk_id"])
        self.sdk(dev, "streams", "/db/t042/wal")
        self.sdk(dev, "streams", "/db//t042/wal", create=False)
        self.sdk(dev, "streams", "/z")
        self.sdk(dev, "streams", "/z", success=False)
        self.sad("asura", "open", "--host", asura["endpoint"], "--path", "/z", "--partition-id",
                 str(groups[1]["id"]), success=False)
        opened = self.sad("asura", "open", "--host", asura["endpoint"], "--path", "/z", "--partition-id",
                          str(groups[2]["id"]))
        self.assertEqual(opened["file_info"]["file_id"]["partition_id"], groups[2]["id"])
        parallel = self.call("pool", "create", "parallel", "--cluster", "dev", "--replicas", "1",
                             "--split-key", "/db/t042/")
        self.sdk(dev, "parallel", "/db/t042/wal", create=False, success=False)
        self.sdk(dev, "parallel", "/db/t042/wal")
        self.assertNotEqual(parallel["id"], pool["id"])
        self.assertEqual(len(self.call("pool", "list", "--cluster", "dev")["pools"]), 2)
        # Restarting just the MS reopens its local Raft groups under the same RS.
        restarted = self.call("instance", "restart", "asura-1", "--cluster", "dev", "--confirm", "asura-1")
        self.assertEqual(restarted["cluster_id"], dev["cluster_id"])
        self.assertEqual({p["id"] for p in restarted["pools"]}, {pool["id"], parallel["id"]})
        for name in ("streams", "parallel"):
            self.sdk(restarted, name, "/db/t042/wal", create=False)
        self.call("pool", "create", "streams", "--cluster", "dev", "--replicas", "1", error="conflict")
        self.assertIn("多数派", self.call("cluster", "show", "dev")["instances"][1]["stop_warning"])
        self.call("instance", "stop", "asura-1", "--cluster", "dev", error="confirmation_required")
        self.call("instance", "stop", "oni-1", "--cluster", "dev", "--confirm", "oni-2",
                  error="confirmation_required")
        partial = self.call("instance", "stop", "oni-1", "--cluster", "dev", "--confirm", "oni-1")
        self.assertEqual(partial["running"], 3)
        self.assertEqual(partial["instances"][-1]["pid"], restarted["instances"][-1]["pid"])

    def test_http_contract(self):
        addr = self.start_console()
        self.assertEqual(self.call("web", "start", "--listen", addr)["url"], self.url)
        self.call("web", "start", "--monitoring", error="conflict")
        self.assertTrue(self.call("web", "status")["healthy"])
        self.assertFalse(self.call("web", "status")["authentication"])
        headers = {"Content-Type": "application/json", "X-Pctl": "1", "Origin": self.url}
        for action, change, code in [
                ("", {"Origin": "http://other.invalid"}, 403),
                ("", {"Host": "other.invalid"}, 403),
                ("", {"X-Pctl": ""}, 403),
                ("/dev/unrecognized", {}, 400),
                ("/dev/instances/yama-1/unrecognized", {}, 400),
                ("/--home/delete", {}, 400)]:
            req = urllib.request.Request(self.url + "/api/v1/clusters" + action,
                                         data=b'{"name":"dev"}', headers={**headers, **change})
            with self.assertRaises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(req, timeout=10)
            self.assertEqual(error.exception.code, code, action)
        self.assertEqual(self.get("/clusters")["clusters"], [])

    def test_full_lifecycle(self):
        addr = self.start_console()
        self.assertEqual(self.get("/clusters")["clusters"], [])
        self.assertEqual(self.get("/version")["core"]["management_api"], 3)
        self.call("cluster", "create", "dev", "--host", "127.0.0.1")
        draft = self.get("/clusters/dev")
        self.assertEqual(draft["state"], "draft")
        self.assertEqual(draft["total"], 5)
        self.assertEqual(draft["active"], 0)
        targets = self.root / "monitoring/targets.json"
        self.assertEqual(json.loads(targets.read_text()), [])
        with socket.socket() as occupied:
            occupied.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            occupied.bind(("127.0.0.1", draft["instances"][0]["port"]))
            occupied.listen()
            self.call("cluster", "deploy", "dev", error="conflict")
            self.assertEqual(self.get("/clusters/dev")["state"], "failed")
        dev = self.deploy("dev")
        self.assertEqual(len(json.loads(targets.read_text())), 5)
        self.assertIn("内存数据", dev["instances"][-1]["stop_warning"])
        self.assertEqual(dev["instances"][-1]["stop_impact"],
                         {"kind": "stop_oni", "cluster": "dev", "instance": "oni-1"})
        self.assertIsNone(dev["instances"][1]["stop_warning"])
        self.assertIsNone(dev["instances"][1]["stop_impact"])
        self.assertEqual(dev["stop_impact"], {"kind": "stop_cluster", "cluster": "dev", "active": 5})
        pids = [i["pid"] for i in dev["instances"]]
        self.assertEqual([i["pid"] for i in self.deploy("dev")["instances"]], pids)
        yama_log = self.call("instance", "logs", "yama-1", "--cluster", "dev")["text"]
        self.assertEqual(yama_log.count("registered node"), 4, yama_log)
        self.assertNotIn("hget failed", yama_log)
        self.call("cluster", "delete", "dev", "--confirm", "dev", error="conflict")
        self.call("cluster", "edit", "dev", "--asuras", "1", error="conflict")
        copy = self.call("cluster", "copy", "dev", "test")
        self.assertEqual(copy["state"], "draft")
        self.assertFalse({i["port"] for i in dev["instances"]} & {i["port"] for i in copy["instances"]})
        second = self.deploy("test")
        self.assertNotEqual(dev["endpoint"], second["endpoint"])
        self.assertEqual(dev["pools"], [])
        self.assertEqual(self.call("pool", "list", "--cluster", "dev")["pools"], [])
        self.call("pool", "show", "default", "--cluster", "dev", error="not_found")
        pool = self.call("pool", "create", "default", "--cluster", "dev")
        self.assertEqual(pool["replica_count"], 3)
        self.assertTrue(pool["ready"])
        self.assertEqual(len(pool["partitions"]), 12)
        self.assertEqual(len({p["group"] for p in pool["partitions"]}), 12)
        peers = {i["endpoint"] for i in dev["instances"] if i["role"] == "asura"}
        for p in pool["partitions"]:
            self.assertEqual(set(p["peers"]), peers)
            self.assertIn(p["leader"], peers)
            elected = self.sad("asura", "leader", "--peers", ",".join(p["peers"]), "--group", p["group"])
            self.assertEqual(p["leader"], elected["leader"])
        self.assertEqual(self.call("pool", "show", "default", "--cluster", "dev")["id"], pool["id"])
        other = self.call("pool", "create", "other", "--cluster", "test", "--split-key", "/m")
        self.assertNotEqual(other["id"], pool["id"])
        # Use the same exported endpoint that an SDK client on the LAN sees.
        demo = subprocess.run(["bash", Path("scripts/test_pain_demo.sh").resolve(),
                               "--base_tracer_otlp_http_exporter_enable=false"],
                              cwd=self.root, env=dict(self.env, PCTL_CLUSTER="dev", PCTL_BIN=str(self.bin / "pctl")),
                              timeout=45, capture_output=True, text=True)
        self.assertEqual(demo.returncode, 0, (demo.stdout, demo.stderr))
        self.assertIn("PAIN_YAMA_ADDRESS: " + dev["endpoint"], demo.stdout)
        self.assertIn("opened default /hello.txt", demo.stdout)
        self.call("web", "stop")
        self.assertEqual(self.call("cluster", "show", "dev")["running"], 5)
        self.call("web", "start", "--listen", addr)
        self.assertEqual(len(self.get("/clusters")["clusters"]), 2)
        # Stop the actual leader for the path just created. Reopen through the
        # remaining majority after the RS has expired the stopped MS's report.
        part = next(p for p in pool["partitions"] if p["start_key"] <= "/hello.txt" and
                    (not p["end_key"] or "/hello.txt" < p["end_key"]))
        leader = next(i["id"] for i in dev["instances"] if i["endpoint"] == part["leader"])
        self.call("instance", "stop", leader, "--cluster", "dev")
        partial = self.get("/clusters/dev")
        self.assertEqual(partial["state"], "partial")
        survivor = next(i for i in partial["instances"] if i["role"] == "asura" and i["id"] != leader)
        warning = survivor["stop_warning"]
        self.assertIn("多数派", warning)
        error = self.call("instance", "stop", survivor["id"], "--cluster", "dev", error="confirmation_required")
        self.assertEqual(warning, error["reason"])
        self.assertEqual(survivor["stop_impact"], error["impact"])
        self.assertEqual(error["impact"], {"kind": "lose_quorum", "cluster": "dev",
                                          "instance": survivor["id"], "affected": len(pool["partitions"])})
        self.call("instance", "restart", "oni-1", "--cluster", "dev", error="confirmation_required")
        remaining = peers - {part["leader"]}
        for _ in range(60):
            current = self.call("pool", "show", "default", "--cluster", "dev")
            if current["ready"] and all(set(p["active_peers"]) == remaining for p in current["partitions"]):
                break
            time.sleep(.4)
        else:
            self.fail(f"Waiting for new leaders among {remaining}: {current}")
        self.sdk(dev, "default", "/hello.txt", create=False)
        self.call("pool", "create", "unavailable", "--cluster", "dev", error="conflict")
        rejoined = self.call("instance", "start", leader, "--cluster", "dev")
        member = next(i["membership"] for i in rejoined["instances"] if i["id"] == leader)
        self.assertEqual(member["replica_count"], len(pool["partitions"]))
        self.assertEqual(len(rejoined["pools"]), 1)
        self.sdk(rejoined, "default", "/hello.txt", create=False)
        self.assertTrue(self.call("instance", "logs", leader, "--cluster", "dev")["text"])
        warning = self.call("instance", "restart", "yama-1", "--cluster", "dev", error="confirmation_required")
        self.assertIn("Pool", warning["reason"])
        self.assertEqual(warning["impact"], {"kind": "stop_yama", "cluster": "dev", "instance": "yama-1"})
        fresh = self.call("instance", "restart", "yama-1", "--cluster", "dev", "--confirm", "yama-1")
        self.assertNotEqual(fresh["cluster_id"], dev["cluster_id"])
        self.assertTrue(fresh["initialized"])
        self.assertEqual(fresh["pools"], [])
        for before, after in zip(rejoined["instances"][1:], fresh["instances"][1:]):
            self.assertEqual(after["pid"], before["pid"])
            self.assertEqual(after["membership"]["node"], before["membership"]["node"])
            self.assertTrue(after["membership"]["online"])
            self.assertEqual(after["membership"]["replica_count"], 0)
        self.call("pool", "show", "default", "--cluster", "dev", error="not_found")
        new_pool = self.call("pool", "create", "default", "--cluster", "dev", "--split-key", "/m")
        self.assertNotEqual(new_pool["id"], pool["id"])
        self.assertTrue(new_pool["ready"])
        self.sdk(fresh, "default", "/hello.txt", create=False, success=False)
        self.sdk(fresh, "default", "/hello.txt")
        self.assertEqual(self.get("/clusters/dev")["running"], 5)
        # An unexpected exit must stay visible until explicitly recovered.
        os.kill(second["instances"][-1]["pid"], signal.SIGINT)
        for _ in range(50):
            time.sleep(.2)
            if self.get("/clusters/test")["instances"][-1]["health"] == "exited":
                break
        self.assertEqual(self.get("/clusters/test")["instances"][-1]["health"], "exited")
        self.assertEqual(self.call("cluster", "start", "test")["running"], 5)
        self.call("cluster", "stop", "dev", error="confirmation_required")
        self.assertEqual(self.call("cluster", "stop", "dev", "--confirm", "dev")["state"], "stopped")
        self.check_diagnostics("dev")
        self.call("cluster", "delete", "dev", error="confirmation_required")
        self.call("cluster", "delete", "dev", "--confirm", "dev")
        self.assertFalse((self.root / "clusters" / "dev").exists())
        self.assertEqual({t["labels"]["cluster"] for t in json.loads(targets.read_text())}, {"test"})
        self.assertEqual(self.get("/clusters/test")["running"], 5)
        # Exercise restart with a real Raft snapshot even if there have been
        # no SDK writes. Restarting sooner can bypass snapshot recovery.
        self.wait_for_snapshots("test")
        rejoined = self.call("instance", "restart", "asura-1", "--cluster", "test")
        self.assertEqual(rejoined["pools"][0]["id"], other["id"])
        self.assertTrue(rejoined["pools"][0]["ready"])
        self.call("cluster", "stop", "test", "--confirm", "test")
        self.check_diagnostics("test")
        # Only new deployments should depend on the currently installed core.
        self.env["PCTL_CORE_DIR"] = str(self.root / "uninstalled")
        self.assertIsNone(self.call("version")["core"])
        started = self.call("cluster", "start", "test")
        self.assertEqual(started["running"], 5)
        self.assertEqual(started["core"], second["core"])
        self.assertNotEqual(started["cluster_id"], second["cluster_id"])
        self.assertTrue(started["initialized"])
        self.assertTrue(all(i["membership"]["online"] for i in started["instances"][1:]))
        self.assertEqual(started["pools"], [])

    def wait_for_snapshots(self, name):
        path = self.root / "clusters" / name
        for _ in range(100):
            files = list(path.glob("asura-*/data/*/snapshot/snapshot_*/__raft_snapshot_meta"))
            if len({f.relative_to(path).parts[0] for f in files}) == 3:
                return
            time.sleep(.5)
        self.fail("Expected a snapshot for each Asura before restart")


if __name__ == "__main__":
    unittest.main(verbosity=2)
