"""Opt-in test of the installed release and real processes, on loopback only."""

import fcntl
import hashlib
import http.client
import http.server
import io
import json
import os
import select
import shutil
import signal
import socket
import sqlite3
import struct
import subprocess
import tarfile
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import otlp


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
        self.env = dict(os.environ, PCTL_HOME=str(self.root), PCTL_CORE_DIR=str(self.bin),
                        LD_PRELOAD=os.environ["PCTL_TEST_HOST"], TEST_ACCOUNT=str(self.root))
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.shutdown)

    def sql(self, statement, *values):
        with closing(sqlite3.connect(self.root / "pctl.sqlite3")) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            return db.execute(statement, values).fetchall()

    def call(self, *args, error=None, program=None, env=None):
        result = subprocess.run([program or self.bin / "pctl", "--json", *args], capture_output=True,
                                text=True, env=env or self.env, timeout=180)
        body = json.loads(result.stdout)
        self.assertEqual(body["api_version"], 2)
        self.assertEqual(result.returncode == 0, body["ok"])
        if error:
            self.assertEqual(body.get("error", {}).get("code"), error, body)
            return body["error"]
        if not body["ok"]:
            for log in self.root.glob("nodes/*/*/*.log"):
                print(log, log.read_text(errors="replace")[-2400:], flush=True)
        self.assertTrue(body["ok"], (args, body, result.stderr))
        return body["data"]

    def shutdown(self):
        for name in ["dev", "test"]:
            subprocess.run([self.bin / "pctl", "cluster", "stop", name, "--confirm", name],
                           capture_output=True, env=self.env, timeout=120)
        for service in ("web", "daemon"):
            subprocess.run([self.bin / "pctl", service, "stop"], capture_output=True, env=self.env, timeout=30)

    def member_events(self, count, name="dev"):
        for _ in range(120):
            rows = self.call("cluster", "events", name, "--source", "yama")["events"]
            if len(rows) >= count:
                self.assertEqual(len(rows), count)
                return rows
            time.sleep(0.1)
        self.fail(f"Rinne did not collect {count} member events for {name}: {rows}")

    def node_dir(self, name):
        config = self.call("cluster", "show", name)["config"]
        return self.root / "nodes" / config["deployment_id"]

    def check_diagnostics(self, name):
        for path in self.node_dir(name).glob("*/stdout.log"):
            diagnostics = path.read_text(errors="replace")
            for marker in ("ERROR: AddressSanitizer", "ERROR: LeakSanitizer"):
                pos = diagnostics.find(marker)
                if pos >= 0:
                    self.fail(f"{path}\n{diagnostics[pos:pos + 12000]}\n{diagnostics[-250:]}")

    def get(self, path):
        with urllib.request.urlopen(self.url + "/api/v1" + path, timeout=10) as response:
            return json.load(response)["data"]

    def post(self, path, body, status=200):
        binary = isinstance(body, bytes)
        headers = {"Origin": self.url, "X-Pctl": "1",
                   "Content-Type": "application/octet-stream" if binary else "application/json"}
        req = urllib.request.Request(self.url + "/api/v1" + path, headers=headers,
                                     data=body if binary else json.dumps(body).encode())
        try:
            response = urllib.request.urlopen(req, timeout=180)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            result = json.load(response)
            self.assertEqual(response.status, status, result)
            self.assertEqual(result["ok"], status == 200, result)
            return result["data"] if result["ok"] else result["error"]

    def deploy(self, name):
        print("Deploying", name, flush=True)
        result = self.call("cluster", "deploy", name)
        self.assertEqual(result["state"], "running")
        self.assertTrue(result["initialized"])
        self.assertTrue(result["cluster_id"])
        self.assertEqual(result["cluster_id"], result["config"]["cluster_id"])
        peers = [i["endpoint"] for i in result["instances"] if i["role"] == "yama"]
        self.assertIn(result["yama_leader"], peers)
        self.assertEqual(result["endpoint"], peers[0] if len(peers) == 1 else "list://" + ",".join(peers))
        self.assertEqual((Path(result["directory"]) / "yama.servers").read_text().splitlines(), peers)
        for node in result["instances"]:
            module = node["role"]
            self.assertIn(f"--pain_{module}_listen_address={node['endpoint']}", node["args"])
            self.assertIn(f"--pain_{module}_log_level=info", node["args"])
            if module == "yama":
                self.assertIsNone(node["membership"])
                self.assertIn(f"--pain_yama_cluster_id={result['cluster_id']}", node["args"])
                if len(peers) > 1:
                    self.assertIn("--pain_yama_raft_peers=" + ",".join(peers), node["args"])
                replica = Path(node["directory"]) / "data" / f"yama-{result['cluster_id']}"
                self.assertTrue((replica / "db" / "CURRENT").is_file())
                self.assertTrue((replica / "log" / "log_meta").is_file())
                continue
            member = node["membership"]
            self.assertTrue(member["online"])
            self.assertGreater(member["node"]["id"], 0)
            args = Path(f"/proc/{node['pid']}/cmdline").read_bytes().decode().split("\0")
            self.assertIn(f"--pain_{module}_cluster_id={result['cluster_id']}", args)
            self.assertIn(f"--pain_{module}_id={member['node']['id']}", args)
            self.assertEqual(args[1:-1], node["args"])
            self.assertFalse(any("yama_address" in a or "heartbeat" in a for a in args))
            self.assertGreater(member["last_heartbeat_ms"], 0)
            self.assertEqual(member["node"]["endpoint"], node["endpoint"])
            self.assertEqual(member["node"]["role"], node["role"])
            saved = Path(node["directory"]) / "node-id.json"
            self.assertEqual(json.loads(saved.read_text()), member["node"]["id"])
        return result

    def sad(self, *args, success=True):
        result = subprocess.run([self.bin / "sad", "--log-level", "error", "--no-trace-export", *args],
                                cwd=self.root, env=self.env, capture_output=True, text=True, timeout=20)
        body = json.loads(result.stdout)
        self.assertEqual(result.returncode == 0, success, (args, result.stderr, body))
        self.assertEqual(body["header"]["status"] == 0, success, body)
        return body

    def sdk(self, cluster, pool, path, create=True, success=True, consul=None):
        uri = (Path(cluster["directory"]) / "yama.servers").as_uri()
        discovery = []
        if consul:
            uri = "consul://pain-dev-yama"
            discovery = [f"--consul_agent_addr=http://127.0.0.1:{consul.server_port}"]
        result = subprocess.run([Path(os.environ["PAIN_DEMO"]), *discovery,
                                 "--pain_demo_filesystem", uri, "--pain_demo_pool", pool,
                                 "--pain_demo_path", path,
                                 f"--pain_demo_create={str(create).lower()}",
                                 "--pain_base_tracer_otlp_http_exporter_enable=false"],
                                cwd=self.root, env=self.env, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0 if success else 1, (result.stdout, result.stderr))
        if success:
            self.assertIn(f"opened {pool} {path}", result.stdout)
            self.assertRegex(result.stdout, r"file_id=[0-9a-f]{32}\b")
            self.assertNotIn("append success", result.stdout)
        return result

    def start_console(self, *options):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            addr = "127.0.0.1:" + str(listener.getsockname()[1])
        self.url = self.call("web", "start", "--listen", addr, *options)["url"]
        return addr

    def agent_root(self, host):
        return self.root / host / "deployment/pain/machine/agent"

    def ssh_home(self, with_core=False, console=True):
        # Run the same fixed remote script with an isolated HOME instead of
        # making an SSH connection or writing to the test user's home.
        tools = self.root / "tools"
        tools.mkdir()
        ssh = tools / "ssh"
        ssh.write_text("""#!/usr/bin/python3
import os, sys
assert '-oBatchMode=yes' in sys.argv
assert sys.argv[-3] == '--' and sys.argv[-2] in ['127.0.0.1', '127.0.0.2', '127.0.0.3']
with open(os.environ['HOME'] + '/calls', 'a') as calls:
    print('install' if 'install-agent' in sys.argv[-1] else 'inspect', file=calls)
os.environ['TEST_ACCOUNT'] = os.path.join(os.environ['HOME'], sys.argv[-2])
os.execl('/bin/sh', 'sh', '-c', sys.argv[-1])
""")
        ssh.chmod(0o700)
        self.env.update(HOME=str(self.root), PATH=f"{tools}:{self.env['PATH']}",
                        PCTL_CORE_DIR=str(self.bin if with_core else self.root / "missing"))
        if console:
            self.start_console()
            return self.call("daemon", "start")["manager_id"]

    def agent_daemon(self, root, *args, error=None):
        account = self.root / root.relative_to(self.root).parts[0]
        return self.call("--home", root, "--core-dir", root / "missing", *args,
                         program=root / "pctl-daemon", env=dict(self.env, TEST_ACCOUNT=str(account)), error=error)

    def start_agent(self, host, manager):
        with socket.socket() as listener:
            listener.bind((host, 0))
            addr = f"{host}:{listener.getsockname()[1]}"
        root = self.agent_root(host)
        root.parent.mkdir(parents=True, mode=0o700)
        root.mkdir()
        program = root / "pctl-daemon"
        shutil.copy2(self.bin / "pctl-daemon", program)

        def daemon(*args):
            return self.agent_daemon(root, *args)

        self.addCleanup(daemon, "stop")
        daemon("start", "--listen", addr, "--manager-id", manager)
        return root, daemon, addr

    def change_agent_build(self, root, running=True):
        self.agent_daemon(root, "stop")
        with (root / "pctl-daemon").open("ab") as f:
            f.write(b"other build")
        if running:
            self.agent_daemon(root, "start")


class ManagementPackage(InstalledManager):
    def test_host_metrics_follow_registered_machines_independently_of_processes(self):
        manager = self.ssh_home()
        root, daemon, addr = self.start_agent("127.0.0.2", manager)
        draft = self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--machine", addr)
        local, remote = [m["machine_id"] for m in draft["config"]["machines"]]
        path = "/clusters/dev/metrics"
        first = self.get(path)
        self.assertEqual(set(first), {local, remote})
        # Sampling continues without an open console or deployed instances.
        self.call("web", "stop")
        time.sleep(3.2)
        self.start_console()
        current = self.get(path)
        for key, sample in current.items():
            self.assertGreater(sample["time_ms"], (first[key] or {}).get("time_ms", 0))
            self.assertNotIn("history", sample)
            for field in ("cpu", "memory"):
                self.assertTrue(0 <= sample[field] <= 100, sample)
            for field in ("read", "write", "rx", "tx"):
                self.assertTrue(sample[field] is None or sample[field] >= 0, sample)
        selected = path + "?machine_id=" + remote
        detail = self.get(selected)
        self.assertEqual(list(detail), [remote])
        history, = detail[remote]["history"]
        self.assertLess(history["from_ms"], detail[remote]["time_ms"])
        self.assertIsNotNone(history["cpu"][-1])
        self.assertIsNotNone(history["memory"][0])
        for field in ("cpu", "memory", "io", "network"):
            self.assertEqual(len(history[field]), len(history["cpu"]))
        with self.assertRaises(urllib.error.HTTPError) as error:
            self.get(path + "?machine_id=" + str(uuid.uuid4()))
        self.assertEqual(error.exception.code, 404)
        daemon("stop")
        partial = self.get(path)
        self.assertIsNone(partial[remote])
        self.assertIsNotNone(partial[local])
        self.assertFalse((root / "nodes").exists())
        daemon("start")
        for _ in range(30):
            restarted = self.get(selected)[remote]
            if restarted:
                break
            time.sleep(.1)
        self.assertIsNotNone(restarted)
        self.assertGreater(restarted["history"][0]["from_ms"], detail[remote]["time_ms"])

    def test_event_pages_are_shared_by_rinne_and_cli(self):
        self.start_console()
        path = "/clusters/dev/events"
        create = ("cluster", "create", "dev", "--machine", "127.0.0.1")
        key = self.call(*create)["config"]["deployment_id"]
        edit = ("cluster", "edit", "dev", "--asuras", "1")
        self.call(*edit)
        page = self.get(path + "?limit=1&since=7d&source=pctl&level=success&object=dev")
        self.assertEqual(page["deployment_id"], key)
        self.assertEqual(page["events"][0]["id"], "2")
        self.assertIsNone(page["checkpoint"])
        self.call(*edit)
        self.call(*edit)
        live = self.call("cluster", "events", "dev", "--after", page["head_checkpoint"])
        self.assertEqual([e["id"] for e in live["events"]], ["4"])
        self.assertIsNone(live["checkpoint"])
        more = self.call("cluster", "events", "dev", "--cursor", page["next_cursor"])
        self.assertEqual([e["id"] for e in more["events"]], ["1"])
        self.assertIsNone(more["next_cursor"])
        delta = self.get(path + "?after=" + more["checkpoint"])
        self.assertEqual(delta["events"], live["events"])
        self.assertEqual([e["id"] for e in delta["events"]], ["4"])
        self.assertIsNone(delta["checkpoint"])
        delta = self.get(path + "?cursor=" + delta["next_cursor"])
        self.assertEqual([e["id"] for e in delta["events"]], ["3"])
        self.assertIsNone(delta["next_cursor"])
        self.assertEqual(self.get(path + "?after=" + delta["checkpoint"])["events"], [])
        self.assertEqual(self.get(path + "?kind=edit")["events"],
                         self.call("cluster", "events", "dev", "--kind", "edit")["events"])
        self.assertEqual(self.get(path + "?instance=asura-1")["events"], [])
        self.assertEqual(self.get(path + "?level=warning")["events"], [])
        self.assertEqual(self.get(path + "?object=Dev")["events"], [])
        self.assertEqual(self.get(path + "?source=pctl%27%20OR%201%3D1")["events"], [])

        def reject(query, status, code):
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.get(path + "?" + query)
            self.assertEqual(error.exception.code, status)
            self.assertEqual(json.load(error.exception)["error"]["code"], code)

        for query in ("limit=0", "limit=abc", "level=bad", "since=bad", "unknown=1",
                      "cursor=bad", "kind=edit&after=" + delta["checkpoint"]):
            reject(query, 400, "invalid_argument")
        self.call("cluster", "delete", "dev", "--confirm", "dev")
        self.call(*create)
        reject("after=" + more["checkpoint"], 410, "cursor_expired")
        reject("cursor=" + page["next_cursor"], 410, "cursor_expired")

    def test_otlp_receiver_and_bounded_drain(self):
        config = self.call("cluster", "create", "dev", "--machine", "127.0.0.1")["config"]
        daemon = self.call("daemon", "status")
        target = daemon["otlp_endpoint"]
        self.assertTrue(target.startswith("http://127.0.0.1:"))
        self.assertNotEqual(target, daemon["url"] + "/v1/logs")
        event = otlp.record("127.0.0.1:8002")
        # A draft has no assignment on the worker yet. Supply its local snapshot
        # without requiring a Pain core in the standalone management-package job.
        otlp.send(target, otlp.batch(config, event), rejected=1)
        node = self.root / "nodes" / config["deployment_id"]
        node.mkdir(parents=True)
        (node / "cluster.json").write_text(json.dumps(config))
        otlp.send(target, b"")
        otlp.send(target, b"\xff", 400)
        otlp.send(target, bytes(65537), 413)
        otlp.send(target, b"", 415, **{"Content-Type": "application/json"})
        otlp.send(target, b"", 403, Origin="http://localhost")
        otlp.send(target, b"", 403, Host="other.invalid")
        otlp.send(target, b"", 415, **{"Content-Encoding": "gzip"})
        otlp.send(target, otlp.batch(config, event) * 33, 400)
        otlp.send(target, otlp.batch(config, event, service="oni")
                  + otlp.batch(config, event, instance="yama-2")
                  + otlp.batch(dict(config, cluster_id=9), event)
                  + otlp.batch(config, event + otlp.record("127.0.0.1:8002", kind="")
                               + otlp.record("127.0.0.1:8002", extra=otlp.attribute(6, "key", "private"))),
                  rejected=5)

        def drain(status=200, **headers):
            with closing(http.client.HTTPConnection(daemon["url"].split("//")[1], timeout=5)) as conn:
                conn.request("POST", "/api/v1/nodes/events/drain", b"", {
                    "X-Pctl-Manager-Id": daemon["manager_id"], "X-Pctl-Machine-Id": daemon["machine_id"],
                    "X-Pctl": "1", **headers})
                response = conn.getresponse()
                self.assertEqual(response.status, status)
                if status == 200:
                    return json.load(response)["data"]["events"]

        for field in ("X-Pctl-Machine-Id", "X-Pctl-Manager-Id"):
            drain(403, **{field: str(uuid.uuid4())})
        drain(403, Origin="http://localhost")
        rows = drain()
        self.assertEqual(len(rows), 1)
        self.assertNotIn("private", json.dumps(rows))
        self.assertEqual(drain(), [])
        otlp.send(target, otlp.batch(config, event * 257), rejected=1)
        for _ in range(3):
            otlp.send(target, otlp.batch(config, event * 256))
        otlp.send(target, otlp.batch(config, event * 2), rejected=2)
        self.assertEqual([len(drain()) for _ in range(5)], [256, 256, 256, 256, 0])
        self.assertEqual((self.root / "daemon/stdout.log").read_text().count("Events:"), 1)
        otlp.send(target, otlp.batch(config, event))
        self.call("daemon", "stop")
        self.assertEqual(self.call("daemon", "start")["otlp_endpoint"], target)
        self.assertEqual(drain(), [])
        self.call("daemon", "stop")
        with socket.socket() as occupied:
            occupied.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            occupied.bind(("127.0.0.1", urllib.parse.urlsplit(target).port))
            occupied.listen()
            self.assertNotEqual(self.call("daemon", "start")["otlp_endpoint"], target)
            self.assertEqual(drain(), [])

    def test_rinne_expires_idle_events_without_page_requests(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1")
        self.assertEqual(self.sql("SELECT count(*) FROM events"), [(1,)])
        self.sql("UPDATE events SET received_ms=received_ms-4*86400000")
        (self.root / "pctl.toml").write_text("[events]\nretention_days = 3\n")
        self.start_console()
        for _ in range(50):
            if not self.sql("SELECT 1 FROM events"):
                break
            time.sleep(0.1)
        self.assertEqual(self.sql("SELECT count(*) FROM events"), [(0,)])
        self.assertEqual(self.sql("SELECT last_event_id FROM clusters"), [(1,)])

    def test_rinne_bounds_drains_and_rechecks_the_responder(self):
        config = self.call("cluster", "create", "dev", "--machine", "127.0.0.1")["config"]
        daemon = self.call("daemon", "status")
        self.call("daemon", "stop")
        # Pin without a core and replace the daemon with a slow responder.
        self.sql("UPDATE clusters SET phase='pinned', pinned_version='test', management_api=9")
        event = dict(name="dev", deployment_id=config["deployment_id"], cluster_id=config["cluster_id"],
                     role="oni", endpoint="127.0.0.1:8102", online=True, time_ms=1000)
        calls = []
        released = threading.Event()

        class Agent(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                calls.append(self.path)
                n = len(calls)
                if n == 1:
                    released.wait(10)
                    return
                machine = str(uuid.uuid4()) if n == 2 else daemon["machine_id"]
                rows = [dict(event, node_id=n)] if n <= 3 else []
                data = dict(machine_id=machine, manager_id=daemon["manager_id"], events=rows)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(dict(api_version=2, ok=True, data=data)).encode())

        port = int(daemon["url"].rsplit(":", 1)[1])
        with http.server.ThreadingHTTPServer(("127.0.0.1", port), Agent) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                self.start_console()
                self.assertEqual(self.member_events(1)[0]["object"], "oni:3")
                self.assertEqual(calls[:3], ["/api/v1/nodes/events/drain"] * 3)
                self.assertEqual((self.root / "web/stdout.log").read_text().count("drain failed"), 1)
            finally:
                released.set()
                server.shutdown()
                thread.join()

    def test_daemon_and_web_have_independent_lifecycles(self):
        self.call("web", "start", "--manager", "127.0.0.1:8888", error="invalid_argument")
        self.call("daemon", "start", "--manager-id", "not-a-uuid", error="invalid_argument")
        addr = self.start_console()
        self.assertFalse(self.call("daemon", "status")["running"])
        self.call("daemon", "start", "--listen", addr, error="conflict")
        self.assertFalse((self.root / "deployment/pain/machine/owner.json").exists())
        with ThreadPoolExecutor(max_workers=4) as pool:
            starts = list(pool.map(lambda _: self.call("daemon", "start"), range(4)))
        first = starts[0]
        self.assertEqual({s["pid"] for s in starts}, {first["pid"]})
        self.assertEqual(first["role"], "daemon")
        self.assertNotEqual(first["machine_id"], first["manager_id"])
        daemon = self.bin / "pctl-daemon"
        self.assertEqual(Path(f"/proc/{first['pid']}/exe").resolve(), daemon)
        self.assertEqual(self.call("status", program=daemon)["pid"], first["pid"])
        with urllib.request.urlopen(first["url"] + "/health", timeout=5) as health:
            self.assertEqual(health.getheader("X-Pctl-Service"), "daemon")
            self.assertEqual(health.getheader("X-Pctl-Build"), hashlib.sha256(daemon.read_bytes()).hexdigest())
            self.assertEqual(health.getheader("X-Pctl-Machine-Id"), first["machine_id"])
            self.assertEqual(health.getheader("X-Pctl-Manager-Id"), first["manager_id"])
        # The local listener enforces exactly the same node API as a remote one.
        owner = {"X-Pctl-Manager-Id": first["manager_id"], "X-Pctl-Machine-Id": first["machine_id"]}
        for headers, status in [({}, 403), ({**owner, "Origin": self.url}, 403), (owner, 200)]:
            with closing(http.client.HTTPConnection(first["url"].split("//")[1], timeout=5)) as conn:
                conn.request("POST", "/api/v1/nodes/test/action", b'{"action":"status"}',
                             {"Content-Type": "application/json", "X-Pctl": "1", **headers})
                self.assertEqual(conn.getresponse().status, status)
        self.assertTrue(first["healthy"])
        self.assertTrue(first["url"].startswith("http://127.0.0.1:"))
        self.assertEqual(self.call("daemon", "start")["pid"], first["pid"])
        self.assertNotEqual(self.call("web", "status")["pid"], first["pid"])
        self.call("daemon", "start", "--manager-id", str(uuid.uuid4()), error="conflict")
        with self.assertRaises(urllib.error.HTTPError) as error:
            urllib.request.urlopen(first["url"] + "/api/v1/clusters", timeout=5)
        self.assertEqual(error.exception.code, 404)
        self.call("web", "stop")
        self.assertEqual(self.call("daemon", "status")["pid"], first["pid"])
        new_addr = self.start_console()
        self.assertTrue(self.get("/version")["web"])
        pid_file = self.root / "daemon/pid.json"
        shutil.copyfile(self.root / "web/pid.json", pid_file)
        try:
            self.call("daemon", "stop", error="conflict")
            self.assertTrue(self.get("/version")["web"])
        finally:
            pid_file.unlink(missing_ok=True)
        self.assertEqual(self.call("daemon", "status")["pid"], first["pid"])
        self.call("daemon", "stop")
        stopped = self.call("daemon", "status")
        self.assertFalse(stopped["running"])
        self.assertEqual(stopped["machine_id"], first["machine_id"])
        self.assertEqual(self.call("web", "status")["url"], "http://" + new_addr)
        self.assertTrue(self.get("/version")["web"])
        second = self.call("daemon", "start")
        self.assertEqual(second["manager_id"], first["manager_id"])
        self.assertEqual(second["machine_id"], first["machine_id"])
        self.assertNotEqual(second["pid"], first["pid"])

    def test_concurrent_first_starts_from_different_homes(self):
        homes = [self.root / name for name in ("east", "west")]
        for home in homes:
            self.addCleanup(self.call, "--home", home, "daemon", "stop")

        def start(home):
            result = subprocess.run([self.bin / "pctl", "--home", home, "--json", "daemon", "start"],
                                    env=self.env, capture_output=True, timeout=40)
            return json.loads(result.stdout)

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(start, homes))
        winner, = [i for i, result in enumerate(results) if result["ok"]]
        loser = 1 - winner
        self.assertEqual(results[loser]["error"]["code"], "conflict", results[loser])
        self.assertFalse((homes[loser] / "daemon/settings.json").exists())
        owner = json.loads((self.root / "deployment/pain/machine/owner.json").read_text())
        self.assertEqual(owner["home"], str(homes[winner]))
        self.assertEqual(owner["machine_id"], results[winner]["data"]["machine_id"])
        self.call("--home", homes[winner], "daemon", "stop")
        error = self.call("--home", homes[loser], "daemon", "start", error="conflict")
        self.assertIn(str(homes[winner]), error["message"])

    def test_machine_registration_outlives_the_daemon_and_ignores_home_overrides(self):
        first = self.call("daemon", "start")
        owner = self.root / "deployment/pain/machine/owner.json"
        original = owner.read_bytes()
        other = self.root / "other"
        self.env["HOME"] = str(other)
        self.call("--home", other, "daemon", "start", error="conflict")
        self.assertEqual(self.call("daemon", "status")["pid"], first["pid"])
        self.call("daemon", "stop")
        with socket.socket() as sock:
            sock.bind(("127.0.0.2", 0))
            addr = f"127.0.0.2:{sock.getsockname()[1]}"
        for args in [(), ("--manager-id", str(uuid.uuid4()))]:
            self.call("--home", other, "daemon", "start", "--listen", addr, *args, error="conflict")
        self.call("daemon", "start", "--listen", addr, error="conflict")
        self.assertEqual(owner.read_bytes(), original)
        self.assertFalse((other / "daemon/settings.json").exists())
        owner.unlink()
        self.call("daemon", "start", error="conflict")
        self.assertFalse(owner.exists())
        owner.write_bytes(original)
        self.assertEqual(self.call("daemon", "start")["machine_id"], first["machine_id"])

    def test_missing_identity_does_not_reassign_a_catalog_or_worker(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1")
        catalog_id = self.root / "catalog-id.json"
        catalog_id.unlink()
        self.call("daemon", "start", error="conflict")
        self.call("cluster", "copy", "dev", "test", error="conflict")
        self.assertFalse(catalog_id.exists())

        worker = self.root / "worker"
        (worker / "nodes").mkdir(parents=True)
        self.addCleanup(self.call, "--home", worker, "daemon", "stop")
        for home in (self.root, worker):
            settings = home / "daemon/settings.json"
            previous = settings.read_bytes() if settings.exists() else None
            self.call("--home", home, "daemon", "start", "--manager-id", str(uuid.uuid4()),
                      error="conflict")
            self.assertEqual(settings.read_bytes() if settings.exists() else None, previous)

    def test_interrupted_delete_keeps_reservations_until_retry(self):
        create = ("cluster", "create", "dev", "--machine", "127.0.0.1")
        before = self.call(*create)["config"]
        self.sql("""CREATE TRIGGER reject_delete BEFORE DELETE ON clusters
                    BEGIN SELECT RAISE(ABORT, 'interrupted deletion'); END""")
        self.call("cluster", "delete", "dev", "--confirm", "dev", error="conflict")
        self.assertEqual(self.sql("SELECT phase FROM clusters"), [("deleting",)])
        self.assertEqual(self.sql("SELECT count(*) FROM instances"), [(len(before["instances"]),)])
        self.assertFalse((self.root / "clusters/dev").exists())
        self.sql("DROP TRIGGER reject_delete")
        self.call("cluster", "delete", "dev", "--confirm", "dev")
        self.assertEqual(self.sql("SELECT count(*) FROM instances"), [(0,)])
        self.assertEqual(self.sql("SELECT count(*) FROM machines"), [(1,)])
        after = self.call(*create)["config"]
        self.assertGreater(after["cluster_id"], before["cluster_id"])
        self.assertNotEqual(after["deployment_id"], before["deployment_id"])

    def test_web_stop_after_runtime_files_are_removed(self):
        addr = self.start_console()
        pid = self.call("web", "status")["pid"]
        # A failing regression must not leave the detached test server running.
        fd = os.pidfd_open(pid)
        self.addCleanup(os.close, fd)

        def cleanup():
            try:
                signal.pidfd_send_signal(fd, signal.SIGTERM)
            except ProcessLookupError:
                pass

        self.addCleanup(cleanup)
        web = self.root / "web"
        (web / "pid.json").unlink()
        self.assertEqual(self.call("web", "status")["pid"], pid)
        self.assertEqual(self.call("web", "start", "--listen", addr)["pid"], pid)
        shutil.rmtree(web)
        self.assertFalse(self.call("--home", self.root / "other", "web", "stop")["running"])
        # A different installation with the same home must not take over.
        alternate = self.root / "other-pctl"
        shutil.copy2(self.bin / "pctl", alternate)
        rejected = subprocess.run([alternate, "--json", "web", "stop"], env=self.env,
                                  capture_output=True, text=True, timeout=30)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertEqual(json.loads(rejected.stdout)["error"]["code"], "conflict")
        status = self.call("web", "status")
        self.assertTrue(status["running"])
        self.assertEqual(status["pid"], pid)
        self.assertIn("settings.json", status["warning"])
        self.call("web", "start", error="conflict")
        self.assertFalse(self.call("web", "stop")["running"])
        self.assertFalse(self.call("web", "status")["running"])
        self.assertFalse(self.call("web", "stop")["running"])
        # Confirm that the listener was released, independently of web status.
        self.assertNotEqual(self.call("web", "start", "--listen", addr)["pid"], pid)

    def test_prepare_validates_the_entire_list_before_starting_anything(self):
        self.ssh_home(console=False)
        for args in [
            ("127.0.0.2:8080", "127.0.0.1:80"),
            ("localhost:8080", "127.0.0.1:8081"),
            ("127.0.0.2:8080", "192.0.2.1"),
        ]:
            self.call("machine", "prepare", "--machine", args[0], "--machine", args[1],
                      error="invalid_argument")
        self.assertFalse((self.root / "calls").exists())
        self.assertFalse(self.call("daemon", "status")["running"])
        self.assertFalse((self.root / "catalog-id.json").exists())

    def test_prepare_limits_machine_count_before_resolving_hosts(self):
        self.start_console()
        # Large enough to exercise the request limit. Reject the count first.
        too_many = [{"host": ".".join(["x" * 50] * 4)}] * 97
        error = self.post("/machines/prepare", {"machines": too_many}, 400)
        self.assertIn("96", error["message"])
        self.assertFalse(self.call("daemon", "status")["running"])
        self.post("/machines/prepare", {"machines": [{"host":"127.0.0.1"}, {"host":"127.0.0.2"}]}, 400)
        # Simulate a fleet without starting 96 daemons or relaxing the host lock.
        manager = self.call("daemon", "start")["manager_id"]
        build = hashlib.sha256((self.bin / "pctl-daemon").read_bytes()).hexdigest()

        class Agent(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("X-Pctl-Service", "daemon")
                self.send_header("X-Pctl-Manager-Id", manager)
                self.send_header("X-Pctl-Machine-Id", self.server.machine_id)
                self.send_header("X-Pctl-Build", build)
                self.send_header("X-Pctl-Version", "test")
                self.end_headers()
                self.wfile.write(b"OK")

            def log_message(self, *args):
                pass

        agents = []
        for i in range(96, 0, -1):
            agent = http.server.HTTPServer((f"127.0.0.{i}", 0), Agent)
            self.addCleanup(agent.server_close)
            agent.machine_id = str(uuid.uuid4())
            agents.append(agent)
        done = threading.Event()

        def serve():
            while not done.is_set():
                for agent in select.select(agents, [], [], 0.1)[0]:
                    agent.handle_request()

        worker = threading.Thread(target=serve)
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(done.set)
        machines = [{"host":a.server_address[0], "pctl_port":a.server_port} for a in agents]
        # One machine with two addresses cannot be registered twice.
        machine_id = agents[-1].machine_id
        agents[-1].machine_id = agents[0].machine_id
        error = self.post("/machines/prepare", {"machines": machines}, 409)
        self.assertIn(machines[0]["host"], error["machines"][-1]["error"])
        agents[-1].machine_id = machine_id
        rows = self.post("/machines/prepare", {"machines": machines})["machines"]
        self.assertEqual([r["machine_id"] for r in rows if r["ready"]], [a.machine_id for a in agents])

    def test_preview_and_cli_share_expansion_without_contacting_hosts(self):
        self.ssh_home(console=False)
        self.start_console()
        items = ["127.0.0.1", "127.0.0.2-3:8080", "127.0.0.2:8080", "node[01-02]:8181"]
        preview = self.post("/machines/preview", items)
        self.assertEqual(preview["duplicates"], 1)
        self.assertEqual([r["host"] for r in preview["machines"]],
                         ["127.0.0.1", "127.0.0.2", "127.0.0.3", "node01", "node02"])
        self.assertEqual(self.post("/machines/preview", ["node[01-97]:8080"]),
                         {"index": 0, "issue": "limit"})
        # DNS aliases are checked together after expansion and before preparation.
        error = self.call("machine", "prepare", "--machine", "localhost",
                          "--machine", "127.0.0.1-3:8080", error="invalid_argument")
        self.assertEqual(error["issue"], "alias")
        self.assertEqual(error["hosts"], ["localhost", "127.0.0.1"])
        self.assertFalse(self.call("daemon", "status")["running"])
        self.assertFalse((self.root / "calls").exists())

    def test_cli_prepares_an_overlapping_range_once_in_placement_order(self):
        self.ssh_home(console=False)
        with socket.socket() as sock:
            sock.bind(("", 0))
            port = sock.getsockname()[1]
        hosts = ["127.0.0.3", "127.0.0.2"]
        for host in hosts:
            root = self.agent_root(host)
            self.addCleanup(lambda r=root: self.agent_daemon(r, "stop") if (r / "pctl-daemon").exists() else None)
        args = ["--machine", f"{hosts[0]}:{port}", "--machine", f"127.0.0.2-3:{port}"]
        rows = self.call("machine", "prepare", *args)["machines"]
        ids = [self.agent_daemon(self.agent_root(host), "status")["machine_id"] for host in hosts]
        self.assertEqual(len(set(ids)), 2)
        self.assertEqual(rows, [{"host": host, "pctl_port": port, "ready": True, "machine_id": mid}
                                for host, mid in zip(hosts, ids)])
        draft = self.call("cluster", "create", "dev", *args, "--place", "asura-1=127.0.0.2")
        self.assertEqual([m["host"] for m in draft["config"]["machines"]], hosts)
        self.assertEqual([m["machine_id"] for m in draft["config"]["machines"]], ids)
        self.assertEqual(next(i for i in draft["config"]["instances"] if i["id"] == "asura-1")["machine"], 1)
        self.assertEqual((self.root / "calls").read_text().splitlines().count("install"), 2)
        self.assertFalse(self.call("daemon", "status")["running"])

    def test_prepare_distinguishes_invalid_identity_from_a_protected_directory(self):
        self.ssh_home()

        class Unidentified(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("x-pctl-version", "0.2.0")
                self.send_header("x-pctl-service", "daemon")
                self.send_header("x-pctl-manager-id", "invalid")
                self.end_headers()
                self.wfile.write(b"OK")

        with http.server.HTTPServer(("127.0.0.2", 0), Unidentified) as server:
            host, port = server.server_address
            body = {"machines": [{"host":host, "pctl_port":port}]}
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                result = self.post("/machines/prepare", body, 409)
                self.assertEqual(result["machines"][0]["issue"], "identity")
                self.assertFalse((self.root / "calls").exists())
            finally:
                server.shutdown()
                thread.join()
        root = self.agent_root(host)
        (root / "web").mkdir(parents=True)
        (root / "web/settings.json").write_text("{}")
        (root / "nodes").mkdir()
        deployment = root / "nodes/deployment"
        deployment.write_text("preserve")
        result = self.post("/machines/prepare", body, 409)
        self.assertEqual(result["machines"][0]["issue"], "directory")
        self.assertEqual((self.root / "calls").read_text().splitlines(), ["inspect"])
        self.assertEqual(deployment.read_text(), "preserve")
        self.assertFalse((root / "pctl-daemon").exists())

    def test_prepare_keeps_successes_and_retries_without_a_cluster(self):
        self.ssh_home(console=False)
        self.start_console()
        machines = [{"host":"127.0.0.3"}, {"host":"127.0.0.1"}, {"host":"127.0.0.2"}]
        roots = []
        for row in (machines[0], machines[2]):
            with socket.socket() as sock:
                sock.bind((row["host"], 0))
                row["pctl_port"] = sock.getsockname()[1]
            root = self.agent_root(row["host"])
            roots.append((root, f'{row["host"]}:{row["pctl_port"]}'))
            self.addCleanup(lambda r=root: self.agent_daemon(r, "stop") if (r / "pctl-daemon").exists() else None)
        (_, failed_addr), (ready, ready_addr) = roots
        # A standalone console occupies one endpoint. Other machines may still succeed.
        other = ("--home", self.root / "occupied", "web")
        self.call(*other, "start", "--listen", failed_addr)
        self.addCleanup(self.call, *other, "stop")
        error = self.post("/machines/prepare", {"machines": machines}, 409)
        self.assertEqual([r["host"] for r in error["machines"]], [m["host"] for m in machines])
        self.assertEqual([r["ready"] for r in error["machines"]], [False, True, True])
        self.assertIn(failed_addr, error["machines"][0]["error"])
        self.assertEqual(error["machines"][0]["issue"], "occupied")
        self.assertEqual(self.sql("SELECT host FROM machines ORDER BY host"), [("127.0.0.1",), ("127.0.0.2",)])
        pid = self.agent_daemon(ready, "status")["pid"]
        report = subprocess.run([self.bin / "pctl", "machine", "prepare", "--machine", failed_addr,
                                 "--machine", ready_addr], capture_output=True, text=True, env=self.env, timeout=30)
        self.assertNotEqual(report.returncode, 0)
        self.assertIn(failed_addr, report.stderr)
        self.assertIn(ready_addr, report.stderr)
        self.assertIn("ready", report.stderr)
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1",
                  "--machine", failed_addr, error="conflict")
        self.call(*other, "stop")
        # Concurrent retries in opposite orders must share the same installation.
        with ThreadPoolExecutor(max_workers=2) as pool:
            retries = [pool.submit(self.call, "machine", "prepare", "--machine", a,
                                   "--machine", "127.0.0.1", "--machine", b)
                       for a, b in [(failed_addr, ready_addr), (ready_addr, failed_addr)]]
            for retry in retries:
                self.assertTrue(all(m["ready"] for m in retry.result()["machines"]))
        self.assertEqual(self.agent_daemon(ready, "status")["pid"], pid)
        self.assertEqual((self.root / "calls").read_text().splitlines(),
                         ["inspect", "install", "inspect", "install"])
        self.assertEqual(self.sql("SELECT last_cluster_id FROM catalog"), [(0,)])
        self.assertEqual(self.get("/clusters")["clusters"], [])
        for root, _ in roots:
            self.assertFalse((root / "nodes").exists())
        self.call("machine", "prepare", "--machine", "127.0.0.2", error="conflict")
        # The unassigned agent is still required. Creation, edit and copy all recheck it.
        for command in [("create", "dev", "--machine", "127.0.0.1", "--machine", ready_addr),
                        ("edit", "dev"), ("copy", "dev", "test")]:
            self.agent_daemon(ready, "stop")
            draft = self.call("cluster", *command)
            self.assertEqual(draft["state"], "draft")
            self.assertTrue(self.agent_daemon(ready, "status")["healthy"])
            self.assertFalse((ready / "nodes").exists())

    def test_prepared_machines_require_the_original_manager_even_without_a_cluster(self):
        self.call("machine", "prepare", "--machine", "127.0.0.1")
        self.call("daemon", "stop")
        (self.root / "daemon/settings.json").unlink()
        (self.root / "catalog-id.json").unlink()
        self.call("daemon", "start", error="conflict")
        self.call("daemon", "start", "--manager-id", str(uuid.uuid4()), error="conflict")
        self.assertFalse((self.root / "catalog-id.json").exists())

    def test_replacing_only_the_cli_preserves_the_agent(self):
        local = self.root / "manager"
        local.mkdir()
        cli = local / "pctl"
        shutil.copy2(self.bin / "pctl", cli)
        # An unrelated core path must never supply the management executable.
        error = self.call("daemon", "start", program=cli, error="not_found")
        self.assertIn(str(local / "pctl-daemon"), error["message"])
        error = self.call("web", "start", program=cli, error="not_found")
        self.assertIn(str(local / "rinne"), error["message"])
        self.assertFalse((self.root / "catalog-id.json").exists())
        self.assertFalse((self.root / "deployment/pain/machine/owner.json").exists())
        shutil.copy2(self.bin / "pctl-daemon", local)
        shutil.copy2(self.bin / "rinne", local)
        self.bin = local
        manager = self.ssh_home()
        root, daemon, addr = self.start_agent("127.0.0.2", manager)
        before = daemon("status")
        args = ("machine", "prepare", "--machine", addr)
        self.call(*args)
        web = self.call("web", "status")
        with cli.open("ab") as binary:
            binary.write(b"another CLI build")
        self.assertEqual(self.call("web", "status")["pid"], web["pid"])
        self.assertEqual(self.call(*args)["machines"][0]["machine_id"], before["machine_id"])
        host, port = addr.split(":")
        self.post("/machines/prepare", {"machines": [{"host": host, "pctl_port": int(port)}]})
        self.assertEqual(daemon("status")["pid"], before["pid"])
        self.assertFalse((root / "backups").exists())
        self.assertFalse((self.root / "calls").exists())

    def test_create_prepares_over_ssh_before_deployment_and_reuses_running_agent(self):
        self.ssh_home(console=False)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        machine = f"127.0.0.1:{port}"
        agent = self.agent_root("127.0.0.1")
        calls = self.root / "calls"

        def daemon(action):
            return self.agent_daemon(agent, action)

        self.addCleanup(lambda: daemon("stop") if (agent / "pctl-daemon").is_file() else None)
        draft = self.call("cluster", "create", "dev", "--machine", f"localhost:{port}",
                          "--place", "asura-1=localhost")
        self.assertEqual(draft["config"]["machines"][0]["host"], "127.0.0.1")
        self.assertTrue(daemon("status")["healthy"])
        self.assertFalse((agent / "nodes").exists())
        self.assertFalse((self.root / "clusters/dev/bin").exists())
        self.call("cluster", "show", "dev")
        self.assertEqual(calls.read_text().splitlines(), ["inspect", "install"])
        self.assertFalse(self.call("daemon", "status")["running"])
        for _ in range(2):
            # The preflight succeeds, installation then fails at the absent core.
            error = self.call("cluster", "deploy", "dev", error="operation_failed")
            self.assertIn("pain-core.json", error["message"])
            self.assertTrue(daemon("status")["healthy"])
            self.assertEqual(calls.read_text().splitlines(), ["inspect", "install"])
        self.assertFalse(self.call("web", "status")["running"])
        self.assertEqual((agent / "pctl-daemon").read_bytes(), (self.bin / "pctl-daemon").read_bytes())
        self.assertFalse((agent / "pctl").exists())
        self.assertFalse((agent / "rinne").exists())
        self.assertFalse(self.call("daemon", "status")["running"])
        manager = json.loads((self.root / "catalog-id.json").read_text())
        self.assertEqual(daemon("status")["manager_id"], manager)
        self.assertEqual(json.loads((agent / "daemon/settings.json").read_text())["manager_id"], manager)
        daemon("stop")
        self.agent_daemon(agent, "start", "--manager-id", str(uuid.uuid4()), error="conflict")
        self.call("--home", agent, "web", "start", error="conflict")
        self.call("cluster", "deploy", "dev", error="operation_failed")
        self.assertEqual(daemon("status")["manager_id"], manager)
        with closing(http.client.HTTPConnection(machine, timeout=5)) as conn:
            for path in ["/", "/app.js", "/api/v1/clusters", "/api/v1/version", "/api/v1/packages"]:
                conn.request("GET", path)
                response = conn.getresponse()
                self.assertEqual(response.status, 404)
                self.assertIsNone(response.getheader("Location"))
                response.read()
        owner = {"X-Pctl-Manager-Id": manager, "X-Pctl-Machine-Id": daemon("status")["machine_id"]}
        # Even correctly addressed requests cannot assign someone else's node.
        config = draft["config"]
        config["machines"][0]["machine_id"] = str(uuid.uuid4())
        with closing(http.client.HTTPConnection(machine, timeout=5)) as conn:
            conn.request("POST", f"/api/v1/nodes/{config['deployment_id']}/action",
                         json.dumps({"action": "check", "config": config, "save": True}),
                         {"Content-Type": "application/json", "X-Pctl": "1", **owner})
            self.assertEqual(conn.getresponse().status, 409)
        self.assertFalse((agent / "nodes" / config["deployment_id"]).exists())
        # A rejected request can close before the HTTP server reads its body.
        for extra, status in [(owner, 200), ({}, 403), ({"X-Pctl-Manager-Id": manager}, 403),
                              ({**owner, "X-Pctl-Manager-Id": str(uuid.uuid4())}, 403),
                              ({**owner, "X-Pctl-Machine-Id": str(uuid.uuid4())}, 403),
                              ({**owner, "Origin": "http://" + machine}, 403)]:
            with closing(http.client.HTTPConnection(machine, timeout=5)) as conn:
                conn.request("POST", "/api/v1/nodes/test/action", b'{"action":"status"}',
                             {"Content-Type": "application/json", "X-Pctl": "1", **extra})
                response = conn.getresponse()
                self.assertEqual(response.status, status)
                response.read()
        with closing(http.client.HTTPConnection(machine, timeout=5)) as conn:
            # The file descriptor must come from the bounded upload route.
            conn.request("POST", "/api/v1/nodes/test/action", b'{"action":"install"}',
                         {"Content-Type": "application/json", "X-Pctl": "1", **owner})
            self.assertEqual(conn.getresponse().status, 400)
        with closing(http.client.HTTPConnection(machine, timeout=5)) as conn:
            conn.request("POST", "/api/v1/nodes/test/core", b"",
                         {"Content-Length": str(1024**3 + 1), "X-Pctl": "1", **owner})
            self.assertEqual(conn.getresponse().status, 413)

    def test_manager_and_remote_aliases_cannot_add_a_second_daemon(self):
        manager = self.ssh_home()
        prepare = ("machine", "prepare", "--machine")
        local = self.call("daemon", "status")
        error = self.call(*prepare, local["url"].removeprefix("http://"), error="conflict")
        self.assertIn("local machine", error["message"])
        self.call(*prepare, "127.0.0.1")
        error = self.call(*prepare, "127.0.0.2", error="conflict")
        self.assertIn("127.0.0.1", error["message"])
        self.assertEqual(self.call("daemon", "status")["pid"], local["pid"])

        root, daemon, addr = self.start_agent("127.0.0.2", manager)
        registered = (root.parent / "owner.json").read_bytes()
        with socket.socket() as sock:
            sock.bind(("127.0.0.2", 0))
            other = f"127.0.0.2:{sock.getsockname()[1]}"
        daemon("stop")
        # The SSH target already belongs to this manager at another port.
        error = self.call(*prepare, other, error="conflict")
        self.assertIn(addr, error["message"])
        self.assertEqual((root.parent / "owner.json").read_bytes(), registered)
        self.assertFalse(daemon("status")["running"])
        self.assertEqual((self.root / "calls").read_text().splitlines(), ["inspect"])

    def test_an_address_cannot_silently_move_to_another_machine(self):
        manager = self.ssh_home()
        host = "127.0.0.2"
        root, daemon, addr = self.start_agent(host, manager)
        machine_id = daemon("status")["machine_id"]
        args = ("machine", "prepare", "--machine", addr)
        self.assertEqual(self.call(*args)["machines"][0]["machine_id"], machine_id)
        self.call("cluster", "create", "dev", "--machine", addr)
        daemon("stop")
        # A machine used by a cluster cannot lose its registration.
        with self.assertRaises(sqlite3.IntegrityError):
            self.sql("DELETE FROM machines WHERE host=?", host)
        self.assertEqual(self.sql("SELECT machine_id FROM machines WHERE host=?", host), [(machine_id,)])
        self.assertFalse((self.root / "calls").exists())
        # An empty target at a known address must not trigger a fresh install.
        root.parent.rename(self.root / "old-machine")
        self.call(*args, error="conflict")
        self.assertEqual((self.root / "calls").read_text().splitlines(), ["inspect"])
        self.assertFalse(root.exists())
        # Even with the same manager and build, a new machine has a different ID.
        root.parent.mkdir(mode=0o700)
        root.mkdir()
        shutil.copy2(self.bin / "pctl-daemon", root / "pctl-daemon")
        replacement = daemon("start", "--listen", addr, "--manager-id", manager)
        self.assertNotEqual(replacement["machine_id"], machine_id)
        self.call(*args, error="conflict")
        self.assertEqual(self.sql("SELECT machine_id FROM machines WHERE host=?", host), [(machine_id,)])
        for action in ("action", "core"):
            with closing(http.client.HTTPConnection(addr, timeout=5)) as conn:
                conn.request("POST", f"/api/v1/nodes/test/{action}", b"",
                             {"X-Pctl": "1", "X-Pctl-Manager-Id": manager, "X-Pctl-Machine-Id": machine_id})
                self.assertEqual(conn.getresponse().status, 403)
        self.assertFalse((root / "nodes").exists())
        self.assertEqual(daemon("status")["pid"], replacement["pid"])

    def test_prepare_and_save_require_their_own_upgrade_confirmation(self):
        manager = self.ssh_home()
        root, daemon, addr = self.start_agent("127.0.0.2", manager)
        self.change_agent_build(root)
        pid = daemon("status")["pid"]
        host, port = addr.split(":")
        body = {"machines": [{"host":host, "pctl_port":int(port)}]}
        plan = self.post("/machines/prepare", body, 409)
        self.assertEqual(plan["impact"]["manager_id"], manager)
        self.assertEqual(daemon("status")["pid"], pid)
        self.assertFalse((root / "backups").exists())
        draft = self.post("/clusters", dict(body, name="dev", confirm=plan["confirm"]), 409)
        self.assertNotEqual(draft["confirm"], plan["confirm"])
        self.assertEqual(self.sql("SELECT last_cluster_id FROM catalog"), [(0,)])
        prepared = self.post("/machines/prepare", dict(body, confirm=plan["confirm"]))
        self.assertTrue(Path(prepared["machines"][0]["backup"]).is_dir())
        self.assertFalse((root / "nodes").exists())
        self.assertEqual(self.get("/clusters")["clusters"], [])
        self.change_agent_build(root)
        approval = self.call("cluster", "create", "dev", "--machine", addr,
                             error="confirmation_required")
        saved = self.post("/clusters", dict(body, name="dev", confirm=approval["confirm"]))
        self.assertEqual(saved["config"]["cluster_id"], 1)
        self.assertEqual(saved["active"], 0)
        self.assertFalse((root / "nodes").exists())

    def test_upgrade_requires_exact_approval_and_keeps_other_deployments(self):
        manager = self.ssh_home()
        first, first_daemon, first_addr = self.start_agent("127.0.0.2", manager)
        second, daemon, second_addr = self.start_agent("127.0.0.3", manager)
        draft = self.call("cluster", "create", "dev", "--machine", first_addr, "--machine", second_addr,
                          "--place", "asura-2=127.0.0.3")
        self.change_agent_build(first)
        self.change_agent_build(second)
        pid = daemon("status")["pid"]
        original = json.dumps(draft["config"])
        key = draft["config"]["deployment_id"]
        old = first / "nodes/previous"
        old.mkdir(parents=True)
        (old / "cluster.json").write_text(original.replace(key, "previous"))
        (old / "stdout.log").write_text("preserve me")
        other = second / "nodes/other"
        other.mkdir(parents=True)
        (other / "data").write_text("unrelated")
        before = (first / "pctl-daemon").read_bytes()
        preview = self.post("/clusters/dev/deploy", {}, 409)
        self.assertEqual(preview["code"], "confirmation_required")
        self.assertEqual(preview["impact"]["kind"], "upgrade_agents")
        self.assertEqual(self.get("/clusters/dev/operations")["operations"], [])
        agents = preview["impact"]["agents"]
        self.assertEqual([a["addr"] for a in agents], [first_addr, second_addr])
        machine_ids = [first_daemon("status")["machine_id"], daemon("status")["machine_id"]]
        self.assertEqual([a["machine_id"] for a in agents], machine_ids)
        self.assertEqual(preview["impact"]["manager_id"], manager)
        self.assertEqual(agents[1]["version"], preview["impact"]["version"])
        self.assertNotEqual(agents[1]["build"], preview["impact"]["build"])
        self.assertEqual(self.get("/clusters/dev")["state"], "draft")
        self.assertEqual([e["kind"] for e in self.get("/clusters/dev/events")["events"]], ["create"])
        self.assertEqual(daemon("status")["pid"], pid)
        self.assertEqual((first / "pctl-daemon").read_bytes(), before)
        self.assertNotIn("install", (self.root / "calls").read_text())
        self.assertFalse((first / "backups").exists())
        # A changed configuration invalidates the approval. No process has moved.
        with (first / "daemon/settings.json").open("a") as f:
            f.write("\n")
        retry = self.call("cluster", "deploy", "dev", "--confirm", preview["confirm"],
                          error="confirmation_required")
        self.assertNotEqual(preview["confirm"], retry["confirm"])
        approval = {"confirm": retry["confirm"]}
        # Upgrades never move another deployment, even if it holds a requested port.
        self.assertIn("occupied", self.post("/clusters/dev/deploy", approval, 409)["message"])
        self.assertEqual(first_daemon("status")["manager_id"], manager)
        self.assertEqual([first_daemon("status")["machine_id"], daemon("status")["machine_id"]], machine_ids)
        self.assertNotEqual(daemon("status")["pid"], pid)
        self.assertEqual((other / "data").read_text(), "unrelated")
        self.assertEqual((old / "cluster.json").read_text(), original.replace(key, "previous"))
        backup, = (first / "backups").iterdir()
        self.assertEqual((backup / "pctl-daemon").read_bytes(), before)
        self.assertEqual((old / "stdout.log").read_text(), "preserve me")
        for root in [first, second]:
            self.assertEqual((root / "pctl-daemon").read_bytes(), (self.bin / "pctl-daemon").read_bytes())
            self.assertFalse(list(root.glob(".pctl-daemon.*")))
        upgrades = [e for e in self.get("/clusters/dev/events")["events"] if e["kind"] == "agent_upgrade"]
        self.assertEqual([e["level"] for e in upgrades], ["success", "success"])
        self.assertEqual({e["object"]: e["attributes"]["backup"] for e in upgrades}[first_addr], str(backup))

    def test_upgrade_rolls_back_program_and_settings_on_start_failure(self):
        manager = self.ssh_home()
        root, daemon, addr = self.start_agent("127.0.0.2", manager)
        draft = self.call("cluster", "create", "dev", "--machine", addr)
        self.change_agent_build(root, running=False)
        config = json.dumps(draft["config"])
        old = root / "nodes/previous"
        old.mkdir(parents=True)
        previous = config.replace(draft["config"]["deployment_id"], "previous")
        (old / "cluster.json").write_text(previous)
        program = (root / "pctl-daemon").read_bytes()
        settings = (root / "daemon/settings.json").read_bytes()
        # The protected log must make process::spawn fail after the switch.
        log = root / "daemon/stdout.log"
        log.unlink(missing_ok=True)
        target = self.root / "untouched"
        target.write_text("original")
        log.symlink_to(target)
        preview = self.post("/clusters/dev/deploy", {}, 409)
        self.assertEqual(preview["impact"]["agents"][0]["addr"], addr)
        result = self.post("/clusters/dev/deploy", {"confirm": preview["confirm"]}, 500)
        self.assertIn("Cannot prepare pctl-daemon", result["message"])
        self.assertNotIn("Rollback failed", result["message"])
        self.assertEqual(target.read_text(), "original")
        self.assertEqual((old / "cluster.json").read_text(), previous)
        self.assertEqual((root / "pctl-daemon").read_bytes(), program)
        self.assertEqual((root / "daemon/settings.json").read_bytes(), settings)
        self.assertFalse(daemon("status")["running"])
        self.assertFalse(list(root.glob(".pctl-daemon.*")))

    def test_upgrade_does_not_take_over_other_managers_or_standalone_servers(self):
        self.ssh_home()
        owner = str(uuid.uuid4())
        root, daemon, addr = self.start_agent("127.0.0.2", owner)
        pid = daemon("status")["pid"]
        error = self.call("cluster", "create", "dev", "--machine", addr, error="conflict")
        self.assertIn(owner, error["message"])
        self.assertEqual(error["machines"][0]["issue"], "owner")
        self.assertEqual(daemon("status")["pid"], pid)
        self.call("cluster", "create", "test", "--machine", self.url.removeprefix("http://"),
                  error="conflict")
        self.assertEqual(self.get("/clusters")["clusters"], [])
        self.assertEqual(self.sql("SELECT last_cluster_id FROM catalog"), [(0,)])
        self.assertTrue(self.call("web", "status")["healthy"])
        self.assertFalse((self.root / "calls").exists())

    def test_uploaded_packages_and_role_templates(self):
        tools = self.root / "tools"
        tools.mkdir()
        ssh = tools / "ssh"
        ssh.write_text("""#!/usr/bin/python3
import os, sys
assert sys.argv[-3] == '--' and sys.argv[-2] in ['build-host', 'failed-transfer']
assert '-oBatchMode=yes' in sys.argv
if sys.argv[-2] == 'failed-transfer':
    os.execl('/bin/sh', 'sh', '-c', sys.argv[-1] + '; exit 1')
os.execl('/bin/sh', 'sh', '-c', sys.argv[-1])
""")
        ssh.chmod(0o700)
        self.env["PATH"] = f"{tools}:{self.env['PATH']}"
        self.start_console()
        upload = "/packages?name=pain-test.tar.gz"

        def archive(*, api=9, extra=None, skip=None):
            data = io.BytesIO()
            with tarfile.open(mode="w:gz", fileobj=data) as tar:
                for name in ["yama", "asura", "oni", "sad", "pain-core.json"]:
                    if name == skip:
                        continue
                    contents = (json.dumps({"version": "test", "management_api": api}).encode()
                                if name.endswith("json") else b"test binary")
                    info = tarfile.TarInfo("pain/bin/" + name)
                    info.mode = 0o755
                    info.size = len(contents)
                    tar.addfile(info, io.BytesIO(contents))
                if extra:
                    info = tarfile.TarInfo(extra)
                    if extra == "link":
                        info.type = tarfile.SYMTYPE
                        info.linkname = "yama"
                    else:
                        info.mode = 0o755
                        info.size = 1
                    tar.addfile(info, io.BytesIO(b"x"))
            return data.getvalue()

        valid = archive()
        for bad in [b"garbage", valid[:-8], valid + b"more", archive(skip="oni"), archive(extra="../yama"),
                    archive(extra="/tmp/asura"), archive(extra="link"), archive(extra="pain/bin/yama")]:
            self.post(upload, bad, 400)
        self.post(upload, archive(api=8), 409)
        self.assertEqual(self.get("/packages")["packages"], [])
        self.assertEqual(list((self.root / "packages").iterdir()), [])
        remote = self.root / "a 'quoted' $file.tgz"
        remote.write_bytes(valid)
        fetch = "/packages/import"
        self.post(fetch, {"host": "failed-transfer", "path": str(remote)}, 500)
        self.assertEqual(self.get("/packages")["packages"], [])
        package = self.post(upload, valid)
        self.assertEqual(package["version"], "test")
        self.assertEqual(self.post(upload, valid), package)
        self.assertEqual(self.post(fetch, {"host": "build-host", "path": str(remote)}), package)
        self.post(fetch, {"host": "-oInvalid", "path": str(remote)}, 400)
        self.post(fetch, {"host": "build-host", "path": "relative.tgz"}, 400)
        self.post(fetch, {"host": "build-host", "path": "/first\nsecond.tgz"}, 400)
        self.post(fetch, {"host": "build-host", "path": str(self.root / "absent.tgz")}, 500)
        self.post(fetch, {"url": remote.as_uri()}, 400)
        self.post(fetch, {"url": "https://user:pass@example.org/archive.tgz"}, 400)

        class Packages(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/release":
                    self.send_response(302)
                    self.send_header("Location", "/pain.tar.gz?temporary=yes")
                    self.end_headers()
                    return
                self.send_response(200)
                self.end_headers()
                self.wfile.write(valid if self.path == "/pain.tar.gz?temporary=yes" else b"invalid")

        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Packages) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                url = f"http://127.0.0.1:{server.server_port}"
                self.assertEqual(self.post(fetch, {"url": url + "/release"}), package)
                self.post(fetch, {"url": url + "/corrupt.tgz"}, 400)
            finally:
                server.shutdown()
        self.assertEqual(self.get("/packages")["packages"], [package])
        self.post("/clusters", {"name": "dev", "package": "../bad"}, 400)
        draft = self.post("/clusters", {"name": "dev", "package": package["id"],
                                         "machines": [{"host": "127.0.0.1"}]})
        self.assertEqual(draft["config"]["package"], package)
        self.assertIsNone(draft["core"])
        self.assertEqual(draft["active"], 0)
        copy = self.post("/clusters/dev/copy", {"name": "test"})
        self.assertEqual(copy["config"]["package"], package)
        self.assertNotEqual(copy["config"]["deployment_id"], draft["config"]["deployment_id"])
        edited = self.post("/clusters/dev/edit", {"package": "default"})
        self.assertNotIn("package", edited["config"])
        self.post("/clusters/dev/scale", {"asuras": 4}, 409)
        self.post("/templates/create", {"name": "bad", "roles": [{"yama": 2}]}, 400)
        template = {"name": "冷热分离", "roles": [{"yama": 1, "asura": 3, "oni": 0},
                                                  {"yama": 0, "asura": 0, "oni": 1}]}
        self.post("/templates/create", template)
        self.post("/templates/create", template, 409)
        self.assertEqual(self.get("/templates")["templates"], [template])
        self.post("/templates/delete", {"name": template["name"]})
        self.assertEqual(self.get("/templates")["templates"], [])

    def test_management_package_can_run_and_be_replaced_without_a_core(self):
        local = self.root / "tools"
        local.mkdir()
        installed = local / "pctl"
        shutil.copy2(self.bin / "pctl", installed)
        shutil.copy2(self.bin / "pctl-daemon", local)
        shutil.copy2(self.bin / "rinne", local)
        self.bin = local
        self.env["PCTL_CORE_DIR"] = str(local)
        # Capture --open without launching a real browser on the test host.
        opener = local / "xdg-open"
        opener.write_text('#!/bin/sh\necho "$1" > "$PCTL_HOME/opened"\n')
        opener.chmod(0o755)
        self.env["PATH"] = f"{local}:{self.env['PATH']}"
        self.start_console("--open")
        self.assertIsNone(self.get("/version")["core"])
        types = {
            ".html": "text/html", ".js": "text/javascript", ".svg": "image/svg+xml",
            ".css": "text/css", ".woff2": "font/woff2", ".txt": "text/plain",
        }
        for asset in Path("pctl/web/assets").iterdir():
            route = "/" if asset.name == "index.html" else "/" + asset.name
            with urllib.request.urlopen(self.url + route, timeout=10) as response:
                self.assertEqual(response.headers.get_content_type(), types[asset.suffix], route)
                self.assertEqual(response.read(), asset.read_bytes(), route)
        for suffix, marker in [(".js", b"snowui-button"), (".css", b"snowui-card"), (".txt", b"SnowUI")]:
            with urllib.request.urlopen(self.url + "/snow" + suffix, timeout=10) as response:
                self.assertEqual(response.headers.get_content_type(), types[suffix])
                self.assertIn(marker, response.read())
                self.assertNotIn("unsafe-inline", response.headers["Content-Security-Policy"])
        for _ in range(50):
            if (self.root / "opened").is_file():
                break
            time.sleep(.05)
        self.assertEqual((self.root / "opened").read_text().strip(), self.url)
        pid = self.call("web", "status")["pid"]
        web = local / "rinne"
        self.assertEqual(Path(f"/proc/{pid}/exe").resolve(), web)
        version = self.get("/version")
        self.assertNotIn("pctl", version)
        self.assertEqual(version["build"], hashlib.sha256(web.read_bytes()).hexdigest())
        self.assertEqual(self.call("version", program=web)["web"], version["web"])
        # Remove the CLI entirely. Rinne must prepare and change a real catalog itself.
        hidden = installed.with_suffix(".offline")
        installed.rename(hidden)
        try:
            machines = [{"host": "127.0.0.1"}]
            prepared = self.post("/machines/prepare", {"machines": machines})["machines"][0]
            draft = self.post("/clusters", {"name": "dev", "machines": machines})
            self.assertEqual(draft["config"]["machines"][0]["machine_id"], prepared["machine_id"])
            edited = self.post("/clusters/dev/edit", {"tracing": False})
        finally:
            hidden.rename(installed)
        self.assertEqual(self.call("cluster", "show", "dev")["config"], edited["config"])
        # Atomically replacing rinne leaves the running Web build and daemon intact.
        daemon = self.call("daemon", "status")
        replacement = local / ".next"
        shutil.copy2(web, replacement)
        with replacement.open("ab") as binary:
            binary.write(b"another console build")
        replacement.replace(web)
        self.assertEqual(self.get("/version")["build"], version["build"])
        self.assertEqual(self.get("/clusters/dev")["state"], "draft")
        self.assertEqual(self.call("web", "status")["pid"], pid)
        self.call("web", "stop")
        self.assertFalse(self.call("web", "status")["running"])
        self.start_console()
        self.assertEqual(self.get("/version")["build"], hashlib.sha256(web.read_bytes()).hexdigest())
        self.assertEqual(self.call("daemon", "status")["pid"], daemon["pid"])


class LocalClusters(InstalledManager):
    def check_registration_log(self, cluster, expected=None):
        # Yama may finish registration before the async logger's next flush.
        if expected is None:
            expected = sum(i["role"] != "yama" for i in cluster["instances"])
        deadline = time.monotonic() + 5
        while True:
            log = self.call("instance", "logs", "yama-1", "--cluster", cluster["name"])["text"]
            count = log.count("registered node")
            if count >= expected or time.monotonic() >= deadline:
                break
            time.sleep(.1)
        self.assertEqual(count, expected, log)
        self.assertNotIn("hget failed", log)

    def test_local_daemon_owns_processes_even_when_the_cli_and_web_share_its_host(self):
        self.start_console()
        draft = self.post("/clusters", {"name": "dev", "machines": [{"host": "127.0.0.1"}], "asuras": 1})
        daemon = self.call("daemon", "status")
        self.assertEqual(draft["config"]["machines"][0]["machine_id"], daemon["machine_id"])
        deployed = self.post("/clusters/dev/deploy", {})
        node = self.root / "nodes" / draft["config"]["deployment_id"]
        self.assertTrue((node / "bin/yama").samefile(self.root / "clusters/dev/bin/yama"))
        pids = []
        for row in deployed["instances"]:
            self.assertEqual(Path(row["directory"]), node / row["id"])
            pids.append(row["pid"])
            status = Path(f"/proc/{row['pid']}/status").read_text()
            self.assertIn(f"PPid:\t{daemon['pid']}\n", status)
        self.call("daemon", "stop")
        try:
            for view in (self.get("/clusters/dev"), self.call("cluster", "show", "dev")):
                self.assertTrue(all(i["health"] == "unknown" and i["pid"] is None and not i["args"]
                                    for i in view["instances"]))
            self.call("instance", "logs", "yama-1", "--cluster", "dev", error="operation_failed")
            self.call("instance", "flags", "asura-1", "--cluster", "dev", error="operation_failed")
            self.post("/clusters/dev/stop", {"confirm": "dev"}, 409)
            self.assertFalse(self.call("daemon", "status")["running"])
            self.assertTrue(all(Path(f"/proc/{pid}/exe").exists() for pid in pids))
        finally:
            restarted = self.call("daemon", "start")
        self.assertEqual(restarted["machine_id"], daemon["machine_id"])
        self.assertEqual([i["pid"] for i in self.get("/clusters/dev")["instances"]], pids)
        self.call("cluster", "stop", "dev", "--confirm", "dev")
        self.post("/clusters/dev/delete", {"confirm": "dev"})
        self.assertFalse(node.exists())
        self.assertEqual(self.call("daemon", "status")["pid"], restarted["pid"])

    def test_template_overrides_and_live_flags(self):
        self.start_console()
        template = {"name": "quiet", "roles": [{"yama": 1, "asura": 2, "oni": 1}],
                    "flags": {"yama": {"pain_yama_log_level": "warn"},
                              "oni": {"pain_oni_store": "local://data"},
                              "asura": {"pain_asura_log_level": "warn", "pain_asura_raft_snapshot_interval_s": "60"}}}
        self.post("/templates/create", {**template, "flags": {"oni": {"pain_yama_log_level": "info"}}}, 400)
        self.post("/templates/create", template)
        listing = self.get("/templates")
        self.assertEqual(listing["templates"], [template])
        self.assertTrue(any(s["name"] == "pain_asura_log_level" and s["runtime"] for s in listing["flag_specs"]["asura"]))
        draft = self.post("/clusters", {"name": "dev", "machines": [{"host": "127.0.0.1"}], "asuras": 2,
                                         "template_flags": template["flags"], "flags": {"asura": {"pain_asura_log_level": "info"}}})
        self.post("/templates/delete", {"name": "quiet"})
        path = "/clusters/dev/instances/asura-1/flags"
        self.call("instance", "flags", "asura-1", "--cluster", "dev", error="conflict")
        running = self.post("/clusters/dev/deploy", {})
        self.assertEqual(running["state"], "running")
        self.assertEqual(running["config"], draft["config"])
        self.assertTrue((Path(running["instances"][-1]["directory"]) / "data").is_dir())
        for row in running["instances"][1:3]:
            args = Path(f"/proc/{row['pid']}/cmdline").read_bytes().decode().split("\0")
            self.assertEqual([a for a in args if a.startswith("--pain_asura_log_level=")], ["--pain_asura_log_level=info"])
            self.assertIn("--pain_asura_raft_snapshot_interval_s=60", args)
        first = self.get(path)
        pid = first["pid"]
        self.assertEqual(pid, running["instances"][1]["pid"])

        def flag(data, name="pain_asura_log_level"):
            return next(f for f in data["flags"] if f["name"] == name)

        def check(data, value, startup):
            f = flag(data)
            self.assertTrue(f["reloadable"])
            self.assertEqual((f["value"], f["startup"], f["role_value"]), (value, startup, "info"))

        check(first, "info", "info")
        change = {"name": "pain_asura_log_level", "value": "debug", "pid": pid, "expected": "info", "persist": False}
        for bad in [{"name": "pain_asura_listen_address"}, {"name": "pain_asura_idle_timeout_s", "value": "10"},
                    {"name": "pain_oni_log_level"}, {"value": "warn&setvalue=debug"}]:
            self.post(path, {**change, **bad}, 400)
        self.post(path, {**change, "pid": pid + 1}, 409)
        check(self.post(path, change), "debug", "info")
        self.post(path, change, 409)
        change.update(expected="debug", persist=True)
        check(self.post(path, change), "debug", "debug")
        check(self.post(path, {**change, "value": "error", "persist": False}), "error", "debug")
        for name, persist in [("log_connected", True), ("log_connection_close", False)]:
            update = self.post(path, {"name": name, "value": "true", "expected": "false",
                                      "pid": pid, "persist": persist})
            self.assertEqual(flag(update, name)["value"], "true")
        self.assertEqual(self.get(path)["pid"], pid)
        check(self.get(path.replace("asura-1", "asura-2")), "info", "info")
        copy = self.call("cluster", "copy", "dev", "test")
        self.assertIn("--pain_asura_log_level=info", copy["instances"][1]["args"])
        self.call("instance", "restart", "asura-1", "--cluster", "dev")
        restarted = self.get(path)
        self.assertNotEqual(restarted["pid"], pid)
        check(restarted, "debug", "debug")
        self.assertEqual(flag(restarted, "log_connected")["value"], "true")
        self.assertEqual(flag(restarted, "log_connection_close")["value"], "false")
        self.post(path, change, 409)
        reset = self.call("instance", "flags", "asura-1", "--cluster", "dev",
                          "--set", "pain_asura_log_level=info", "--persist")
        check(reset, "info", "info")
        saved = "SELECT overrides_json FROM instances WHERE instance_id='asura-1' AND deployment_id=?"
        key = running["config"]["deployment_id"]
        self.assertEqual(json.loads(self.sql(saved, key)[0][0]), {"log_connected": "true"})
        self.call("instance", "flags", "asura-1", "--cluster", "dev", "--set", "log_connected=false", "--persist")
        self.assertEqual(json.loads(self.sql(saved, key)[0][0]), {})
        yama = self.call("instance", "flags", "yama-1", "--cluster", "dev", "--set", "pain_yama_log_level=info")
        self.assertEqual(flag(yama, "pain_yama_log_level")["startup"], "warn")
        after = self.post("/clusters/dev/scale", {"asuras": 3})
        self.assertIn("--pain_asura_raft_snapshot_interval_s=60", after["instances"][3]["args"])
        # Only registration after the live level change should reach spdlog.
        self.check_registration_log(after, expected=1)
        events = self.get("/clusters/dev/events")["events"]
        self.assertTrue(any(e["kind"] == "flag" and e["instance"] == "asura-1" and e["attributes"]["persist"]
                            and e["level"] == "success" for e in events))

    def test_instance_flag_storage_failures(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1")
        row = self.deploy("dev")["instances"][1]
        directory = Path(row["directory"])
        args = ("instance", "flags", "asura-1", "--cluster", "dev")
        # Reject the second write of the transaction. The configuration
        # revision and the live process value must both be restored.
        revision = self.sql("SELECT revision FROM clusters")
        self.sql("""CREATE TRIGGER reject_flags BEFORE UPDATE OF overrides_json ON instances
                    BEGIN SELECT RAISE(ABORT, 'test write failure'); END""")
        self.call(*args, "--set", "pain_asura_log_level=debug", "--persist", error="conflict")
        self.sql("DROP TRIGGER reject_flags")
        self.assertEqual(self.sql("SELECT revision FROM clusters"), revision)
        level = next(f for f in self.call(*args)["flags"] if f["name"] == "pain_asura_log_level")
        self.assertEqual((level["value"], level["startup"]), ("info", "info"))
        self.assertFalse((directory / "flags.json").exists())

        # A stale node snapshot must be refreshed before restarting.
        path = directory.parent / "cluster.json"
        old = path.read_bytes()
        persist = (*args, "--set", "pain_asura_log_level=debug", "--persist")
        self.call(*persist)
        saved = json.loads(path.read_bytes())
        self.assertGreater(saved["revision"], json.loads(old)["revision"])
        daemon = self.call("daemon", "status")
        with closing(http.client.HTTPConnection(daemon["url"].split("//")[1], timeout=5)) as conn:
            conn.request("POST", f"/api/v1/nodes/{saved['deployment_id']}/action",
                         json.dumps({"action": "start", "id": "asura-1", "bootstrap": False,
                                     "revision": json.loads(old)["revision"]}),
                         {"Content-Type": "application/json", "X-Pctl": "1",
                          "X-Pctl-Manager-Id": daemon["manager_id"],
                          "X-Pctl-Machine-Id": daemon["machine_id"]})
            self.assertEqual(conn.getresponse().status, 409)

        path.write_bytes(old)
        self.call(*persist)
        self.assertEqual(json.loads(path.read_bytes()), saved)
        path.write_bytes(old)
        self.call("instance", "restart", "asura-1", "--cluster", "dev")
        live = self.call(*args)
        self.assertNotEqual(live["pid"], row["pid"])
        level = next(f for f in live["flags"] if f["name"] == "pain_asura_log_level")
        self.assertEqual((level["value"], level["startup"]), ("debug", "debug"))

    def test_interrupted_scale_and_retry(self):
        manager = self.ssh_home(with_core=True)
        remote, worker, addr = self.start_agent("127.0.0.2", manager)
        self.addCleanup(self.shutdown)  # Stop the cluster before stopping the remote worker.
        self.call("cluster", "create", "dev", "--machine", addr, "--asuras", "1")
        before = self.deploy("dev")
        directory = Path(before["directory"])
        snapshot = remote / "nodes" / before["config"]["deployment_id"] / "cluster.json"
        old = snapshot.read_bytes()
        scale = ("cluster", "scale", "dev", "--onis", "3")
        self.sql("""CREATE TRIGGER reject_scale BEFORE INSERT ON operations
                    WHEN NEW.action='scale' BEGIN SELECT RAISE(ABORT,'reject'); END""")
        self.call(*scale, error="conflict")
        self.sql("DROP TRIGGER reject_scale")
        self.assertEqual(self.get("/clusters/dev")["config"], before["config"])
        self.assertEqual(snapshot.read_bytes(), old)
        self.assertEqual(len(self.get("/clusters/dev/operations")["operations"]), 1)

        # The worker starts one new instance, but the manager loses the write
        # recording its success. Do not start the next one or revert the layout.
        self.sql("""CREATE TRIGGER reject_result BEFORE UPDATE ON operation_steps
                    WHEN NEW.instance_id='oni-2' AND NEW.status='succeeded'
                    BEGIN SELECT RAISE(ABORT,'reject'); END""")
        self.call(*scale, error="conflict")
        self.sql("DROP TRIGGER reject_result")
        [(attempt, revision)] = self.sql("SELECT operation_id, revision FROM operations WHERE status='running'")
        self.assertEqual(revision, before["config"]["revision"] + 1)
        self.assertEqual(json.loads(snapshot.read_text())["revision"], revision)
        path = "/clusters/dev/operations/" + attempt
        # A live holder keeps the progress visible. Only a new lock owner may
        # persist the interruption, and only once across the CLI and Rinne.
        guard = os.open(directory, os.O_RDONLY)
        try:
            fcntl.flock(guard, fcntl.LOCK_EX)
            self.assertEqual(self.get(path)["steps"][-1]["status"], "running")
            self.call("cluster", "start", "dev", error="conflict")
        finally:
            os.close(guard)
        interrupted = self.get(path)
        self.assertEqual(interrupted["status"], "interrupted")
        self.assertEqual(interrupted["steps"][-1]["instance"], "oni-2")
        self.assertEqual(interrupted["steps"][-1]["status"], "interrupted")
        self.assertEqual(self.call("cluster", "operation", "dev", attempt), interrupted)
        view = self.get("/clusters/dev")
        pids = {i["id"]: i["pid"] for i in view["instances"]}
        self.assertTrue(pids["oni-2"])
        self.assertIsNone(pids["oni-3"])
        events = self.get("/clusters/dev/events")["events"]
        self.assertEqual([e["operation_id"] for e in events if e["attributes"].get("status") == "interrupted"], [attempt])

        # No event log and no Yama response. Do not silently retry a mutation.
        self.sql("DELETE FROM events WHERE deployment_id=?", before["config"]["deployment_id"])
        self.assertEqual(self.call("cluster", "events", "dev")["events"], [])
        sad = directory / "bin/sad"
        original = sad.rename(sad.with_suffix(".real"))
        try:
            sad.write_text("#!/bin/sh\nexit 1\n")
            sad.chmod(0o700)
            err = self.call("cluster", "start", "dev", error="operation_failed")
            self.assertIn("get-cluster", err["message"])
            self.assertEqual(self.get(path), interrupted)
        finally:
            original.replace(sad)
        self.assertEqual(len(self.get("/clusters/dev/operations")["operations"]), 2)
        repaired = self.call("cluster", "start", "dev")
        self.assertEqual(repaired["state"], "running")
        self.assertEqual(repaired["config"], view["config"])
        for row in repaired["instances"]:
            if pids[row["id"]]:
                self.assertEqual(row["pid"], pids[row["id"]])
        self.assertNotEqual(repaired["deployment"]["operation_id"], attempt)
        self.assertEqual(repaired["deployment"]["status"], "succeeded")
        self.assertEqual(self.get(path), interrupted)
        self.assertTrue(worker("status")["healthy"])

    def test_rinne_drains_shared_remote_daemon_without_a_local_worker(self):
        self.ssh_home(with_core=True, console=False)
        host = "127.0.0.2"
        agent = self.agent_root(host)
        with socket.socket() as sock:
            sock.bind((host, 0))
            addr = f"{host}:{sock.getsockname()[1]}"
        self.addCleanup(lambda: self.agent_daemon(agent, "stop") if (agent / "pctl-daemon").exists() else None)
        self.addCleanup(self.shutdown)
        args = ["--machine", addr, "--asuras", "1"]
        payload = b""
        for name in ("dev", "test"):
            self.call("cluster", "create", name, *args)
            cluster = self.deploy(name)
            payload += otlp.batch(cluster["config"], otlp.record(cluster["instances"][1]["endpoint"]))
        target = self.agent_daemon(agent, "status")["otlp_endpoint"]
        otlp.send(target, payload)
        self.member_events(0)
        self.start_console()
        for name in ("dev", "test"):
            self.assertEqual(self.member_events(1, name)[0]["instance"], "asura-1")
        self.assertFalse(self.call("daemon", "status")["running"])

        # A failed write for one deployment must not roll back another.
        self.sql("""CREATE TRIGGER reject_dev BEFORE INSERT ON events WHEN NEW.source='yama'
                    AND NEW.deployment_id=(SELECT deployment_id FROM clusters WHERE name='dev')
                    BEGIN SELECT RAISE(ABORT, 'events disabled'); END""")
        otlp.send(target, payload)
        self.member_events(2, "test")
        self.call("web", "stop")
        self.member_events(1)
        self.sql("DROP TRIGGER reject_dev")

        # Old queued records cannot follow a reused name into a new deployment.
        otlp.send(target, payload)
        self.member_events(2, "test")
        self.call("cluster", "stop", "dev", "--confirm", "dev")
        self.call("cluster", "delete", "dev", "--confirm", "dev")
        self.call("cluster", "create", "dev", *args)
        self.deploy("dev")
        self.start_console()
        self.member_events(3, "test")
        self.member_events(0)
        self.assertFalse(self.call("daemon", "status")["running"])

    def test_machine_page_upgrades_only_confirmed_running_remote_agents(self):
        manager = self.ssh_home(with_core=True)
        first, one, addr1 = self.start_agent("127.0.0.2", manager)
        second, two, addr2 = self.start_agent("127.0.0.3", manager)
        self.addCleanup(self.shutdown)
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--machine", addr1, "--machine", addr2,
                  "--asuras", "1", "--place", "asura-1=127.0.0.2", "--place", "oni-1=127.0.0.3")
        before = self.deploy("dev")
        local, a, b = [m["machine_id"] for m in before["config"]["machines"]]
        path = "/clusters/dev/daemon-upgrades"
        self.assertEqual(self.get(path)["machine_ids"], [])
        for invalid in ([], [local], [a, a], [a, str(uuid.uuid4())]):
            self.post(path, {"machine_ids": invalid}, 400)
        self.change_agent_build(first)
        self.change_agent_build(second, running=False)
        try:
            self.assertEqual(self.get(path)["machine_ids"], [a])
            self.assertFalse((self.root / "calls").exists())
            self.post(path, {"machine_ids": [b]}, 409)
            self.assertFalse(two("status")["running"])
        finally:
            two("start")
        self.assertEqual(self.get(path)["machine_ids"], [a, b])
        self.assertEqual(self.get(path + "?machine_id=" + b)["machine_ids"], [b])
        pids = [daemon("status")["pid"] for daemon in (one, two)]
        batch = {"machine_ids": [a, b]}
        preview = self.post(path, batch, 409)
        self.assertEqual(preview["impact"]["kind"], "upgrade_agents")
        self.assertEqual([m["addr"] for m in preview["impact"]["agents"]], [addr1, addr2])
        single = self.post(path, {"machine_ids": [a], "confirm": preview["confirm"]}, 409)
        self.assertNotEqual(single["confirm"], preview["confirm"])
        self.assertEqual(pids, [daemon("status")["pid"] for daemon in (one, two)])
        self.assertNotIn("install", (self.root / "calls").read_text())
        rows = self.post(path, dict(batch, confirm=preview["confirm"]))["machines"]
        self.assertEqual([row["machine_id"] for row in rows if row["ready"]], [a, b])
        for row, daemon, pid in zip(rows, (one, two), pids):
            self.assertNotEqual(daemon("status")["pid"], pid)
            self.assertTrue((Path(row["backup"]) / "pctl-daemon").is_file())
        self.assertEqual(self.get(path)["machine_ids"], [])
        after = self.get("/clusters/dev")
        self.assertEqual([i["pid"] for i in after["instances"]], [i["pid"] for i in before["instances"]])
        events = self.get("/clusters/dev/events")["events"]
        self.assertEqual({e["object"] for e in events if e["kind"] == "agent_upgrade"}, {addr1, addr2})

    def test_remote_yama_and_live_expansion(self):
        # Two independently managed hosts. Only the coordinator has a core.
        manager = self.ssh_home(with_core=True)
        host = "127.0.0.2"
        remote, worker, addr = self.start_agent(host, manager)

        def stop_both():
            try:
                if not worker("status")["running"]:
                    worker("start", "--listen", addr)
                self.shutdown()
            finally:
                worker("stop")

        self.addCleanup(stop_both)
        draft = self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--machine", addr,
                          "--asuras", "1", "--place", f"yama-1={host}", "--place", f"oni-1={host}")
        self.assertTrue(draft["endpoint"].startswith(host + ":"))
        self.assertFalse((remote / "nodes").exists())
        before = self.deploy("dev")
        daemon_pid = self.call("daemon", "status")["pid"]
        worker_pid = worker("status")["pid"]
        self.call("web", "stop")
        otlp.send(self.call("daemon", "status")["otlp_endpoint"],
                  otlp.batch(before["config"], otlp.record(before["instances"][1]["endpoint"])), rejected=1)
        self.assertEqual(self.call("cluster", "show", "dev")["state"], "running")
        self.start_console()
        self.assertEqual(self.get("/clusters/dev")["state"], "running")
        self.assertEqual(worker("status")["pid"], worker_pid)
        self.assertEqual(self.call("daemon", "status")["pid"], daemon_pid)
        key = before["config"]["deployment_id"]
        self.assertEqual(Path(before["instances"][0]["directory"]), remote / "nodes" / key / "yama-1")
        self.assertTrue((remote / "nodes" / key / "bin" / "oni").is_file())
        path = "/clusters/dev/instances/oni-1/flags"
        pid = self.get(path)["pid"]
        # The agent launches the core directly and reaps it after a restart.
        self.assertEqual(int(Path(f"/proc/{pid}/stat").read_text().split()[3]), worker_pid)
        self.post(path, {"name": "enable_rpcz", "value": "true", "persist": True,
                         "pid": pid, "expected": "false"})
        flags = self.sql("SELECT overrides_json FROM instances WHERE deployment_id=? AND instance_id='oni-1'", key)
        self.assertEqual(json.loads(flags[0][0]), {"enable_rpcz": "true"})
        self.assertFalse((remote / "nodes" / key / "oni-1/flags.json").exists())
        self.assertFalse((remote / "pctl.sqlite3").exists())
        before = self.call("instance", "restart", "oni-1", "--cluster", "dev", "--confirm", "oni-1")
        self.assertNotEqual(before["instances"][-1]["pid"], pid)
        self.assertFalse(Path(f"/proc/{pid}").exists())
        remote_flags = self.get(path)["flags"]
        rpcz = next(f for f in remote_flags if f["name"] == "enable_rpcz")
        self.assertEqual((rpcz["value"], rpcz["startup"], rpcz["role_value"]), ("true", "true", "false"))
        # A single agent owns different directories for the same manager's clusters.
        self.call("cluster", "copy", "dev", "test")
        other = self.deploy("test")
        other_key = other["config"]["deployment_id"]
        self.assertEqual(worker("status")["pid"], worker_pid)
        self.assertNotEqual(other_key, key)
        self.assertEqual(Path(other["instances"][0]["directory"]), remote / "nodes" / other_key / "yama-1")
        self.call("cluster", "stop", "test", "--confirm", "test")
        # Upgrading a shared agent to start one cluster must leave the other
        # cluster's live processes and membership alone.
        worker("stop")
        with (remote / "pctl-daemon").open("ab") as f:
            f.write(b"previous build")
        previous_pid = worker("start", "--listen", addr)["pid"]
        preview = self.post("/clusters/test/start", {}, 409)
        self.assertEqual(preview["impact"]["manager_id"], manager)
        self.assertEqual(worker("status")["pid"], previous_pid)
        self.assertEqual(self.get("/clusters/test")["state"], "stopped")
        resumed = self.post("/clusters/test/start", {"confirm": preview["confirm"]})
        self.assertEqual(resumed["state"], "running")
        self.assertNotEqual(worker("status")["pid"], previous_pid)
        live = self.get("/clusters/dev")
        self.assertEqual(live["cluster_id"], before["cluster_id"])
        self.assertEqual([i["pid"] for i in live["instances"]], [i["pid"] for i in before["instances"]])
        self.call("cluster", "stop", "test", "--confirm", "test")
        self.call("cluster", "delete", "test", "--confirm", "test")
        self.assertFalse((remote / "nodes" / other_key).exists())
        self.assertEqual(self.get("/clusters/dev")["instances"][0]["pid"], before["instances"][0]["pid"])
        pool = self.call("pool", "create", "old", "--cluster", "dev", "--replicas", "1", "--split-key", "/m")
        self.sdk(before, "old", "/file")
        for invalid in [{"asuras": 1}, {"onis": 65}, {"asuras": 2, "ports": {"oni-1": 0}},
                        {"asuras": 2, "placements": {"asura-2": "127.0.0.3"}},
                        {"asuras": 2, "machines": [{"host": "127.0.0.1"}]},
                        {"asuras": 2, "package": "default"}]:
            self.post("/clusters/dev/scale", invalid, 400)
        with socket.socket() as occupied:
            occupied.bind((host, 0))
            occupied.listen()
            self.post("/clusters/dev/scale", {"asuras": 2, "placements": {"asura-2": host},
                                             "ports": {"asura-2": occupied.getsockname()[1]}}, 409)
        self.assertEqual(self.get("/clusters/dev")["config"], before["config"])
        ports = {"asura-2": before["instances"][1]["port"], "oni-2": before["instances"][2]["port"]}
        after = self.post("/clusters/dev/scale", {"asuras": 3, "onis": 2, "ports": ports,
                                                  "placements": {"asura-2": host}})
        self.assertEqual(after["state"], "running")
        self.assertEqual(after["running"], 6)
        started = [s["instance"] for s in after["deployment"]["steps"] if s["kind"] == "start"]
        self.assertEqual(started, ["asura-2", "asura-3", "oni-2"])
        self.assertEqual(before["cluster_id"], after["cluster_id"])
        self.assertEqual(after["pools"], [pool])
        instances = {i["id"]: i for i in after["instances"]}
        for old in before["instances"]:
            for field in ["pid", "endpoint", "directory", "args"]:
                self.assertEqual(instances[old["id"]][field], old[field])
        for name, port in ports.items():
            self.assertEqual(instances[name]["port"], port)
            self.assertTrue(instances[name]["membership"]["online"])
        self.assertTrue(instances["asura-2"]["endpoint"].startswith(host + ":"))
        self.check_registration_log(after)
        self.sdk(after, "old", "/file", create=False)
        new_pool = self.call("pool", "create", "new", "--cluster", "dev", "--split-key", "/m")
        self.assertTrue(new_pool["ready"])
        self.assertIn(instances["asura-2"]["endpoint"], new_pool["partitions"][0]["peers"])
        self.assertEqual(len(json.loads((self.root / "monitoring" / "targets.json").read_text())), 6)
        self.call("cluster", "scale", "dev", "--asuras", "2", error="invalid_argument")
        self.call("instance", "stop", "asura-2", "--cluster", "dev")
        partial = self.call("cluster", "scale", "dev", "--onis", "3")
        self.assertEqual(partial["state"], "partial")
        self.assertIsNone(next(i for i in partial["instances"] if i["id"] == "asura-2")["pid"])
        self.call("instance", "start", "asura-2", "--cluster", "dev")
        self.assertEqual(self.get("/clusters/dev")["state"], "running")
        worker("stop")
        for _ in range(2):
            offline = self.get("/clusters/dev")["instances"]
            self.assertEqual(offline[0]["health"], "unknown")
            self.assertEqual(next(i for i in offline if i["id"] == "oni-1")["args"], [])
        events = self.get("/clusters/dev/events")["events"]
        lost = [e for e in events if e["kind"] == "health" and e["instance"] == "yama-1"]
        self.assertEqual([(e["attributes"]["health"], e["level"]) for e in lost], [("unknown", "warning")])
        self.assertTrue(any(e["kind"] == "pool" and e["object"] == "new" for e in events))
        worker("start", "--listen", addr)
        self.assertEqual(self.get("/clusters/dev")["cluster_id"], before["cluster_id"])
        self.assertTrue(any(e["kind"] == "health" and e["instance"] == "yama-1" and e["attributes"]["health"] == "running"
                            for e in self.call("cluster", "events", "dev")["events"]))
        # A damaged event or a rejected batch cannot change the result of a stop.
        self.sql("UPDATE events SET attributes_json='invalid' WHERE deployment_id=?", key)
        self.call("cluster", "events", "dev", error="invalid_data")
        self.assertEqual(self.get("/clusters/dev")["state"], "running")
        high_water = "SELECT last_event_id FROM clusters WHERE deployment_id=?"
        checkpoint = self.sql(high_water, key)
        self.sql("""CREATE TRIGGER reject_event BEFORE INSERT ON events
                    BEGIN SELECT RAISE(ABORT, 'events disabled'); END""")
        stop = self.call("cluster", "stop", "dev", "--confirm", "dev")
        self.assertEqual(self.get("/clusters/dev")["active"], 0)
        self.assertEqual(self.sql(high_water, key), checkpoint)
        recorded = self.call("cluster", "operation", "dev", stop["deployment"]["operation_id"])
        self.assertEqual(recorded["status"], "succeeded")
        self.sql("DROP TRIGGER reject_event")
        self.call("cluster", "scale", "dev", "--onis", "4", error="conflict")
        self.call("cluster", "delete", "dev", "--confirm", "dev")
        self.assertFalse((remote / "nodes" / key).exists())

    def add_external(self, cluster, role):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            endpoint = "127.0.0.1:" + str(sock.getsockname()[1])
        if role == "oni":
            command = ("add-oni", endpoint, "--cluster", cluster["name"], "--host", "host01",
                       "--rack", "rack01", "--region", "east", "--zone", "a")
            self.call(*command, "--disks", "2,65536", error="invalid_argument")
            registration = self.call(*command, "--disks", "2,0,2")
            self.assertEqual(registration, self.call(*command))
            self.assertEqual(registration, self.call(*command, "--disks", "0,2"))
            self.assertEqual(registration["node"]["host"], "host01")
            self.assertEqual(registration["node"]["rack"], "rack01")
            self.assertEqual(registration["node"]["region"], "east")
            self.assertEqual(registration["node"]["zone"], "a")
            self.assertEqual(registration["node"]["disks"], [{"index": 0}, {"index": 2}])
            self.assertIsNone(registration["local_disks"])
        else:
            registration = self.sad("yama", "register-node", "--host", cluster["endpoint"],
                                    "--role", role, "--endpoint", endpoint)
        members = self.sad("yama", "get-cluster", "--host", cluster["endpoint"])["nodes"]
        member = next(m for m in members if m["node"]["endpoint"] == endpoint)
        self.assertEqual(registration["node"]["role"], role)
        self.assertEqual(member["node"], registration["node"])
        self.assertFalse(member["online"])
        self.assertEqual(member["last_heartbeat_ms"], 0)
        self.start_external(role, endpoint, cluster["cluster_id"], member["node"]["id"])
        for _ in range(20):
            members = self.call("cluster", "show", cluster["name"])["external_members"]
            if any(m["node"] == registration["node"] and m["online"] for m in members):
                return endpoint
            time.sleep(.25)
        self.fail(f"Missing heartbeat for {endpoint}: {members}")

    def start_external(self, role, endpoint, cluster_id, node_id):
        directory = self.root / f"external-{endpoint}"
        directory.mkdir()
        cmd = [self.bin / role, f"--pain_{role}_listen_address={endpoint}",
               f"--pain_{role}_cluster_id={cluster_id}", f"--pain_{role}_id={node_id}",
               "--pain_base_tracer_otlp_http_exporter_enable=false"]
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
        for _ in range(50):
            if proc.poll() is not None:
                self.fail(log.read_text(errors="replace")[-2400:])
            try:
                with closing(http.client.HTTPConnection(endpoint, timeout=1)) as conn:
                    conn.request("GET", "/health")
                    if conn.getresponse().status == 200:
                        return
            except OSError:
                pass
            time.sleep(.1)
        self.fail(f"{role} never became healthy on {endpoint}")

    def test_sdk_discovery_and_external_members(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1")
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
        oni = self.add_external(dev, "oni")
        peers = {dev["instances"][1]["endpoint"], self.add_external(dev, "asura"),
                 self.add_external(dev, "asura")}
        pool = self.call("pool", "create", "mixed", "--cluster", "dev", "--split-key", "/m")
        self.assertTrue(pool["ready"])
        for partition in pool["partitions"]:
            self.assertEqual(set(partition["peers"]), peers)
            self.assertNotIn(oni, partition["peers"])
        self.sdk(dev, "mixed", "/a/stream", consul=server)
        for _ in range(20):
            current = self.call("cluster", "show", "dev")
            if all(set(p["active_peers"]) == peers for p in current["pools"][0]["partitions"]):
                break
            time.sleep(.25)
        else:
            self.fail(f"Waiting for local and external Asura replicas: {current['pools']}")
        self.assertEqual(len(current["external_members"]), 3)
        self.assertEqual(len(current["instances"]), 3)
        self.assertEqual(sorted(m["replica_count"] for m in current["external_members"]), [0, 2, 2])
        self.assertIsNone(current["instances"][1]["stop_warning"])

        # Managed names no longer match the ID sequence after external registrations.
        expanded = self.call("cluster", "scale", "dev", "--asuras", "2", "--onis", "2")
        for role, expected in [("asura", 4), ("oni", 3)]:
            row = next(i for i in expanded["instances"] if i["id"] == f"{role}-2")
            self.assertEqual(row["membership"]["node"]["id"], expected)
            self.assertIn(f"--pain_{role}_id={expected}", row["args"])

    def test_five_yamas_with_two_followers_down(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--yamas", "5", "--asuras", "1")
        dev = self.deploy("dev")
        followers = [i["id"] for i in dev["instances"] if i["role"] == "yama"
                     and i["endpoint"] != dev["yama_leader"]]
        for replica in followers[:2]:
            partial = self.call("instance", "stop", replica, "--cluster", "dev", "--confirm", replica)
            self.assertEqual(partial["yama_leader"], dev["yama_leader"])
        # A quorum can still commit placement and serve the same discovery file.
        self.call("pool", "create", "ha", "--cluster", "dev", "--replicas", "1", "--split-key", "/m")
        self.sdk(dev, "ha", "/hello")
        warning = self.call("instance", "stop", followers[2], "--cluster", "dev", error="confirmation_required")
        self.assertEqual(warning["impact"]["kind"], "lose_yama_quorum")

    def test_yama_failover(self):
        manager = self.ssh_home(with_core=True)
        _, east, addr2 = self.start_agent("127.0.0.2", manager)
        _, _, addr3 = self.start_agent("127.0.0.3", manager)
        self.addCleanup(self.shutdown)
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--machine", addr2,
                  "--machine", addr3, "--yamas", "3", "--asuras", "1")
        dev = self.deploy("dev")
        peers = dev["instances"][:3]
        self.assertEqual([i["machine"] for i in peers], [0, 1, 2])
        leader = next(i for i in peers if i["endpoint"] == dev["yama_leader"])
        pool = self.call("pool", "create", "ha", "--cluster", "dev", "--replicas", "1", "--split-key", "/m")
        self.sdk(dev, "ha", "/hello")

        # An agent accepts events only from the Yama replica assigned to it.
        receiver = east("status")["otlp_endpoint"]
        record = otlp.record(dev["instances"][3]["endpoint"])
        otlp.send(receiver, otlp.batch(dev["config"], record, instance="yama-1"), rejected=1)
        otlp.send(receiver, otlp.batch(dev["config"], record, instance="yama-2"))

        self.assertEqual(leader["stop_impact"]["kind"], "stop_yama_replica")
        self.call("instance", "stop", leader["id"], "--cluster", "dev", "--confirm", leader["id"])
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            current = self.call("cluster", "show", "dev")
            if (current["yama_leader"] and current["pools"][0]["ready"]
                    and all(i["membership"]["online"] for i in current["instances"][3:])):
                break
            time.sleep(.2)
        else:
            self.fail(f"No new leader and heartbeats: {current}")
        self.assertNotEqual(current["yama_leader"], dev["yama_leader"])
        self.assertEqual(current["endpoint"], dev["endpoint"])
        refreshed = self.sad("yama", "get-cluster", "--host", dev["endpoint"])
        self.assertEqual(refreshed["header"]["remote_side"], current["yama_leader"])
        for before, after in zip(dev["instances"][3:], current["instances"][3:]):
            self.assertEqual(after["pid"], before["pid"])
            self.assertGreater(after["membership"]["last_heartbeat_ms"], before["membership"]["last_heartbeat_ms"])
        self.assertEqual(self.call("pool", "show", "ha", "--cluster", "dev")["id"], pool["id"])
        self.sdk(dev, "ha", "/hello", create=False)
        # Mutations and new members must also find the new leader.
        self.post("/clusters/dev/scale", {"yamas": 1, "onis": 2}, 400)
        expanded = self.call("cluster", "scale", "dev", "--onis", "2")
        self.assertEqual(expanded["endpoint"], dev["endpoint"])
        self.assertTrue(expanded["instances"][-1]["membership"]["online"])
        another = next(i["id"] for i in peers if i["id"] != leader["id"])
        warning = self.call("instance", "stop", another, "--cluster", "dev", error="confirmation_required")
        self.assertEqual(warning["impact"]["kind"], "lose_yama_quorum")
        restored = self.call("instance", "start", leader["id"], "--cluster", "dev")
        self.assertEqual(restored["state"], "running")
        for old, new in zip(dev["instances"], restored["instances"]):
            if old["id"] != leader["id"]:
                self.assertEqual(old["pid"], new["pid"])

        self.call("cluster", "stop", "dev", "--confirm", "dev")
        # A process reusing a stopped Yama port must not receive management traffic.
        with socket.socket() as other:
            other.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            other.bind(("127.0.0.1", peers[0]["port"]))
            other.listen()
            self.call("pool", "show", "ha", "--cluster", "dev", error="conflict")
            other.setblocking(False)
            with self.assertRaises(BlockingIOError):
                other.accept()
        alone = self.call("instance", "start", "yama-2", "--cluster", "dev")
        self.assertEqual(alone["running"], 1)
        self.assertIsNone(alone["yama_leader"])
        self.call("pool", "show", "ha", "--cluster", "dev", error="conflict")
        restarted = self.call("cluster", "start", "dev")
        self.assertEqual(restarted["state"], "running")
        self.assertEqual(restarted["cluster_id"], dev["cluster_id"])
        self.assertEqual(restarted["pools"][0]["id"], pool["id"])
        self.sdk(restarted, "ha", "/hello", create=False)

    def test_members_can_restart_while_yama_is_down(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1")
        dev = self.deploy("dev")
        self.call("pool", "create", "streams", "--cluster", "dev", "--replicas", "1", "--split-key", "/m")
        self.sdk(dev, "streams", "/file")
        self.call("instance", "stop", "yama-1", "--cluster", "dev", "--confirm", "yama-1")
        for old in dev["instances"][1:]:
            current = self.call("instance", "restart", old["id"], "--cluster", "dev", "--confirm", old["id"])
            row = next(i for i in current["instances"] if i["id"] == old["id"])
            self.assertNotEqual(row["pid"], old["pid"])
            self.assertEqual(row["health"], "running")
            self.assertIsNone(row["membership"])
            self.assertEqual(row["args"], old["args"])
        restored = self.call("instance", "start", "yama-1", "--cluster", "dev")
        self.assertTrue(restored["pools"][0]["ready"])
        self.assertEqual(restored["instances"][1]["membership"]["replica_count"], 2)
        self.sdk(restored, "streams", "/file", create=False)

    def test_member_identity_requires_registration_or_a_saved_id(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1")
        oni = self.deploy("dev")["instances"][-1]
        saved = Path(oni["directory"]) / "node-id.json"
        node_id = oni["membership"]["node"]["id"]
        self.call("instance", "stop", "oni-1", "--cluster", "dev", "--confirm", "oni-1")
        saved.write_text(str(node_id + 1))
        self.call("instance", "start", "oni-1", "--cluster", "dev", error="conflict")
        self.assertEqual(json.loads(saved.read_text()), node_id + 1)
        self.call("instance", "stop", "yama-1", "--cluster", "dev", "--confirm", "yama-1")
        saved.unlink()
        self.call("instance", "start", "oni-1", "--cluster", "dev", error="conflict")
        self.assertFalse(saved.exists())
        self.call("instance", "start", "yama-1", "--cluster", "dev")
        restored = self.call("instance", "start", "oni-1", "--cluster", "dev")
        self.assertEqual(restored["state"], "running")
        self.assertEqual(json.loads(saved.read_text()), node_id)

    def test_restart_requires_the_original_catalog(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1")
        dev = self.deploy("dev")
        pool = self.call("pool", "create", "original", "--cluster", "dev", "--replicas", "1", "--split-key", "/m")
        self.call("cluster", "stop", "dev", "--confirm", "dev")
        data = Path(dev["instances"][0]["directory"]) / "data"
        backup = data.rename(data.with_name("saved-catalog"))
        try:
            self.call("cluster", "start", "dev", error="operation_failed")
            self.assertFalse(data.exists())
        finally:
            backup.rename(data)
        recovered = self.call("cluster", "start", "dev")
        self.assertEqual(recovered["cluster_id"], dev["cluster_id"])
        self.assertEqual([p["id"] for p in recovered["pools"]], [pool["id"]])

    def test_membership_and_timeout(self):
        self.start_console()
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1")
        dev = self.deploy("dev")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            endpoint = "127.0.0.1:" + str(sock.getsockname()[1])
        for interval in (0, 5000):
            failed = subprocess.run([self.bin / "yama", "--pain_yama_cluster_id=1", "--pain_yama_create_if_missing",
                                     f"--pain_yama_listen_address={endpoint}", "--pain_yama_heartbeat_timeout_ms=5000",
                                     f"--pain_yama_heartbeat_interval_ms={interval}",
                                     "--pain_base_tracer_otlp_http_exporter_enable=false"],
                                    cwd=self.root, capture_output=True, timeout=10)
            self.assertNotEqual(failed.returncode, 0)
            self.assertFalse((self.root / "data").exists())
        for role in ("oni", "asura"):
            cmd = [self.bin / role, f"--pain_{role}_listen_address={endpoint}",
                   "--pain_base_tracer_otlp_http_exporter_enable=false"]
            for flag in ("cluster_id", "id"):
                failed = subprocess.run([*cmd, f"--pain_{role}_{flag}=1"], cwd=self.root, capture_output=True, timeout=10)
                self.assertNotEqual(failed.returncode, 0)
        # Process health is local, even with no registration. An Asura probe
        # cannot accept an Oni on that address, even with a matching numeric ID.
        self.start_external("oni", endpoint, dev["cluster_id"], 2)
        members = self.sad("yama", "get-cluster", "--host", dev["endpoint"])["nodes"]
        self.assertEqual(len(members), 2)
        args = ("yama", "register-node", "--host", dev["endpoint"], "--endpoint", endpoint)
        for _ in range(2):
            registered = self.sad(*args, "--role", "asura")
            self.assertEqual(registered["node"], {"role": "asura", "id": 2, "endpoint": endpoint,
                                                   "host": "", "rack": "", "region": "", "zone": "", "disks": []})
        self.sad(*args, "--role", "asura", "--id", "0", success=False)
        self.sad(*args, "--role", "asura", "--id", "1", success=False)
        self.sad(*args, "--role", "oni", success=False)
        members = self.sad("yama", "get-cluster", "--host", dev["endpoint"])["nodes"]
        self.assertEqual(len(members), 3)
        external = next(m for m in members if m["node"]["endpoint"] == endpoint)
        self.assertFalse(external["online"])
        self.assertEqual(external["last_heartbeat_ms"], 0)
        original = dev["instances"][-1]["membership"]
        self.member_events(0)
        self.call("instance", "stop", "oni-1", "--cluster", "dev", "--confirm", "oni-1")
        # No cluster status poll between the last heartbeat and the event.
        offline, = self.member_events(1)
        self.assertEqual((offline["kind"], offline["level"]), ("pain.member.offline", "warning"))
        self.assertEqual(offline["instance"], "oni-1")
        self.assertEqual(offline["object"], f"oni:{original['node']['id']}")
        self.assertEqual(offline["attributes"], {"role": "oni", "node_id": original["node"]["id"],
                                                 "endpoint": original["node"]["endpoint"]})
        view = self.call("cluster", "show", "dev")
        self.assertFalse(view["external_members"][0]["online"])
        latest = view["instances"][-1]["membership"]
        self.assertFalse(latest["online"])
        self.assertEqual(latest["node"], original["node"])
        started = self.call("instance", "start", "oni-1", "--cluster", "dev")
        current = started["instances"][-1]["membership"]
        self.assertTrue(current["online"])
        self.assertEqual(current["node"], original["node"])
        self.assertGreater(current["last_heartbeat_ms"], original["last_heartbeat_ms"])
        online, first = self.member_events(2)
        self.assertEqual(first, offline)
        self.assertEqual((online["kind"], online["level"]), ("pain.member.online", "success"))
        self.assertEqual(online["attributes"], offline["attributes"])
        self.assertRegex(online["trace_id"], r"^[0-9a-f]{32}$")
        self.assertRegex(online["span_id"], r"^[0-9a-f]{16}$")
        self.assertEqual(self.call("cluster", "events", "dev", "--kind", "heartbeat")["events"], [])

    def test_heartbeat_log_survives_receiver_outage(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1")
        yama, asura, _ = self.deploy("dev")["instances"]
        log = Path(yama["directory"]) / "yama.log"

        def wait_for_event(kind):
            marker = (f"event:pain.member.{kind} role:asura node_id:{asura['membership']['node']['id']} "
                      f"endpoint:{asura['endpoint']}")
            for _ in range(100):
                if marker in log.read_text(errors="replace"):
                    return
                time.sleep(.1)
            self.fail(f"Yama did not log {marker}")

        self.call("daemon", "stop")
        self.addCleanup(self.call, "daemon", "start")
        member = os.pidfd_open(asura["pid"])
        self.addCleanup(os.close, member)
        signal.pidfd_send_signal(member, signal.SIGSTOP)
        try:
            wait_for_event("offline")
        finally:
            signal.pidfd_send_signal(member, signal.SIGCONT)
        wait_for_event("online")
        self.assertFalse(self.call("daemon", "status")["running"])

    def test_batch_disk_registration_and_reporting(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1")
        dev = self.deploy("dev")
        oni = dev["instances"][-1]
        oni_id = str(oni["membership"]["node"]["id"])
        ids = ("--cluster-id", str(dev["cluster_id"]), "--oni-id", oni_id)
        command = ("add-disk", "--cluster", "dev", "--oni", oni_id, "--index")
        self.call(*command, "1,,2", error="invalid_argument")
        self.call(*command, "/dev/sda", error="invalid_argument")
        wrong = self.sad("oni", "add-disk", "--host", oni["endpoint"], "--cluster-id", str(dev["cluster_id"]),
                         "--oni-id", str(int(oni_id) + 1), "--index", "3", success=False)
        self.assertEqual(wrong["header"]["status"], 20011)
        added = self.call(*command, "5,0,5")
        expected = [{"index": 0}, {"index": 5}]
        self.assertEqual(added["node"]["role"], "oni")
        self.assertEqual(added["node"]["disks"], expected)
        self.assertEqual(added["local_disks"], expected)
        self.assertEqual(self.call(*command, "0,5"), added)

        # Yama keeps only registered disks when it probes the local disk set.
        local = self.sad("oni", "add-disk", "--host", oni["endpoint"], *ids, "--index", "7,9")
        self.assertEqual(local["disks"], expected + [{"index": 7}, {"index": 9}])
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            log = self.call("instance", "logs", "yama-1", "--cluster", "dev")["text"]
            if f"Oni {oni_id} reported unregistered disks 7,9" in log:
                break
            time.sleep(.2)
        else:
            self.fail("Yama did not flag the unregistered disks")
        member = self.call("cluster", "show", "dev")["instances"][-1]["membership"]
        self.assertTrue(member["online"])
        self.assertEqual(member["node"]["disks"], expected)
        self.assertEqual(member["reported_disks"], expected)

        registered = self.sad("yama", "add-disk", "--host", dev["endpoint"], *ids, "--index", "7,9")
        self.assertEqual(registered["node"]["role"], "oni")
        self.assertEqual(registered["node"]["disks"], local["disks"])
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            member = self.call("cluster", "show", "dev")["instances"][-1]["membership"]
            if member["reported_disks"] == local["disks"]:
                break
            time.sleep(.2)
        self.assertEqual(member["reported_disks"], local["disks"])

    def test_custom_topology(self):
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--asuras", "1", "--onis", "2",
                  "--flags", json.dumps({"oni": {"pain_oni_store": "local://data"}}))
        dev = self.deploy("dev")
        self.assertEqual(dev["running"], 4)
        self.assertEqual([i["id"] for i in dev["instances"]], ["yama-1", "asura-1", "oni-1", "oni-2"])
        _, asura, oni, _ = dev["instances"]
        self.assertEqual(dev["pools"], [])
        demo = self.sdk(dev, "streams", "/db/t042/wal", success=False)
        self.assertIn("open pool failed (20001)", demo.stderr)
        self.assertIn("Pool 'streams' does not exist", demo.stderr)
        self.assertIsNone(asura["stop_warning"])
        shortage = self.call("pool", "create", "streams", "--cluster", "dev", error="conflict")
        self.assertEqual(shortage["status"], 20010)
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
        self.assertEqual(pool["cluster_id"], dev["cluster_id"])
        self.assertEqual([p["id"] for p in groups], [1, 2, 3])
        demo = self.sdk(dev, "streams", "/db/t042/wal")
        route = ("asura", "open", "--host", asura["endpoint"], "--cluster-id", str(dev["cluster_id"]),
                 "--pool-id", str(pool["id"]))
        file_args = (*route, "--partition-id", str(groups[1]["id"]), "--path", "/db/t042/wal")
        file_id = self.sad(*file_args)["file_info"]["file_id"]
        self.assertIn("file_id=" + file_id, demo.stdout)
        self.assertEqual(file_id, struct.pack(">IIQ", dev["cluster_id"], pool["id"], 2 << 40 | 1).hex())

        # Exercise the low-level Oni API with a known placement vector. The
        # SDK does not yet request a placement or allocate its own ChunkIDs.
        chunk_id = file_id + struct.pack(">II", 2, 7 << 8 | 1).hex()
        oni_id = oni["membership"]["node"]["id"]
        target = ("--host", oni["endpoint"], "--chunk-id", chunk_id)
        create = ("oni", "create-chunk", *target, "--oni-id", str(oni_id))
        self.assertNotIn("chunk_id", self.sad(*create))
        self.sad("oni", "append-chunk", *target, "--data", "hello")
        self.sad(*create)
        wrong = self.sad("oni", "create-chunk", *target, "--oni-id", str(oni_id + 1), success=False)
        self.assertEqual(wrong["header"]["status"], 20011)
        query = self.sad("oni", "query-chunk", *target)
        self.assertEqual(query["chunk_options"], {"oni_id": oni_id})
        self.assertEqual((int(query["size"]), query["sealed"]), (5, False))
        listed = self.sad("oni", "list-chunk", "--host", oni["endpoint"], "--start", chunk_id, "--limit", "1")
        self.assertEqual(listed["chunk_ids"], [chunk_id])
        self.assertFalse(listed["has_more"])
        self.call("instance", "restart", "oni-1", "--cluster", "dev", "--confirm", "oni-1")
        self.sad(*create)
        self.assertTrue(self.sad("oni", "query-chunk", *target)["sealed"])
        output = self.root / "chunk.out"
        self.sad("oni", "read-chunk", *target, "--length", "5", "--output", str(output))
        self.assertEqual(output.read_bytes(), b"hello")
        invalid = self.sad("oni", "read-chunk", *target, "--length", "6", "--output", str(output), success=False)
        self.assertEqual(invalid["header"]["status"], 20002)
        self.assertEqual(output.read_bytes(), b"hello")
        self.sad("oni", "seal-chunk", *target)
        sealed = self.sad("oni", "append-chunk", *target, "--offset", "5", "--data", "!", success=False)
        self.assertEqual(sealed["header"]["status"], 20010)
        self.assertNotIn("offset", sealed)
        self.sad("oni", "remove-chunk", *target)
        missing = self.sad("oni", "query-chunk", *target, success=False)
        self.assertEqual(missing["header"]["status"], 20001)
        self.assertNotIn("name", missing["header"])
        self.assertIn(chunk_id, missing["header"]["message"])
        self.assertNotIn("size", missing)
        self.sdk(dev, "streams", "/db//t042/wal", create=False)
        self.sdk(dev, "streams", "/z")
        duplicate = self.sdk(dev, "streams", "/z", success=False)
        self.assertIn("open file failed (20007)", duplicate.stderr)
        invalid = self.sad(*route, "--path", "/z", "--partition-id",
                           str(groups[1]["id"]), success=False)
        self.assertEqual(invalid["header"]["status"], 20002)
        self.assertNotIn("file_info", invalid)
        opened = self.sad(*route, "--path", "/z", "--partition-id",
                          str(groups[2]["id"]))
        self.assertEqual(opened["file_info"]["file_id"],
                         struct.pack(">IIQ", dev["cluster_id"], pool["id"], 3 << 40 | 1).hex())
        parallel = self.call("pool", "create", "parallel", "--cluster", "dev", "--replicas", "1",
                             "--split-key", "/db/t042/")
        self.sdk(dev, "parallel", "/db/t042/wal", create=False, success=False)
        self.sdk(dev, "parallel", "/db/t042/wal")
        self.assertNotEqual(parallel["id"], pool["id"])
        self.assertEqual([p["id"] for p in parallel["partitions"]], [1, 2])
        same_path = self.sad("asura", "open", "--host", asura["endpoint"], "--cluster-id", str(dev["cluster_id"]),
                             "--pool-id", str(parallel["id"]), "--partition-id", "2", "--path", "/db/t042/wal")
        self.assertEqual(same_path["file_info"]["file_id"],
                         struct.pack(">IIQ", dev["cluster_id"], parallel["id"], 2 << 40 | 1).hex())
        self.assertEqual(len(self.call("pool", "list", "--cluster", "dev")["pools"]), 2)
        # Restarting just Asura reopens its local Raft groups under the same Yama instance.
        restarted = self.call("instance", "restart", "asura-1", "--cluster", "dev", "--confirm", "asura-1")
        self.assertEqual(restarted["cluster_id"], dev["cluster_id"])
        self.assertEqual(self.sad(*file_args)["file_info"]["file_id"], file_id)
        self.assertIn("file_id=" + file_id, self.sdk(restarted, "streams", "/db/t042/wal", create=False).stdout)
        next_file = self.sad(*route, "--path", "/next", "--partition-id", "2", "--create")
        self.assertEqual(next_file["file_info"]["file_id"],
                         struct.pack(">IIQ", dev["cluster_id"], pool["id"], 2 << 40 | 2).hex())
        self.assertEqual({p["id"] for p in restarted["pools"]}, {pool["id"], parallel["id"]})
        self.sdk(restarted, "parallel", "/db/t042/wal", create=False)
        script_id = next_file["file_info"]["file_id"] + struct.pack(">II", 0, 7 << 8).hex()
        script = subprocess.run(["bash", Path("scripts/test_oni.sh").resolve(), script_id, str(oni_id)],
                                cwd=self.root, env=dict(self.env, PCTL_CLUSTER="dev", PCTL_BIN=str(self.bin / "pctl"),
                                                        SAD=str(self.bin / "sad")),
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(script.returncode, 0, (script.stdout, script.stderr))
        payload = script.stdout.splitlines()[-1]
        self.assertTrue(payload.startswith("01234"))
        self.assertEqual(len(payload), 4101)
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

    def check_local_events(self, dev):
        target = self.call("daemon", "status")["otlp_endpoint"]
        config = dev["config"]
        env = Path(f"/proc/{dev['instances'][0]['pid']}/environ").read_bytes().split(b"\0")
        # Never print the process environment on assertion failure.
        for expected in (f"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT={target}", "OTEL_SERVICE_NAME=yama",
                         f"OTEL_RESOURCE_ATTRIBUTES=pain.deployment.id={config['deployment_id']},"
                         f"pain.cluster.id={config['cluster_id']},service.instance.id=yama-1"):
            self.assertTrue(expected.encode() in env, expected)
        peer = dev["instances"][1]["endpoint"]
        context = otlp.field(9, b"\x01" * 16) + otlp.field(10, b"\x02" * 8)
        otlp.send(target, otlp.batch(config, otlp.record(peer, extra=context)
                                    + otlp.record("127.0.0.1:1", kind="pain.member.online", node_id=48)))
        newest, first = self.member_events(2)
        self.assertEqual((newest["kind"], newest["level"]), ("pain.member.online", "success"))
        self.assertNotIn("instance", newest)  # Unmanaged member
        self.assertEqual((first["kind"], first["level"]), ("pain.member.offline", "warning"))
        self.assertEqual(first["object"], "asura:47")
        self.assertEqual(first["instance"], "asura-1")
        self.assertEqual(first["attributes"], {"role": "asura", "node_id": 47, "endpoint": peer})
        self.assertEqual((first["trace_id"], first["span_id"]), ("01" * 16, "02" * 8))
        self.assertEqual(first["time_ms"], 1234567890)
        self.assertGreater(first["received_ms"], first["time_ms"])
        self.assertNotIn("operation_id", first)
        self.assertEqual(self.get("/clusters/dev/events?source=yama&instance=asura-1")["events"], [first])
        return [newest, first]

    def test_full_lifecycle(self):
        url_file = os.environ.get("PCTL_TEST_LIFECYCLE_URL_FILE")
        if url_file:
            (self.root / "pctl.toml").write_text(f"[database]\nurl_file = {json.dumps(url_file)}\n")
        addr = self.start_console()
        self.assertEqual((self.root / "pctl.sqlite3").exists(), not url_file)
        self.assertEqual(self.get("/clusters")["clusters"], [])
        self.assertEqual(self.get("/version")["core"]["management_api"], 9)
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--tracing", "true")
        draft = self.get("/clusters/dev")
        self.assertEqual(draft["state"], "draft")
        self.assertTrue(draft["config"]["tracing"])
        edited = self.post("/clusters/dev/edit", {"tracing": False})
        self.assertFalse(edited["config"]["tracing"])
        self.assertEqual(edited["config"]["revision"], draft["config"]["revision"] + 1)
        self.assertEqual(self.call("cluster", "show", "dev")["config"], edited["config"])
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
        baseline = self.check_local_events(dev)
        self.assertFalse((Path(dev["directory"]) / "deployment.json").exists())
        path = "/clusters/dev/operations"
        page = self.get(path + "?limit=1")
        self.assertEqual(page, self.call("cluster", "operations", "dev", "--limit", "1"))
        self.assertEqual(page["operations"][0]["operation_id"], dev["deployment"]["operation_id"])
        older = self.get(path + "?cursor=" + page["next_cursor"])
        self.assertIsNone(older["next_cursor"])
        attempt = older["operations"][0]["operation_id"]
        failed = self.get(path + "/" + attempt)
        self.assertEqual(failed, self.call("cluster", "operation", "dev", attempt))
        self.assertEqual(failed["steps"][-1]["kind"], "checkPorts")
        self.assertEqual(failed["steps"][-1]["status"], "failed")
        self.assertEqual(failed["error_code"], "conflict")
        self.assertEqual(len(json.loads(targets.read_text())), 5)
        self.assertIn("内存数据", dev["instances"][-1]["stop_warning"])
        self.assertEqual(dev["instances"][-1]["stop_impact"],
                         {"kind": "stop_oni", "cluster": "dev", "instance": "oni-1"})
        self.assertIsNone(dev["instances"][1]["stop_warning"])
        self.assertIsNone(dev["instances"][1]["stop_impact"])
        self.assertEqual(dev["stop_impact"], {"kind": "stop_cluster", "cluster": "dev", "active": 5})
        pids = [i["pid"] for i in dev["instances"]]
        self.assertEqual([i["pid"] for i in self.deploy("dev")["instances"]], pids)
        self.check_registration_log(dev)
        self.call("cluster", "delete", "dev", "--confirm", "dev", error="conflict")
        self.call("cluster", "edit", "dev", "--asuras", "1", error="conflict")
        copy = self.call("cluster", "copy", "dev", "test")
        self.assertEqual(copy["state"], "draft")
        self.assertFalse({i["port"] for i in dev["instances"]} & {i["port"] for i in copy["instances"]})
        second = self.deploy("test")
        self.assertNotEqual(dev["endpoint"], second["endpoint"])
        self.assertEqual(dev["pools"], [])
        self.assertEqual(self.call("pool", "list", "--cluster", "dev")["pools"], [])
        missing = self.call("pool", "show", "default", "--cluster", "dev", error="not_found")
        self.assertEqual(missing["status"], 20001)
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
        self.assertEqual(other["id"], pool["id"])
        self.assertNotEqual(other["cluster_id"], pool["cluster_id"])
        self.assertNotEqual(other["partitions"][0]["group"], pool["partitions"][0]["group"])
        # Use the same exported endpoint that an SDK client on the LAN sees.
        demo = subprocess.run(["bash", Path("scripts/test_pain_demo.sh").resolve(),
                               "--pain_base_tracer_otlp_http_exporter_enable=false"],
                              cwd=self.root, env=dict(self.env, PCTL_CLUSTER="dev", PCTL_BIN=str(self.bin / "pctl")),
                              timeout=45, capture_output=True, text=True)
        self.assertEqual(demo.returncode, 0, (demo.stdout, demo.stderr))
        self.assertIn("PAIN_YAMA_ADDRESS: " + dev["endpoint"], demo.stdout)
        oni = next(i for i in dev["instances"] if i["role"] == "oni")
        self.assertIn("PAIN_ONI_ADDRESS: " + oni["endpoint"], demo.stdout)
        self.assertIn("opened default /hello.txt", demo.stdout)
        self.call("web", "stop")
        self.assertEqual(self.call("cluster", "show", "dev")["running"], 5)
        self.call("web", "start", "--listen", addr)
        self.assertEqual(len(self.get("/clusters")["clusters"]), 2)
        # Stop the actual leader for the path just created. Reopen through the
        # remaining majority after Yama has expired the stopped Asura instance's report.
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
        changes = self.member_events(len(baseline) + 2)
        self.assertEqual(changes[2:], baseline)
        self.assertEqual([(e["instance"], e["kind"]) for e in changes[:2]],
                         [(leader, "pain.member.online"), (leader, "pain.member.offline")])
        self.member_events(0, "test")
        self.assertTrue(self.call("instance", "logs", leader, "--cluster", "dev")["text"])
        warning = self.call("instance", "restart", "yama-1", "--cluster", "dev", error="confirmation_required")
        self.assertIn("Pool", warning["reason"])
        self.assertEqual(warning["impact"], {"kind": "stop_yama", "cluster": "dev", "instance": "yama-1"})
        fresh = self.call("instance", "restart", "yama-1", "--cluster", "dev", "--confirm", "yama-1")
        self.assertEqual(fresh["cluster_id"], dev["cluster_id"])
        self.assertTrue(fresh["initialized"])
        self.assertEqual([p["id"] for p in fresh["pools"]], [pool["id"]])
        self.assertTrue(fresh["pools"][0]["ready"])
        for before, after in zip(rejoined["instances"][1:], fresh["instances"][1:]):
            self.assertEqual(after["pid"], before["pid"])
            self.assertEqual(after["membership"]["node"], before["membership"]["node"])
            self.assertTrue(after["membership"]["online"])
            self.assertGreater(after["membership"]["last_heartbeat_ms"], before["membership"]["last_heartbeat_ms"])
            self.assertEqual(after["membership"]["replica_count"], before["membership"]["replica_count"])
        restored = self.call("pool", "show", "default", "--cluster", "dev")
        self.assertEqual([p["group"] for p in restored["partitions"]], [p["group"] for p in pool["partitions"]])
        self.sdk(fresh, "default", "/hello.txt", create=False)
        new_pool = self.call("pool", "create", "next", "--cluster", "dev", "--split-key", "/m")
        self.assertEqual(new_pool["id"], pool["id"] + 1)
        self.assertTrue(new_pool["ready"])
        self.sdk(fresh, "next", "/hello.txt", create=False, success=False)
        self.sdk(fresh, "next", "/hello.txt")
        # Restarting Yama and serving both successful and failed I/O stays quiet.
        self.assertEqual(self.member_events(len(changes)), changes)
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
        stopped = self.call("cluster", "stop", "dev", "--confirm", "dev")
        self.assertEqual(stopped["state"], "stopped")
        finish = self.get("/clusters/dev/events")["events"][0]
        self.assertEqual(finish["kind"], "finish")
        self.assertEqual(finish["operation_id"], stopped["deployment"]["operation_id"])
        self.assertNotIn("instance", finish)
        self.assertEqual(finish["object"], "dev")
        self.assertNotIn("step", finish["attributes"])
        self.check_diagnostics("dev")
        self.call("cluster", "delete", "dev", error="confirmation_required")
        self.call("cluster", "delete", "dev", "--confirm", "dev")
        self.assertFalse((self.root / "clusters" / "dev").exists())
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1")
        self.assertEqual(self.get("/clusters/dev/operations")["operations"], [])
        self.call("cluster", "operation", "dev", attempt, error="not_found")
        self.call("cluster", "operations", "dev", "--cursor", page["next_cursor"], error="invalid_argument")
        self.call("cluster", "delete", "dev", "--confirm", "dev")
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
        self.assertEqual(started["cluster_id"], second["cluster_id"])
        self.assertTrue(started["initialized"])
        self.assertTrue(all(i["membership"]["online"] for i in started["instances"][1:]))
        self.assertEqual([p["id"] for p in started["pools"]], [other["id"]])
        self.assertTrue(started["pools"][0]["ready"])

    def wait_for_snapshots(self, name):
        path = self.node_dir(name)
        for _ in range(100):
            files = list(path.glob("asura-*/data/*/snapshot/snapshot_*/__raft_snapshot_meta"))
            if len({f.relative_to(path).parts[0] for f in files}) == 3:
                return
            time.sleep(.5)
        self.fail("Expected a snapshot for each Asura before restart")


if __name__ == "__main__":
    unittest.main(verbosity=2)
