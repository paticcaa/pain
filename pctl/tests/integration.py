"""Opt-in test of the installed release and real processes, on loopback only."""

import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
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

    def get(self, path):
        with urllib.request.urlopen(self.url + "/api/v1" + path, timeout=10) as response:
            return json.load(response)["data"]

    def deploy(self, name):
        print("Deploying", name, flush=True)
        result = self.call("cluster", "deploy", name)
        self.assertEqual(result["state"], "running")
        self.assertIn(result["leader"], [i["endpoint"] for i in result["instances"] if i["role"] == "deva"])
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
        for asset in Path("pctl/web/assets").iterdir():
            route = "/" if asset.name == "index.html" else "/" + asset.name
            with urllib.request.urlopen(self.url + route, timeout=10) as response:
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
    def test_custom_topology(self):
        self.call("cluster", "create", "dev", "--host", "127.0.0.1", "--devas", "1", "--manusyas", "2")
        dev = self.deploy("dev")
        self.assertEqual(dev["running"], 4)
        deva = dev["instances"][1]
        self.assertEqual(deva["endpoint"], dev["leader"])
        self.assertIn("多数派", deva["stop_warning"])
        self.call("instance", "stop", "deva-1", "--cluster", "dev", error="confirmation_required")
        self.call("instance", "stop", "manusya-1", "--cluster", "dev", "--confirm", "manusya-2",
                  error="confirmation_required")
        partial = self.call("instance", "stop", "manusya-1", "--cluster", "dev", "--confirm", "manusya-1")
        self.assertEqual(partial["running"], 3)
        self.assertEqual(partial["instances"][-1]["pid"], dev["instances"][-1]["pid"])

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
                ("/dev/instances/asura-1/unrecognized", {}, 400),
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
        self.assertEqual(self.get("/version")["core"]["management_api"], 1)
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
        self.assertIsNone(dev["instances"][1]["stop_warning"])
        pids = [i["pid"] for i in dev["instances"]]
        self.assertEqual([i["pid"] for i in self.deploy("dev")["instances"]], pids)
        asura_log = self.call("instance", "logs", "asura-1", "--cluster", "dev")["text"]
        self.assertEqual(asura_log.count("registered Deva"), 3, asura_log)
        self.assertNotIn("hget failed", asura_log)
        self.call("cluster", "delete", "dev", "--confirm", "dev", error="conflict")
        self.call("cluster", "edit", "dev", "--devas", "1", error="conflict")
        copy = self.call("cluster", "copy", "dev", "test")
        self.assertEqual(copy["state"], "draft")
        self.assertFalse({i["port"] for i in dev["instances"]} & {i["port"] for i in copy["instances"]})
        second = self.deploy("test")
        self.assertNotEqual(dev["endpoint"], second["endpoint"])
        # Use the same exported endpoint that an SDK client on the LAN sees.
        demo = subprocess.run(["bash", Path("scripts/test_pain_demo.sh").resolve(),
                               "--base_tracer_otlp_http_exporter_enable=false"],
                              cwd=self.root, env=dict(self.env, PCTL_CLUSTER="dev", PCTL_BIN=str(self.bin / "pctl")),
                              timeout=45, capture_output=True, text=True)
        self.assertEqual(demo.returncode, 0, (demo.stdout, demo.stderr))
        self.assertIn("PAIN_ASURA_ADDRESS: " + dev["endpoint"], demo.stdout)
        self.assertIn("open file:", demo.stdout)
        self.call("web", "stop")
        self.assertEqual(self.call("cluster", "show", "dev")["running"], 5)
        self.call("web", "start", "--listen", addr)
        self.assertEqual(len(self.get("/clusters")["clusters"]), 2)
        self.call("instance", "stop", "deva-2", "--cluster", "dev")
        self.assertEqual(self.get("/clusters/dev")["state"], "partial")
        warning = self.get("/clusters/dev")["instances"][3]["stop_warning"]
        self.assertIn("多数派", warning)
        error = self.call("instance", "stop", "deva-3", "--cluster", "dev", error="confirmation_required")
        self.assertEqual(warning, error["reason"])
        self.call("instance", "restart", "manusya-1", "--cluster", "dev", error="confirmation_required")
        self.call("instance", "start", "deva-2", "--cluster", "dev")
        self.assertTrue(self.call("instance", "logs", "deva-2", "--cluster", "dev")["text"])
        self.call("instance", "restart", "asura-1", "--cluster", "dev")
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
        self.call("cluster", "delete", "dev", error="confirmation_required")
        self.call("cluster", "delete", "dev", "--confirm", "dev")
        self.assertFalse((self.root / "clusters" / "dev").exists())
        self.assertEqual({t["labels"]["cluster"] for t in json.loads(targets.read_text())}, {"test"})
        self.assertEqual(self.get("/clusters/test")["running"], 5)
        # Exercise restart with a real Raft snapshot even if there have been
        # no SDK writes. Restarting sooner can bypass snapshot recovery.
        self.wait_for_snapshots("test")
        self.call("cluster", "stop", "test", "--confirm", "test")
        for path in (self.root / "clusters" / "test").glob("*/stdout.log"):
            self.assertNotIn("ERROR: AddressSanitizer", path.read_text(errors="replace"), path)
        # Only new deployments should depend on the currently installed core.
        self.env["PCTL_CORE_DIR"] = str(self.root / "uninstalled")
        self.assertIsNone(self.call("version")["core"])
        started = self.call("cluster", "start", "test")
        self.assertEqual(started["running"], 5)
        self.assertEqual(started["core"], second["core"])

    def wait_for_snapshots(self, name):
        path = self.root / "clusters" / name
        for _ in range(100):
            files = list(path.glob("deva-*/data/default/snapshot/snapshot_*/__raft_snapshot_meta"))
            if len({f.relative_to(path).parts[0] for f in files}) == 3:
                return
            time.sleep(.5)
        self.fail("Expected a snapshot for each Deva before restart")


if __name__ == "__main__":
    unittest.main(verbosity=2)
