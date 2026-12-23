"""Exercise three pctl machines and a host SDK without publishing host ports."""
import ipaddress
import json
import os
import subprocess
import tempfile
import unittest
import urllib.parse
import urllib.request
import uuid
from pathlib import Path


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=120).strip()


def readonly_files(agent):
    # Rely on the image's runtime libraries so a debug build fails here too.
    files = ["pctl"] if agent else ["yama", "asura", "oni", "sad", "pain-core.json", "pctl"]
    mounts = []
    for name in files:
        source = Path("output/bin", name).resolve(strict=True)
        mounts.extend(["--mount", f"type=bind,src={source},dst=/opt/pain/{name},readonly"])
    return mounts


class PrivateNetwork(unittest.TestCase):
    def test_private_network(self):
        network = "pctl-test-" + uuid.uuid4().hex
        docker("network", "create", network)
        self.addCleanup(docker, "network", "rm", network)

        def machine(agent=False):
            container = docker("run", "--rm", "-d", "--network", network, "--user", "65534:65534",
                               "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                               "-e", "PCTL_HOME=/tmp/pain",
                               *readonly_files(agent), "ubuntu:24.04", "sleep", "300")
            self.addCleanup(docker, "stop", "--timeout", "2", container)

            def pctl(*args):
                return json.loads(docker("exec", container, "/opt/pain/pctl", "--json", *args))["data"]

            return pctl

        def remote_machine():
            worker = machine(agent=True)
            self.assertIsNone(worker("version")["core"])
            addr = urllib.parse.urlsplit(worker("daemon", "start", "--manager-id", manager_id)["url"])
            self.addCleanup(worker, "daemon", "stop")
            return {"host": addr.hostname, "pctl_port": addr.port}

        pctl = machine()
        manager_id = pctl("daemon", "start")["manager_id"]
        self.addCleanup(pctl, "daemon", "stop")
        remote, extra = remote_machine(), remote_machine()
        pctl("daemon", "stop")
        hosts = [extra, remote]
        options = [arg for m in hosts for arg in ("--machine", f'{m["host"]}:{m["pctl_port"]}')]
        prepared = pctl("machine", "prepare", *options)
        self.assertEqual(prepared["machines"], [dict(m, ready=True) for m in hosts])
        self.assertEqual(pctl("daemon", "status")["manager_id"], manager_id)
        self.assertFalse(pctl("web", "status")["running"])
        info = pctl("web", "start")
        self.addCleanup(pctl, "web", "stop")
        url = info["url"]
        manager = urllib.parse.urlsplit(url)
        host = manager.hostname
        self.assertTrue(ipaddress.ip_address(host).is_private)
        self.assertFalse(ipaddress.ip_address(host).is_loopback)
        self.assertFalse(info["authentication"])
        direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        def request(path, body=None):
            req = urllib.request.Request(url + "/api/v1/clusters" + path,
                                         data=None if body is None else json.dumps(body).encode(),
                                         headers={"Origin": url, "Content-Type": "application/json", "X-Pctl": "1"})
            with direct.open(req, timeout=120) as response:
                payload = json.load(response)
                self.assertTrue(payload["ok"], payload)
                return payload["data"]

        self.assertEqual(request("")["clusters"], [])
        machines = [{"host": host}, remote]
        draft = request("", {"name": "dev", "machines": machines,
                             "placements": {"asura-3": remote["host"], "oni-1": remote["host"]},
                             "template_flags": {"asura": {"pain_asura_log_level": "warn"}}})
        self.assertEqual(draft["config"]["machines"][0]["host"], host)
        self.assertEqual(len({host, remote["host"], extra["host"]}), 3)
        deployed = request("/dev/deploy", {})
        self.addCleanup(pctl, "cluster", "stop", "dev", "--confirm", "dev")
        self.assertEqual(deployed["running"], 5)
        self.assertEqual(request("/dev")["state"], "running")
        self.assertEqual(deployed["endpoint"].split(":")[0], host)
        self.assertTrue(deployed["initialized"])
        self.assertEqual(deployed["pools"], [])
        self.assertEqual(deployed["instances"][-1]["endpoint"].split(":")[0], remote["host"])
        path = "/dev/instances/asura-3/flags"
        original = request(path)
        changed = request(path, {"name": "pain_asura_log_level", "value": "info", "expected": "warn",
                                 "pid": original["pid"], "persist": True})
        level = next(f for f in changed["flags"] if f["name"] == "pain_asura_log_level")
        self.assertEqual((level["value"], level["startup"], level["role_value"]), ("info", "info", "warn"))
        pool = pctl("pool", "create", "default", "--cluster", "dev")
        self.assertTrue(pool["ready"])
        self.assertTrue(any(p.startswith(remote["host"] + ":") for p in pool["partitions"][0]["peers"]))
        expanded = request("/dev/scale", {"asuras": 4, "onis": 2, "machines": machines + [extra],
                                          "placements": {"asura-4": extra["host"], "oni-2": extra["host"]}})
        self.assertEqual(expanded["running"], 7)
        self.assertEqual(expanded["cluster_id"], deployed["cluster_id"])
        self.assertEqual(expanded["pools"][0]["id"], pool["id"])
        current = {i["id"]: i for i in expanded["instances"]}
        self.assertIn("--pain_asura_log_level=info", current["asura-3"]["args"])
        self.assertIn("--pain_asura_log_level=warn", current["asura-4"]["args"])
        for name in ["asura-4", "oni-2"]:
            self.assertTrue(current[name]["endpoint"].startswith(extra["host"] + ":"))
            self.assertTrue(current[name]["membership"]["online"])
        for old in deployed["instances"]:
            self.assertEqual(current[old["id"]]["pid"], old["pid"])
        with tempfile.TemporaryDirectory() as tmp:
            client = subprocess.run([Path(os.environ["PAIN_DEMO"]),
                                     "--pain_demo_filesystem", deployed["endpoint"],
                                     "--pain_base_tracer_otlp_http_exporter_enable=false"],
                                    cwd=tmp, timeout=45, text=True, capture_output=True)
            self.assertEqual(client.returncode, 0, (client.stdout, client.stderr))
            self.assertIn("opened default /hello.txt", client.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
