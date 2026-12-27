"""Exercise pctl machines and a host SDK without publishing host ports."""
import ipaddress
import json
import os
import subprocess
import tempfile
import time
import unittest
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=120).strip()


def readonly_files(agent):
    # Rely on the image's runtime libraries so a debug build fails here too.
    files = ["pctl-daemon"]
    if not agent:
        files.extend(["yama", "asura", "oni", "sad", "pain-core.json", "pctl", "rinne"])
    mounts = []
    for name in files:
        source = Path("output/bin", name).resolve(strict=True)
        mounts.extend(["--mount", f"type=bind,src={source},dst=/opt/pain/{name},readonly"])
    return mounts


class PrivateNetwork(unittest.TestCase):
    def test_daemons_compete_across_accounts(self):
        # These accounts have separate passwd homes and share one real kernel
        # socket namespace. No loopback fixture or host ports are involved.
        container = docker("run", "--rm", "-d", "--network", "none", "--user", "1000:1000",
                           "--tmpfs", "/nonexistent:mode=0700,uid=65534,gid=65534",
                           "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                           *readonly_files(True), "ubuntu:24.04", "sleep", "120")
        self.addCleanup(docker, "stop", "--timeout", "2", container)

        def daemon(user, *args):
            result = subprocess.run(["docker", "exec", "--user", f"{user}:{user}", container,
                                     "/opt/pain/pctl-daemon", "--json", "--home", f"/tmp/{user}", *args],
                                    capture_output=True, text=True, timeout=30)
            response = json.loads(result.stdout)
            self.assertEqual(result.returncode == 0, response["ok"], response)
            return response

        options = {1000: ["--listen", "127.0.0.1:8881"],
                   65534: ["--listen", "127.0.0.1:8882", "--manager-id", str(uuid.uuid4())]}
        with ThreadPoolExecutor(max_workers=2) as pool:
            starts = list(pool.map(lambda uid: daemon(uid, "start", *options[uid]), options))
        winner, = [uid for uid, response in zip(options, starts) if response["ok"]]
        loser, = [uid for uid in options if uid != winner]
        original = daemon(winner, "status")["data"]
        self.assertTrue(original["healthy"])
        conflict = daemon(loser, "start", *options[loser])["error"]
        self.assertEqual(conflict["code"], "conflict")
        self.assertIn("@pain.pctl.daemon", conflict["message"])
        self.assertEqual(daemon(loser, "status")["data"], {"running": False})
        self.assertEqual(daemon(winner, "status")["data"]["pid"], original["pid"])
        # A crash releases the runtime lock, without transferring either account's registration.
        docker("exec", "--user", f"{winner}:{winner}", container, "sh", "-c", 'kill -KILL "$1"',
               "stop-test-daemon", str(original["pid"]))
        self.assertTrue(daemon(loser, "start", *options[loser])["data"]["healthy"])
        self.assertFalse(daemon(winner, "start")["ok"])
        self.assertTrue(daemon(loser, "stop")["ok"])
        self.assertEqual(daemon(winner, "start")["data"]["machine_id"], original["machine_id"])

    def test_private_network(self):
        network = "pctl-test-" + uuid.uuid4().hex
        docker("network", "create", network)
        self.addCleanup(docker, "network", "rm", network)

        def machine(agent=False):
            container = docker("run", "--rm", "-d", "--network", network, "--user", "1000:1000",
                               "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                               "-e", "PCTL_HOME=/tmp/pain",
                               *readonly_files(agent), "ubuntu:24.04", "sleep", "300")
            self.addCleanup(docker, "stop", "--timeout", "2", container)

            if agent:
                self.assertEqual(docker("exec", container, "ls", "-1", "/opt/pain"), "pctl-daemon")
            binary = "/opt/pain/pctl-daemon" if agent else "/opt/pain/pctl"

            def pctl(*args):
                return json.loads(docker("exec", container, binary, "--json", *args))["data"]

            return pctl

        def remote_machine():
            worker = machine(agent=True)
            info = worker("start", "--manager-id", manager_id)
            addr = urllib.parse.urlsplit(info["url"])
            self.addCleanup(worker, "stop")
            return {"host": addr.hostname, "pctl_port": addr.port}, info["machine_id"]

        pctl = machine()
        manager_id = pctl("daemon", "start")["manager_id"]
        self.addCleanup(pctl, "daemon", "stop")
        remote, remote_id = remote_machine()
        extra, extra_id = remote_machine()
        pctl("daemon", "stop")
        hosts = [extra, remote]
        options = [arg for m in hosts for arg in ("--machine", f'{m["host"]}:{m["pctl_port"]}')]
        prepared = pctl("machine", "prepare", *options)
        self.assertEqual(prepared["machines"], [dict(extra, ready=True, machine_id=extra_id),
                                                 dict(remote, ready=True, machine_id=remote_id)])
        self.assertEqual(pctl("daemon", "status")["manager_id"], manager_id)
        self.assertFalse(pctl("daemon", "status")["running"])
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
        # Neither client needs a daemon on the management host to run a remote cluster.
        request("", {"name": "remote", "machines": hosts, "asuras": 1})
        self.assertEqual(request("/remote/deploy", {})["running"], 3)
        # Rinne pulls from the remote Yama's daemon even with no local daemon.
        def member_events(count):
            for _ in range(60):
                events = request("/remote/events?source=yama")["events"]
                if len(events) >= count:
                    return [(e["instance"], e["kind"]) for e in reversed(events)]
                time.sleep(.2)
            self.fail(f"Missing remote heartbeat events: {events}")

        pctl("instance", "stop", "asura-1", "--cluster", "remote", "--confirm", "asura-1")
        lost = [("asura-1", "pain.member.offline")]
        self.assertEqual(member_events(1), lost)
        pctl("instance", "start", "asura-1", "--cluster", "remote")
        self.assertEqual(member_events(2), lost + [("asura-1", "pain.member.online")])
        # Poll both daemons over the bridge for a full sampling interval. Either
        # worker may have been idle before the first request.
        for _ in range(40):
            metrics = request("/remote/metrics")
            self.assertEqual(set(metrics), {extra_id, remote_id})
            if all(m and m["rx"] and m["tx"] for m in metrics.values()):
                break
            time.sleep(.2)
        for sample in metrics.values():
            self.assertGreater(sample["rx"], 0)
            self.assertGreater(sample["tx"], 0)
        self.assertEqual(pctl("cluster", "stop", "remote", "--confirm", "remote")["active"], 0)
        request("/remote/delete", {"confirm": "remote"})
        self.assertFalse(pctl("daemon", "status")["running"])

        third, _ = remote_machine()
        machines = [{"host": host}, remote, third]
        draft = request("", {"name": "dev", "machines": machines, "yamas": 3,
                             "placements": {"asura-3": remote["host"], "oni-1": remote["host"]},
                             "template_flags": {"asura": {"pain_asura_log_level": "warn"}}})
        self.assertEqual(draft["config"]["machines"][0]["host"], host)
        self.assertEqual(len({host, remote["host"], third["host"], extra["host"]}), 4)
        deployed = request("/dev/deploy", {})
        self.addCleanup(pctl, "cluster", "stop", "dev", "--confirm", "dev")
        self.assertEqual(deployed["running"], 7)
        self.assertEqual(request("/dev")["state"], "running")
        peers = [i for i in deployed["instances"] if i["role"] == "yama"]
        self.assertEqual([i["endpoint"].split(":")[0] for i in peers], [m["host"] for m in machines])
        self.assertEqual(deployed["endpoint"], "list://" + ",".join(i["endpoint"] for i in peers))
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
        self.assertEqual(expanded["running"], 9)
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
        # The SDK on the host keeps the original discovery URI across elections.
        leader = next(i["id"] for i in peers if i["endpoint"] == expanded["yama_leader"])
        pctl("instance", "stop", leader, "--cluster", "dev", "--confirm", leader)
        for _ in range(60):
            recovered = request("/dev")
            if recovered["yama_leader"] and recovered["pools"][0]["ready"]:
                break
            time.sleep(.25)
        else:
            self.fail(f"Pool did not recover after stopping {leader}: {recovered}")
        self.assertNotEqual(recovered["yama_leader"], expanded["yama_leader"])
        with tempfile.TemporaryDirectory() as tmp:
            client = subprocess.run([Path(os.environ["PAIN_DEMO"]),
                                     "--pain_demo_filesystem", deployed["endpoint"],
                                     "--pain_base_tracer_otlp_http_exporter_enable=false"],
                                    cwd=tmp, timeout=45, text=True, capture_output=True)
            self.assertEqual(client.returncode, 0, (client.stdout, client.stderr))
            self.assertIn("opened default /hello.txt", client.stdout)

        logs = pctl("instance", "logs", "asura-3", "--cluster", "dev")
        self.assertEqual((logs["instance"], logs["file"]), ("asura-3", "asura.log"))
        self.assertEqual(pctl("cluster", "stop", "dev", "--confirm", "dev")["active"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
