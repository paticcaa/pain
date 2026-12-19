"""Opt-in test from a second network namespace, without publishing host ports."""
import ipaddress
import json
import subprocess
import tempfile
import unittest
import urllib.parse
import urllib.request
import uuid
from pathlib import Path


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=120).strip()


def readonly_files():
    # Run the installed distribution on the CI distro. Mount only the six
    # release files and compiler runtime libraries needed by the debug build.
    files = {f"/opt/pain/{name}": Path("output/bin", name).resolve(strict=True)
             for name in ("asura", "deva", "manusya", "sad", "pain-core.json", "pctl")}
    for name in ("asura", "deva", "manusya", "sad", "pctl"):
        libs = subprocess.check_output(["ldd", files[f"/opt/pain/{name}"]], text=True)
        for line in libs.splitlines():
            parts = line.split()
            if len(parts) >= 3 and parts[0].startswith(("libasan.", "libgcc_s.", "libstdc++.")):
                files["/opt/runtime/" + parts[0]] = Path(parts[2]).resolve(strict=True)
    mounts = []
    for target, source in files.items():
        mounts.extend(["--mount", f"type=bind,src={source},dst={target},readonly"])
    return mounts


class PrivateNetwork(unittest.TestCase):
    def test_private_network(self):
        network = "pctl-test-" + uuid.uuid4().hex
        docker("network", "create", network)
        self.addCleanup(docker, "network", "rm", network)
        container = docker("run", "--rm", "-d", "--network", network, "--user", "65534:65534",
                           "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                           "-e", "PCTL_HOME=/tmp/pain", "-e", "LD_LIBRARY_PATH=/opt/runtime",
                           *readonly_files(), "ubuntu:24.04", "sleep", "300")
        self.addCleanup(docker, "stop", "--timeout", "2", container)

        def pctl(*args):
            return json.loads(docker("exec", container, "/opt/pain/pctl", "--json", *args))["data"]

        info = pctl("web", "start")
        self.addCleanup(pctl, "web", "stop")
        url = info["url"]
        host = urllib.parse.urlsplit(url).hostname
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
        draft = request("", {"name": "dev"})
        self.assertEqual(draft["host"], host)
        deployed = request("/dev/deploy", {})
        self.addCleanup(pctl, "cluster", "stop", "dev", "--confirm", "dev")
        self.assertEqual(deployed["running"], 5)
        self.assertEqual(request("/dev")["state"], "running")
        self.assertEqual(deployed["endpoint"].split(":")[0], host)
        self.assertTrue(deployed["initialized"])
        self.assertEqual(deployed["pools"], [])
        pool = pctl("pool", "create", "default", "--cluster", "dev")
        self.assertTrue(pool["ready"])
        with tempfile.TemporaryDirectory() as tmp:
            client = subprocess.run([Path("bazel-bin/src/examples/pain_demo/pain_demo").resolve(),
                                     "--pain_demo_filesystem", deployed["endpoint"],
                                     "--base_tracer_otlp_http_exporter_enable=false"],
                                    cwd=tmp, timeout=45, text=True, capture_output=True)
            self.assertEqual(client.returncode, 0, (client.stdout, client.stderr))
            self.assertIn("opened default /hello.txt", client.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
