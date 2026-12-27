"""Opt-in smoke test of the local Compose stack, using a unique project."""
import json
import os
import socket
import subprocess
import time
import unittest
import urllib.request

from integration import InstalledManager


class Monitoring(InstalledManager):
    def compose(self, *args):
        subprocess.run(["docker", "compose", "--project-name", f"pctl-test-{os.getpid()}",
                        "-f", "deploy/monitoring/compose.yml", *args],
                       check=True, timeout=240, env=self.env)

    def test_metrics_and_traces(self):
        for port in (4318, 16686, 9090):
            with socket.socket() as check:
                check.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                check.bind(("127.0.0.1", port))
        self.start_console("--monitoring")
        self.assertTrue(self.get("/version")["monitoring"])
        self.env["PCTL_MONITOR_HOST"] = "127.0.0.1"
        self.addCleanup(self.compose, "down", "--volumes")
        self.compose("up", "-d")
        self.wait_for("16686/api/v3/services", lambda body: "services" in body)
        self.call("cluster", "create", "dev", "--machine", "127.0.0.1", "--tracing", "true")
        cluster = self.deploy("dev")
        expected = {i["id"]: i["endpoint"] for i in cluster["instances"]}

        def all_scraped(body):
            return {t["labels"]["process"]: t["labels"]["instance"]
                    for t in body["data"]["activeTargets"]
                    if t["labels"]["cluster"] == "dev" and t["health"] == "up"} == expected

        self.wait_for("9090/api/v1/targets", all_scraped)
        self.wait_for("16686/api/v3/services", lambda body: {"sad", "yama"} <= set(body["services"]))

        expanded = self.call("cluster", "scale", "dev", "--asuras", "4", "--onis", "2")
        self.assertEqual(expanded["running"], 7)
        expected = {i["id"]: i["endpoint"] for i in expanded["instances"]}
        self.wait_for("9090/api/v1/targets", all_scraped)

        # Traces go to Jaeger while member events go to the local daemon.
        self.call("instance", "stop", "oni-1", "--cluster", "dev", "--confirm", "oni-1")
        self.member_events(1)
        self.call("instance", "start", "oni-1", "--cluster", "dev")
        recovered, _ = self.member_events(2)

        def has_heartbeat(body):
            return any(span["spanId"] == recovered["span_id"] and span["name"] == "Heartbeat"
                       for resource in body["result"]["resourceSpans"]
                       for scope in resource["scopeSpans"] for span in scope["spans"])

        self.wait_for(f"16686/api/v3/traces/{recovered['trace_id']}", has_heartbeat)
        machine = cluster["config"]["machines"][0]["machine_id"]
        self.assertIsNotNone(self.get("/clusters/dev/metrics")[machine]["cpu"])

    def wait_for(self, path, ready):
        last = None
        for _ in range(60):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{path}", timeout=3) as response:
                    last = json.load(response)
                if ready(last):
                    return
            except OSError as error:
                last = error
            time.sleep(1)
        self.compose("logs", "--tail", "25")
        self.fail(f"{path} did not become ready: {last}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
