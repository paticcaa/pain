"""Tiny OTLP/HTTP sender for the installed-package tests, independent of prost and the core."""

import http.client
import struct
from urllib.parse import urlsplit


def varint(value):
    out = bytearray()
    while value > 127:
        out.append(128 | (value & 127))
        value >>= 7
    out.append(value)
    return bytes(out)


def field(number, data):
    if isinstance(data, str):
        data = data.encode()
    return varint(number << 3 | 2) + varint(len(data)) + data


def attribute(number, name, value):
    encoded = b"\x18" + varint(value) if isinstance(value, int) else field(1, value)
    return field(number, field(1, name) + field(2, encoded))


def record(endpoint, kind="pain.member.offline", node_id=47, extra=b""):
    # The ordinary body must never be persisted or forwarded.
    return field(2, b"\x09" + struct.pack("<Q", 1234567890000000)
                 + field(5, field(1, "private log text")) + field(12, kind)
                 + attribute(6, "role", "asura") + attribute(6, "node_id", node_id)
                 + attribute(6, "endpoint", endpoint) + extra)


def batch(config, records, service="yama", instance="yama-1"):
    resource = {"service.name": service, "service.instance.id": instance,
                "pain.deployment.id": config["deployment_id"], "pain.cluster.id": str(config["cluster_id"]),
                "telemetry.sdk.language": "cpp"}
    attrs = b"".join(attribute(1, name, value) for name, value in resource.items())
    return field(1, field(1, attrs) + field(2, records))


def send(url, payload, status=200, rejected=0, **headers):
    target = urlsplit(url)
    conn = http.client.HTTPConnection(target.netloc, timeout=5)
    try:
        conn.request("POST", target.path, body=payload, headers={"Content-Type": "application/x-protobuf", **headers})
        response = conn.getresponse()
        data = response.read()
        assert response.status == status, (response.status, data)
        assert response.getheader("content-type") == "application/x-protobuf"
        if status != 200:
            assert data.startswith(b"\x08"), data  # google.rpc.Status.code
        elif rejected:
            # ExportLogsServiceResponse.partial_success.rejected_log_records
            assert data.startswith(b"\x0a") and data[2:].startswith(b"\x08" + varint(rejected) + b"\x12"), data
        else:
            assert not data, data
    finally:
        conn.close()
