#!/usr/bin/env python3
"""nats-py plus HTTP interop for v0.26 /connz?auth=1 authorized_user projection."""

from __future__ import annotations

import argparse
import asyncio
import http.client
import importlib.metadata
import json
import logging
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import nats


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


async def wait_port(port: int, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited early with {process.returncode}")
        try:
            probe = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            probe.close()
            await asyncio.sleep(0.05)
            return
        except OSError:
            await asyncio.sleep(0.04)
    raise RuntimeError("server did not become ready")


def http_get(port: int, path: str) -> tuple[int, str, Any]:
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        client.request("GET", path)
        response = client.getresponse()
        raw = response.read().decode("utf-8", "replace")
        content_type = response.getheader("Content-Type", "")
        payload: Any = json.loads(raw) if response.status == 200 else raw
        return response.status, content_type, payload
    finally:
        client.close()


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-connz-auth-") as temp_dir:
        work = Path(temp_dir)
        port = free_port()
        monitor_port = free_port()
        while monitor_port == port:
            monitor_port = free_port()
        config = work / "connz-auth.conf"
        config.write_text(
            f'''host: "127.0.0.1"
port: {port}
http_port: {monitor_port}
server_name: "interop-connz-auth"
authorization {{
  users: [
    {{ user: "guest", password: "guestpw" }}
    {{ user: "alice", password: "alicepw" }}
    {{ user: "bob", password: "bobpw" }}
  ]
}}
no_auth_user: "guest"
''',
            encoding="utf-8",
        )
        log = tempfile.TemporaryFile()
        process = subprocess.Popen([str(binary), "-c", str(config)], stdout=log, stderr=subprocess.STDOUT)
        clients = []
        try:
            await wait_port(monitor_port, process)
            for kwargs in [
                {"name": "noauth-guest"},
                {"name": "alice-client", "user": "alice", "password": "alicepw"},
                {"name": "bob-client", "user": "bob", "password": "bobpw"},
            ]:
                clients.append(
                    await nats.connect(
                        servers=[f"nats://127.0.0.1:{port}"],
                        allow_reconnect=False,
                        connect_timeout=2,
                        max_reconnect_attempts=0,
                        **kwargs,
                    )
                )
            await asyncio.sleep(0.2)
            expected_auth = {
                "noauth-guest": "guest",
                "alice-client": "alice",
                "bob-client": "bob",
            }
            checks = []
            for path, with_auth in [("/connz?auth=1", True), ("/connz?auth=true", True), ("/connz", False), ("/connz?auth=0", False)]:
                status, content_type, payload = http_get(monitor_port, path)
                assert status == 200, (path, status, payload)
                assert content_type.startswith("application/json"), (path, content_type)
                assert payload.get("total") == 3, (path, payload)
                got = {item.get("name"): item.get("authorized_user") for item in payload["connections"]}
                expected = expected_auth if with_auth else {
                    "noauth-guest": None,
                    "alice-client": None,
                    "bob-client": None,
                }
                assert got == expected, (path, got, expected)
                if not with_auth:
                    assert all(
                        "authorized_user" not in item for item in payload["connections"]
                    ), path
                checks.append({"path": path, "authorized": got})
            status, content_type, body = http_get(monitor_port, "/connz?auth=maybe")
            assert status == 400, (status, body)
            assert content_type.startswith("text/plain"), content_type
            assert body == (
                "Error decoding boolean for 'auth': strconv.ParseBool: "
                'parsing "maybe": invalid syntax'
            ), body
            checks.append({"path": "/connz?auth=maybe", "status": status, "body": body})
            return {
                "nats_py_version": importlib.metadata.version("nats-py"),
                "connected_clients": sorted(expected_auth),
                "checks": checks,
            }
        finally:
            for client in clients:
                try:
                    await client.close()
                except Exception:
                    pass
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
            log.close()


async def main() -> int:
    logging.getLogger("nats").setLevel(logging.CRITICAL)
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    summary = await exercise(binary)
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(json.dumps(summary, sort_keys=True))
    print(f"nats-py connz auth interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py connz auth interop result: FAIL: {error}", file=sys.stderr)
        raise
