#!/usr/bin/env python3
"""nats-py plus HTTP interop for v0.25 /accountz default single-account list and unknown account error."""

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
        payload: Any = json.loads(raw) if content_type.startswith("application/json") else raw
        return response.status, content_type, payload
    finally:
        client.close()


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-accountz-") as temp_dir:
        port = free_port()
        monitor_port = free_port()
        while monitor_port == port:
            monitor_port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-m", str(monitor_port),
                "-n", "interop-accountz",
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            await wait_port(monitor_port, process)
            nc = await nats.connect(
                servers=[f"nats://127.0.0.1:{port}"],
                allow_reconnect=False,
                connect_timeout=3,
                max_reconnect_attempts=0,
            )
            try:
                await nc.publish("accountz.check", b"ok")
                await nc.flush()
            finally:
                await nc.close()

            checks = []
            for path in ["/accountz", "/accountz?include_unused=true"]:
                status, content_type, payload = http_get(monitor_port, path)
                assert status == 200, (path, status, payload)
                assert content_type.startswith("application/json"), (path, content_type)
                assert isinstance(payload.get("server_id"), str) and payload["server_id"], payload
                assert isinstance(payload.get("now"), str) and payload["now"].endswith("Z"), payload
                normalized = dict(payload)
                normalized["server_id"] = "<id>"
                normalized["now"] = "<now>"
                normalized["accounts"] = sorted(normalized["accounts"])
                assert normalized == {
                    "server_id": "<id>",
                    "now": "<now>",
                    "system_account": "$SYS",
                    "accounts": ["$G", "$SYS"],
                }, (path, normalized)
                checks.append({"path": path, "status": status, "skeleton": normalized})
            status, content_type, raw = http_get(monitor_port, "/accountz?acc=BAD")
            assert status == 400, (status, raw)
            assert content_type.startswith("text/plain"), content_type
            assert raw == "Account BAD does not exist", raw
            checks.append(
                {
                    "path": "/accountz?acc=BAD",
                    "status": status,
                    "content_type": content_type,
                    "body": raw,
                }
            )
            return {
                "nats_py_version": importlib.metadata.version("nats-py"),
                "nats_py_connected_and_published": True,
                "checks": checks,
            }
        finally:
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
    print(f"nats-py accountz monitoring interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py accountz monitoring interop result: FAIL: {error}", file=sys.stderr)
        raise
