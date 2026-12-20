#!/usr/bin/env python3
"""nats-py plus HTTP interop for v0.22 /healthz validation and JetStream health errors."""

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
        body = response.read().decode("utf-8", "replace")
        content_type = response.getheader("Content-Type", "")
        payload: Any = json.loads(body) if content_type.startswith("application/json") else body
        return response.status, content_type, payload
    finally:
        client.close()


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-healthz-") as temp_dir:
        port = free_port()
        monitor_port = free_port()
        while monitor_port == port:
            monitor_port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-m", str(monitor_port),
                "-n", "interop-healthz", "--jetstream",
                "--store_dir", str(Path(temp_dir) / "jetstream"),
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
                await nc.jetstream().add_stream(
                    name="ORD", subjects=["ord.*"], storage="memory"
                )
                await nc.close()
            finally:
                try:
                    await nc.close()
                except Exception:
                    pass

            checks: list[dict[str, Any]] = []

            def check(path: str, expected_status: int, expected_type: str, expected: Any) -> None:
                status, content_type, payload = http_get(monitor_port, path)
                assert status == expected_status, (path, status, payload)
                assert content_type.startswith(expected_type), (path, content_type)
                assert payload == expected, (path, payload)
                checks.append(
                    {
                        "path": path,
                        "status": status,
                        "content_type": content_type,
                        "body": payload,
                    }
                )

            check("/healthz", 200, "application/json", {"status": "ok"})
            check(
                "/healthz?js-enabled-only=maybe",
                400,
                "text/plain",
                "Error decoding boolean for 'js-enabled-only': "
                'strconv.ParseBool: parsing "maybe": invalid syntax',
            )
            check(
                "/healthz?details=maybe",
                400,
                "text/plain",
                'Error decoding boolean for \'details\': strconv.ParseBool: parsing "maybe": invalid syntax',
            )
            check(
                "/healthz?stream=X",
                400,
                "application/json",
                {
                    "status": "error",
                    "error": '"account" must not be empty when checking stream health',
                },
            )
            check(
                "/healthz?consumer=C&details=true",
                400,
                "application/json",
                {
                    "status": "error",
                    "errors": [
                        {
                            "type": "BAD_REQUEST",
                            "error": '"stream" must not be empty when checking consumer health',
                        }
                    ],
                },
            )
            check(
                "/healthz?account=BAD",
                404,
                "application/json",
                {
                    "status": "unavailable",
                    "error": 'JetStream account "BAD" not found',
                },
            )
            check(
                "/healthz?account=BAD&details=true",
                404,
                "application/json",
                {
                    "status": "error",
                    "errors": [
                        {
                            "type": "ACCOUNT",
                            "account": "BAD",
                            "error": 'JetStream account "BAD" not found',
                        }
                    ],
                },
            )
            check(
                "/healthz?account=$G&stream=ORD",
                404,
                "application/json",
                {
                    "status": "unavailable",
                    "error": 'JetStream stream "ORD" not found on account "$G"',
                },
            )
            check(
                "/healthz?account=$G&stream=ORD&details=true",
                404,
                "application/json",
                {
                    "status": "error",
                    "errors": [
                        {
                            "type": "STREAM",
                            "account": "$G",
                            "stream": "ORD",
                            "error": 'JetStream stream "ORD" not found on account "$G"',
                        }
                    ],
                },
            )
            check(
                "/healthz?account=$G&stream=missing&consumer=c&details=true",
                404,
                "application/json",
                {
                    "status": "error",
                    "errors": [
                        {
                            "type": "STREAM",
                            "account": "$G",
                            "stream": "missing",
                            "error": 'JetStream stream "missing" not found on account "$G"',
                        }
                    ],
                },
            )
            check("/healthz?account=$G", 200, "application/json", {"status": "ok"})
            return {
                "nats_py_version": importlib.metadata.version("nats-py"),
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
    print(f"nats-py monitoring /healthz interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(
            f"nats-py monitoring /healthz interop result: FAIL: {error}",
            file=sys.stderr,
        )
        raise
