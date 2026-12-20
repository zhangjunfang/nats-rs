#!/usr/bin/env python3
"""Differential tests for S33 /connz?auth=1 authorized_user projection."""

from __future__ import annotations

import argparse
import asyncio
import http.client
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


def http_get(port: int, path: str) -> list[Any]:
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        client.request("GET", path)
        response = client.getresponse()
        raw = response.read().decode("utf-8", "replace")
        content_type = response.getheader("Content-Type", "")
        if response.status == 200:
            payload = json.loads(raw)
            names = {
                item.get("name"): item.get("authorized_user", "<absent>")
                for item in payload.get("connections", [])
            }
            normalized: Any = {
                "total": payload.get("total"),
                "num_connections": payload.get("num_connections"),
                "authorized": dict(sorted(names.items())),
            }
        else:
            normalized = raw
        return [response.status, content_type, normalized]
    finally:
        client.close()


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    monitor_port = free_port()
    while monitor_port == port:
        monitor_port = free_port()
    config = work_dir / f"{label}-connz-auth.conf"
    config.write_text(
        f'''host: "127.0.0.1"
port: {port}
http_port: {monitor_port}
server_name: "connz-auth-diff"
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
    log = (work_dir / f"{label}-connz-auth.log").open("wb")
    process = subprocess.Popen([str(binary), "-c", str(config)], stdout=log, stderr=subprocess.STDOUT)
    clients = []
    events: list[Any] = []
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
        for path in [
            "/connz?auth=1",
            "/connz?auth=true",
            "/connz",
            "/connz?auth=0",
            "/connz?auth=maybe",
        ]:
            events.append([path, http_get(monitor_port, path)])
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
    return events


async def async_main() -> int:
    logging.getLogger("nats").setLevel(logging.CRITICAL)
    parser = argparse.ArgumentParser()
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args()
    reference = args.reference.resolve()
    candidate = args.candidate.resolve()
    for path in (reference, candidate):
        if not path.is_file():
            parser.error(f"server binary does not exist: {path}")
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-connz-auth-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S33-monitoring-connz-auth: {len(reference_events)} normalized events")
    else:
        print("[DIFF]", file=sys.stderr)
        for index in range(max(len(reference_events), len(candidate_events))):
            a = reference_events[index] if index < len(reference_events) else "<missing>"
            b = candidate_events[index] if index < len(candidate_events) else "<missing>"
            if a != b:
                print(f"  at {index}: reference={a!r}\n           candidate={b!r}", file=sys.stderr)
                break
    report = {
        "reference": str(reference),
        "candidate": str(candidate),
        "target_nats_server": "v2.15.4",
        "passed": equal,
        "scenarios": [
            {
                "scenario": "S33-monitoring-connz-auth",
                "equal": equal,
                "reference_events": len(reference_events),
                "candidate_events": len(candidate_events),
            }
        ],
        "reference_transcript": reference_events,
        "candidate_transcript": candidate_events,
    }
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        print(f"report: {args.report}")
    print(f"connz auth differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
