#!/usr/bin/env python3
"""Differential tests for S29 /healthz query validation and JetStream health errors."""

from __future__ import annotations

import argparse
import asyncio
import http.client
import json
import os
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
        body = response.read().decode("utf-8", "replace")
        content_type = response.getheader("Content-Type", "")
        payload: Any = json.loads(body) if content_type.startswith("application/json") else body
        return [response.status, content_type, payload]
    finally:
        client.close()


async def run_case(binary: Path, work_dir: Path, label: str, js: bool) -> list[Any]:
    port = free_port()
    monitor_port = free_port()
    while monitor_port == port:
        monitor_port = free_port()
    log = (work_dir / f"{label}-{'js' if js else 'nojs'}-healthz-server.log").open("wb")
    args = [
        str(binary), "-a", "127.0.0.1", "-p", str(port), "-m", str(monitor_port),
        "-n", f"healthz-{label}-{'js' if js else 'nojs'}",
    ]
    if js:
        args += ["--jetstream", "--store_dir", str(work_dir / f"{label}-healthz-store")]
    process = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    events: list[Any] = []
    try:
        await wait_port(monitor_port, process)
        if js:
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
            finally:
                await nc.close()
        if js:
            paths = [
                "/healthz",
                "/healthz?js-enabled-only=true",
                "/healthz?js-server-only=true",
                "/healthz?js-meta-only=true",
                "/healthz?leaf-remotes-connected=true",
                "/healthz?operators-valid=true",
                "/healthz?details=true",
                "/healthz?stream=X",
                "/healthz?stream=X&details=true",
                "/healthz?consumer=C&details=true",
                "/healthz?account=$G&stream=missing",
                "/healthz?account=$G&stream=missing&details=true",
                "/healthz?account=$G&stream=ORD",
                "/healthz?account=$G&stream=ORD&details=true",
                "/healthz?account=BAD&stream=ORD",
                "/healthz?account=BAD&stream=ORD&details=true",
                "/healthz?account=BAD",
                "/healthz?account=BAD&details=true",
                "/healthz?account=$G",
                "/healthz?account=$G&stream=ORD&consumer=missing",
            ]
        else:
            paths = [
                "/healthz",
                "/healthz?details=1",
                "/healthz?js-enabled-only=maybe",
                "/healthz?details=maybe",
                "/healthz?js-enabled=1",
                "/healthz?js-server-only=1",
                "/healthz?stream=X",
                "/healthz?stream=X&details=true",
                "/healthz?consumer=C",
                "/healthz?consumer=C&details=true",
                "/healthz?account=$G&stream=missing",
                "/healthz?account=BAD&stream=missing",
                "/healthz?account=BAD&stream=missing&details=true",
                "/healthz?account=$G",
                "/healthz?account=BAD",
                "/healthz?account=BAD&details=true",
            ]
        for path in paths:
            events.append([f"{'js' if js else 'nojs'}:{path}", http_get(monitor_port, path)])
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=2)
        log.close()
    return events


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    events: list[Any] = []
    events += await run_case(binary, work_dir, label, False)
    events += await run_case(binary, work_dir, label, True)
    return events


async def async_main() -> int:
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-healthz-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S29-monitoring-healthz: {len(reference_events)} normalized events")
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
                "scenario": "S29-monitoring-healthz",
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
    print(f"/healthz differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
