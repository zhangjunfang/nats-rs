#!/usr/bin/env python3
"""Differential tests for S26 STREAM.NAMES subject lookup and pagination."""

from __future__ import annotations

import argparse
import asyncio
import json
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


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-stream-names.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-names-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-names-store"),
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    events: list[Any] = []
    try:
        await wait_port(port, process)
        nc = await nats.connect(
            servers=[f"nats://127.0.0.1:{port}"],
            allow_reconnect=False,
            connect_timeout=3,
            max_reconnect_attempts=0,
        )
        try:
            js = nc.jetstream()
            for name, subjects in [
                ("ORDERS", ["orders.*"]),
                ("AUDIT", ["audit.*"]),
                ("EVENTS", ["events.>"]),
                ("MULTI", ["m.*", "multi.*"]),
            ]:
                await js.add_stream(name=name, subjects=subjects, storage="memory")

            async def names(tag: str, payload: dict[str, Any]) -> None:
                message = await nc.request(
                    "$JS.API.STREAM.NAMES", json.dumps(payload).encode(), timeout=3
                )
                events.append([tag, json.loads(message.data)])

            await names("stream-names-all", {})
            await names("stream-names-offset-1", {"offset": 1})
            await names("stream-names-offset-10", {"offset": 10})
            await names("stream-names-subject-orders", {"subject": "orders.new"})
            await names("stream-names-subject-orders-deep", {"subject": "orders.new.x"})
            await names("stream-names-subject-audit", {"subject": "audit.new"})
            await names("stream-names-subject-unknown", {"subject": "unknown.x"})
            await names("stream-names-subject-events-deep", {"subject": "events.a.b"})
            await names("stream-names-subject-m", {"subject": "m.x"})
            await names("stream-names-subject-multi", {"subject": "multi.a"})
            await names(
                "stream-names-subject-offset-0",
                {"subject": "orders.new", "offset": 0},
            )
            await names(
                "stream-names-subject-offset-1",
                {"subject": "orders.new", "offset": 1},
            )
            await names("stream-names-subject-wildcard", {"subject": "orders.*"})
            await names(
                "stream-names-subject-limit-error",
                {"subject": "orders.new", "limit": 1},
            )
            await nc.close()
        finally:
            try:
                await nc.close()
            except Exception:
                pass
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-names-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S26-jetstream-stream-names: {len(reference_events)} normalized events")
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
                "scenario": "S26-jetstream-stream-names-subject",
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
    print(f"JetStream STREAM.NAMES subject differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
