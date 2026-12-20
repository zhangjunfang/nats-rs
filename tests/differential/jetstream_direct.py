#!/usr/bin/env python3
"""Differential tests for S19 JetStream DIRECT.GET response headers and lookups."""

from __future__ import annotations

import argparse
import asyncio
import base64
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


def normalize_direct(message: Any) -> dict[str, Any]:
    headers = {}
    for key, value in (message.headers or {}).items():
        name = str(key).lower()
        if name == "nats-time-stamp":
            value = "<time>"
        headers[name] = value
    return {
        "data": base64.b64encode(message.data).decode(),
        "headers": headers,
    }


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-direct.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-direct-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-direct-store"),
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
            await js.add_stream(
                name="ORDERS",
                subjects=["orders.*"],
                storage="memory",
                allow_direct=True,
            )
            for subject, payload in [
                ("orders.a", b"one"),
                ("orders.b", b"two"),
                ("orders.a", b"three"),
                ("orders.b", b"four"),
            ]:
                await js.publish(subject, payload)

            async def show(tag: str, subject: str, payload: bytes = b"") -> None:
                message = await nc.request(subject, payload, timeout=3)
                events.append([tag, normalize_direct(message)])

            await show("direct-seq-1", "$JS.API.DIRECT.GET.ORDERS", b'{"seq":1}')
            await show("direct-seq-3", "$JS.API.DIRECT.GET.ORDERS", b'{"seq":3}')
            await show(
                "direct-last-by-subj-json",
                "$JS.API.DIRECT.GET.ORDERS",
                b'{"last_by_subj":"orders.a"}',
            )
            await show(
                "direct-next-by-subj-json",
                "$JS.API.DIRECT.GET.ORDERS",
                b'{"seq":1,"next_by_subj":"orders.b"}',
            )
            await show("direct-subject-path", "$JS.API.DIRECT.GET.ORDERS.orders.a")
            await show("direct-missing-seq-9", "$JS.API.DIRECT.GET.ORDERS", b'{"seq":9}')

            await js.add_stream(
                name="NODIRECT",
                subjects=["n.*"],
                storage="memory",
                allow_direct=False,
            )
            await js.publish("n.a", b"x")
            try:
                await show("direct-not-enabled", "$JS.API.DIRECT.GET.NODIRECT", b'{"seq":1}')
                events.append(["direct-not-enabled-error", "unexpected-response"])
            except nats.errors.NoRespondersError:
                events.append(["direct-not-enabled-error", "NoRespondersError"])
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-direct-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S19-jetstream-direct: {len(reference_events)} normalized events")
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
                "scenario": "S19-jetstream-direct",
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
    print(f"JetStream direct get differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
