#!/usr/bin/env python3
"""Differential tests for S21 JetStream max limits, discard new, size limit and dedup."""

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


def normalize_state(raw: dict[str, Any]) -> dict[str, Any]:
    state = raw.get("state") or {}
    return {
        "messages": state.get("messages"),
        "first_seq": state.get("first_seq"),
        "last_seq": state.get("last_seq"),
        "num_subjects": state.get("num_subjects", 0),
        "num_deleted": state.get("num_deleted", 0),
        "bytes_nonzero": bool(state.get("bytes", 0)),
        "first_ts_present": state.get("first_ts") != "0001-01-01T00:00:00Z",
        "last_ts_present": state.get("last_ts") != "0001-01-01T00:00:00Z",
    }


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-limits.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-limits-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-limits-store"),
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

            async def publish(subject: str, payload: bytes, headers: Any = None) -> None:
                message = await nc.request(subject, payload, timeout=3, headers=headers)
                events.append([f"{subject}-{payload.decode(errors='replace')}", json.loads(message.data)])

            async def show_state(tag: str, stream: str) -> None:
                message = await nc.request(
                    f"$JS.API.STREAM.INFO.{stream}", b"{}", timeout=3
                )
                events.append([tag, normalize_state(json.loads(message.data))])

            await js.add_stream(name="LIMITS", subjects=["lim.*"], storage="memory", max_msgs=3)
            for index in range(1, 6):
                await publish("lim.a", str(index).encode())
            await show_state("limits-state", "LIMITS")

            await js.add_stream(
                name="DISCARDNEW", subjects=["dn.*"], storage="memory", max_msgs=3,
                discard="new",
            )
            for index in range(1, 6):
                await publish("dn.a", str(index).encode())
            await show_state("discardnew-state", "DISCARDNEW")

            await js.add_stream(
                name="SIZE", subjects=["sz.*"], storage="memory", max_msg_size=5
            )
            await publish("sz.a", b"12345")
            await publish("sz.b", b"123456")
            await publish("sz.c", b"")
            await show_state("size-state", "SIZE")

            await js.add_stream(name="DEDUP", subjects=["dd.*"], storage="memory")
            id1 = {"Nats-Msg-Id": "id1"}
            id2 = {"Nats-Msg-Id": "id2"}
            await publish("dd.a", b"one", id1)
            await publish("dd.a", b"two", id1)
            await publish("dd.a", b"three", id2)
            await publish("dd.a", b"four", id1)
            await show_state("dedup-state", "DEDUP")
            message = await nc.request(
                "$JS.API.STREAM.MSG.GET.DEDUP", b'{"seq":1}', timeout=3
            )
            body = json.loads(message.data)
            events.append(
                [
                    "dedup-get-seq1",
                    {
                        "subject": body["message"]["subject"],
                        "seq": body["message"]["seq"],
                        "data": body["message"]["data"],
                    },
                ]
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-limits-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S21-jetstream-limits: {len(reference_events)} normalized events")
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
                "scenario": "S21-jetstream-limits-dedup",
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
    print(f"JetStream limits/dedup differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
