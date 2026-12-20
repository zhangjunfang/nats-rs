#!/usr/bin/env python3
"""Differential tests for S18 JetStream purge options and next_by_subj lookup."""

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


def normalize_state(state: dict[str, Any]) -> dict[str, Any]:
    return {
        "messages": state.get("messages"),
        "first_seq": state.get("first_seq"),
        "last_seq": state.get("last_seq"),
        "consumer_count": state.get("consumer_count"),
        "num_subjects": state.get("num_subjects", 0),
        "num_deleted": state.get("num_deleted", 0),
        "bytes_nonzero": bool(state.get("bytes", 0)),
        "first_ts_present": state.get("first_ts") != "0001-01-01T00:00:00Z",
        "last_ts_present": state.get("last_ts") != "0001-01-01T00:00:00Z",
    }


def normalize_info(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": raw.get("type"),
        "state": normalize_state(raw.get("state") or {}),
    }


def normalize_msg(raw: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "message" in raw:
        result["message"] = {
            "subject": raw["message"].get("subject"),
            "seq": raw["message"].get("seq"),
            "data": raw["message"].get("data"),
            "time": "<time>",
        }
    if "error" in raw:
        result["error"] = raw["error"]
    return result


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-cleanup.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-cleanup-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-cleanup-store"),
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
            async def request(subject: str, payload: Any) -> dict[str, Any]:
                body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                message = await nc.request(subject, body, timeout=3)
                return json.loads(message.data)

            async def info(tag: str, stream: str) -> None:
                raw = await request(f"$JS.API.STREAM.INFO.{stream}", {})
                events.append([tag, normalize_info(raw)])

            await request(
                "$JS.API.STREAM.CREATE.ORDERS",
                {"name": "ORDERS", "subjects": ["orders.*"], "storage": "memory"},
            )
            for index, (subject, payload) in enumerate(
                [
                    ("orders.a", b"1"),
                    ("orders.b", b"2"),
                    ("orders.a", b"3"),
                    ("orders.b", b"4"),
                    ("orders.a", b"5"),
                ]
            ):
                ack = await request(subject, payload)
                assert ack["seq"] == index + 1

            purge = await request("$JS.API.STREAM.PURGE.ORDERS", {"seq": 2})
            events.append(["purge-seq-2", purge])
            await info("info-after-purge-seq-2", "ORDERS")
            purge = await request("$JS.API.STREAM.PURGE.ORDERS", {"filter": "orders.b"})
            events.append(["purge-filter-orders-b", purge])
            await info("info-after-purge-filter", "ORDERS")
            purge = await request("$JS.API.STREAM.PURGE.ORDERS", {"keep": 1})
            events.append(["purge-keep-1", purge])
            await info("info-after-purge-keep-1", "ORDERS")

            await request(
                "$JS.API.STREAM.CREATE.ORDERS2",
                {"name": "ORDERS2", "subjects": ["orders2.*"], "storage": "memory"},
            )
            for index, (subject, payload) in enumerate(
                [
                    ("orders2.a", b"1"),
                    ("orders2.b", b"2"),
                    ("orders2.a", b"3"),
                    ("orders2.b", b"4"),
                    ("orders2.a", b"5"),
                ]
            ):
                ack = await request(subject, payload)
                assert ack["seq"] == index + 1
            purge = await request(
                "$JS.API.STREAM.PURGE.ORDERS2",
                {"filter": "orders2.a", "keep": 1},
            )
            events.append(["purge-filter-keep", purge])
            await info("info-after-purge-filter-keep", "ORDERS2")

            await request(
                "$JS.API.STREAM.CREATE.LOOKUP",
                {"name": "LOOKUP", "subjects": ["lookup.*"], "storage": "memory"},
            )
            for subject, payload in [
                ("lookup.a", b"one"),
                ("lookup.b", b"two"),
                ("lookup.a", b"three"),
                ("lookup.b", b"four"),
            ]:
                await request(subject, payload)
            lookups = [
                ("next-seq-1-subj-b", {"seq": 1, "next_by_subj": "lookup.b"}),
                ("next-seq-2-subj-b", {"seq": 2, "next_by_subj": "lookup.b"}),
                ("next-seq-3-subj-b", {"seq": 3, "next_by_subj": "lookup.b"}),
                ("next-no-seq-subj-a", {"next_by_subj": "lookup.a"}),
                ("next-wildcard", {"seq": 1, "next_by_subj": "lookup.*"}),
                ("next-none", {"seq": 5, "next_by_subj": "lookup.b"}),
            ]
            for tag, payload in lookups:
                raw = await request("$JS.API.STREAM.MSG.GET.LOOKUP", payload)
                events.append([tag, normalize_msg(raw)])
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-cleanup-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S18-jetstream-cleanup: {len(reference_events)} normalized events")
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
                "scenario": "S18-jetstream-cleanup",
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
    print(f"JetStream cleanup differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
