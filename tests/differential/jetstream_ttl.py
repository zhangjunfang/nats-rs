#!/usr/bin/env python3
"""Differential tests for S24 JetStream stream max_age TTL expiry."""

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
        "consumer_count": state.get("consumer_count"),
        "num_subjects": state.get("num_subjects", 0),
        "num_deleted": state.get("num_deleted", 0),
        "bytes_nonzero": bool(state.get("bytes", 0)),
        "first_ts_present": state.get("first_ts") != "0001-01-01T00:00:00Z",
        "last_ts_present": state.get("last_ts") != "0001-01-01T00:00:00Z",
    }


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-ttl.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-ttl-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-ttl-store"),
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

            created = await request(
                "$JS.API.STREAM.CREATE.TTL",
                {
                    "name": "TTL", "subjects": ["ttl.*"], "storage": "memory",
                    "max_age": 600_000_000,
                },
            )
            config = created["config"]
            events.append(
                [
                    "ttl-create-config",
                    {
                        "name": config.get("name"),
                        "subjects": config.get("subjects"),
                        "storage": config.get("storage"),
                        "max_age": config.get("max_age"),
                        "duplicate_window": config.get("duplicate_window"),
                        "allow_msg_ttl": config.get("allow_msg_ttl"),
                    },
                ]
            )
            for index in range(1, 4):
                ack = await request("ttl.a", str(index).encode())
                events.append([f"ttl-pub-{index}", ack])

            async def info(tag: str) -> None:
                raw = await request("$JS.API.STREAM.INFO.TTL", {})
                events.append([tag, normalize_state(raw)])

            await info("ttl-immediate-state")
            await asyncio.sleep(0.9)
            await info("ttl-expired-state")
            for seq in (1, 3):
                raw = await request("$JS.API.STREAM.MSG.GET.TTL", {"seq": seq})
                events.append(
                    [
                        f"ttl-get-expired-{seq}",
                        {"type": raw.get("type"), "error": raw.get("error")},
                    ]
                )
            ack = await request("ttl.a", b"4")
            events.append(["ttl-pub-4", ack])
            await info("ttl-after-publish-state")
            await asyncio.sleep(0.9)
            await info("ttl-after-second-expire-state")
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-ttl-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S24-jetstream-ttl: {len(reference_events)} normalized events")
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
                "scenario": "S24-jetstream-ttl",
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
    print(f"JetStream TTL differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
