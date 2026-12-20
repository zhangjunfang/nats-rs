#!/usr/bin/env python3
"""Differential tests for S27 stream state bytes formula and max_bytes retention."""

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
        "bytes": state.get("bytes"),
        "first_seq": state.get("first_seq"),
        "last_seq": state.get("last_seq"),
        "num_subjects": state.get("num_subjects", 0),
        "num_deleted": state.get("num_deleted", 0),
    }


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-max-bytes.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-max-bytes-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-max-bytes-store"),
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

            async def create(name: str, subjects: list[str], **extra: Any) -> None:
                await request(
                    f"$JS.API.STREAM.CREATE.{name}",
                    {"name": name, "subjects": subjects, "storage": "memory", **extra},
                )

            async def publish(tag: str, subject: str, payload: bytes, headers: Any = None) -> None:
                message = await nc.request(subject, payload, timeout=3, headers=headers)
                events.append([tag, json.loads(message.data)])

            async def state(tag: str, stream: str) -> None:
                raw = await request(f"$JS.API.STREAM.INFO.{stream}", {})
                events.append([tag, normalize_state(raw)])

            await create("BYTES", ["bytes.*"])
            await publish("bytes-pub-1", "bytes.a", b"hello")
            await state("bytes-state-1", "BYTES")
            await publish("bytes-pub-2", "bytes.a", b"hello", {"X": "y"})
            await state("bytes-state-2", "BYTES")
            await publish("bytes-pub-3", "bytes.longer", b"hello")
            await state("bytes-state-3", "BYTES")

            await create("LIMITOLD", ["mb.*"], max_bytes=50)
            for index in range(1, 5):
                await publish(f"limitold-pub-{index}", "mb.a", f"hello{index}".encode())
                await state(f"limitold-state-{index}", "LIMITOLD")

            await create("TOOBIG", ["tb.*"], max_bytes=10)
            await publish("toobig-pub", "tb.a", b"hello")
            await state("toobig-state", "TOOBIG")

            await create("DISCARDNEW", ["dn.*"], max_bytes=50, discard="new")
            for index in range(1, 4):
                await publish(
                    f"discardnew-pub-{index}", "dn.a", f"hello{index}".encode()
                )
            await state("discardnew-state", "DISCARDNEW")

            await create("DNTOOBIG", ["dt.*"], max_bytes=10, discard="new")
            await publish("dntoobig-pub", "dt.a", b"hello")
            await state("dntoobig-state", "DNTOOBIG")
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-max-bytes-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S27-jetstream-max-bytes: {len(reference_events)} normalized events")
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
                "scenario": "S27-jetstream-max-bytes",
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
    print(f"JetStream max_bytes differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
