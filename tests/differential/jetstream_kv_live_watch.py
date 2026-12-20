#!/usr/bin/env python3
"""Differential tests for S28 KV live watch updates after initial snapshot (including after idle)."""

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
from nats.js.api import KeyValueConfig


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


def normalize_entry(entry: Any) -> list[Any]:
    if entry is None:
        return ["<none-marker>"]
    return [
        entry.key,
        entry.value.decode() if isinstance(entry.value, bytes) else entry.value,
        entry.revision,
        entry.operation,
        entry.delta,
    ]


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-kv-live.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-kv-live-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-kv-live-store"),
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
            kv = await js.create_key_value(
                config=KeyValueConfig(bucket="CFG", storage="memory", history=3)
            )
            watcher = await asyncio.wait_for(kv.watchall(), 5)

            async def update(tag: str, watcher_obj: Any | None = None) -> None:
                current = watcher_obj or watcher
                entry = await asyncio.wait_for(current.updates(timeout=2), 3)
                events.append([tag, normalize_entry(entry)])

            await update("live-initial-none")
            assert await kv.put("a", b"v1") == 1
            await update("live-a-v1")
            assert await kv.put("a", b"v2") == 2
            await update("live-a-v2")
            assert await kv.delete("a") is True
            await update("live-del-a")
            assert await kv.put("b", b"bee") == 4
            await update("live-b-bee")
            assert await kv.put("a", b"v3") == 5
            await update("live-a-v3")
            await asyncio.sleep(6.0)
            assert await kv.put("a", b"v4") == 6
            await update("live-after-idle-a-v4")
            await watcher.stop()

            watcher_a = await asyncio.wait_for(kv.watch("a"), 5)
            await update("watch-a-initial", watcher_a)
            await update("watch-a-initial-none", watcher_a)
            assert await kv.delete("a") is True
            await update("watch-a-del", watcher_a)
            await watcher_a.stop()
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-kv-live-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S28-jetstream-kv-live-watch: {len(reference_events)} normalized events")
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
                "scenario": "S28-jetstream-kv-live-watch",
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
    print(f"JetStream KV live watch differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
