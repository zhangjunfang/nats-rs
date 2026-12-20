#!/usr/bin/env python3
"""Differential tests for S23 KV keys/history/watch through ordered consumers."""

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


def normalize_entries(entries: list[Any]) -> list[dict[str, Any]]:
    return [
        {
            "key": entry.key,
            "value": entry.value.decode() if isinstance(entry.value, bytes) else entry.value,
            "revision": entry.revision,
            "operation": entry.operation,
            "delta": entry.delta,
        }
        for entry in entries
    ]


async def collect_watch(watcher: Any) -> list[dict[str, Any]]:
    entries = []
    async for entry in watcher:
        if entry is None:
            break
        entries.append(entry)
    await watcher.stop()
    return normalize_entries(entries)


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-kv-watch.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-kv-watch-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-kv-watch-store"),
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
            for value in [b"v1", b"v2", b"v3"]:
                assert await kv.put("a", value) in (1, 2, 3)
            assert await kv.put("b", b"bee") == 4
            assert await kv.delete("b") is True

            events.append(["kv-keys", await asyncio.wait_for(kv.keys(), 5)])
            events.append(
                ["kv-history-a", normalize_entries(await asyncio.wait_for(kv.history("a"), 5))]
            )
            events.append(
                ["kv-history-b", normalize_entries(await asyncio.wait_for(kv.history("b"), 5))]
            )
            events.append(
                ["kv-watch-a", await asyncio.wait_for(collect_watch(await kv.watch("a")), 5)]
            )
            events.append(
                ["kv-watch-b", await asyncio.wait_for(collect_watch(await kv.watch("b")), 5)]
            )
            events.append(
                [
                    "kv-watchall",
                    await asyncio.wait_for(collect_watch(await kv.watchall()), 5),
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-kv-watch-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S23-jetstream-kv-watch: {len(reference_events)} normalized events")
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
                "scenario": "S23-jetstream-kv-watch",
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
    print(f"JetStream KV watch/history differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
