#!/usr/bin/env python3
"""Differential tests for S20 JetStream Key/Value basic operations over a memory KV bucket."""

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
from nats.js.errors import KeyNotFoundError, KeyWrongLastSequenceError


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


def normalize_entry(entry: Any) -> dict[str, Any]:
    return {
        "bucket": entry.bucket,
        "key": entry.key,
        "value": entry.value.decode() if isinstance(entry.value, bytes) else entry.value,
        "revision": entry.revision,
        "delta": entry.delta,
        "created": entry.created,
        "operation": entry.operation,
    }


def normalize_error(error: Exception) -> dict[str, Any]:
    entry = getattr(error, "entry", None)
    return {
        "type": type(error).__name__,
        "operation": getattr(error, "op", None),
        "revision": getattr(entry, "revision", None),
        "description": getattr(error, "description", None),
    }


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-kv.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-kv-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-kv-store"),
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
                config=KeyValueConfig(bucket="CONFIG", storage="memory")
            )
            stream_info = await js.stream_info("KV_CONFIG")
            config = stream_info.config
            events.append(
                [
                    "kv-stream-config",
                    {
                        "name": config.name,
                        "subjects": config.subjects,
                        "allow_direct": config.allow_direct,
                        "allow_rollup_hdrs": config.allow_rollup_hdrs,
                        "allow_msg_ttl": config.allow_msg_ttl,
                        "deny_delete": config.deny_delete,
                        "discard": str(config.discard),
                        "duplicate_window": getattr(config.duplicate_window, "total_seconds", lambda: config.duplicate_window)(),
                        "max_msgs_per_subject": config.max_msgs_per_subject,
                        "storage": str(config.storage),
                        "metadata": config.metadata,
                    },
                ]
            )

            revision = await kv.put("db.host", b"localhost")
            events.append(["put-1-revision", revision])
            events.append(["get-1-entry", normalize_entry(await kv.get("db.host"))])
            revision = await kv.put("db.host", b"remote")
            events.append(["put-2-revision", revision])
            events.append(["get-2-entry", normalize_entry(await kv.get("db.host"))])
            events.append(["delete-result", await kv.delete("db.host")])
            try:
                await kv.get("db.host")
                events.append(["get-deleted-error", "unexpected-value"])
            except KeyNotFoundError as error:
                events.append(["get-deleted-error", normalize_error(error)])
            revision = await kv.create("db.host", b"new")
            events.append(["create-after-delete-revision", revision])
            events.append(["get-after-create-entry", normalize_entry(await kv.get("db.host"))])
            try:
                await kv.create("db.host", b"again")
                events.append(["create-existing-error", "unexpected-success"])
            except KeyWrongLastSequenceError as error:
                events.append(["create-existing-error", normalize_error(error)])
            try:
                await kv.update("db.host", b"stale", last=1)
                events.append(["update-stale-error", "unexpected-success"])
            except KeyWrongLastSequenceError as error:
                events.append(["update-stale-error", normalize_error(error)])
            revision = await kv.update("db.host", b"version5", last=4)
            events.append(["update-ok-revision", revision])
            events.append(["get-5-entry", normalize_entry(await kv.get("db.host"))])
            events.append(["purge-result", await kv.purge("db.host")])
            try:
                await kv.get("db.host")
                events.append(["get-purged-error", "unexpected-value"])
            except KeyNotFoundError as error:
                events.append(["get-purged-error", normalize_error(error)])

            info = await nc.request("$JS.API.STREAM.INFO.KV_CONFIG", b"{}", timeout=3)
            state = json.loads(info.data)["state"]
            events.append(
                [
                    "final-stream-state",
                    {
                        "messages": state.get("messages"),
                        "first_seq": state.get("first_seq"),
                        "last_seq": state.get("last_seq"),
                        "num_subjects": state.get("num_subjects", 0),
                        "num_deleted": state.get("num_deleted", 0),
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-kv-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S20-jetstream-kv: {len(reference_events)} normalized events")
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
                "scenario": "S20-jetstream-kv-basic",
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
    print(f"JetStream KV differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
