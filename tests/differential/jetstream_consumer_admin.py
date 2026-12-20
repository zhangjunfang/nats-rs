#!/usr/bin/env python3
"""Differential tests for S22 CONSUMER.LIST and CONSUMER.NAMES."""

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


def normalize_consumer(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "stream_name": item.get("stream_name"),
        "name": item.get("name"),
        "created": "<time>",
        "config": item.get("config"),
        "delivered": item.get("delivered"),
        "ack_floor": item.get("ack_floor"),
        "num_ack_pending": item.get("num_ack_pending"),
        "num_redelivered": item.get("num_redelivered"),
        "num_waiting": item.get("num_waiting"),
        "num_pending": item.get("num_pending"),
        "ts": "<time>",
    }


def normalize_response(raw: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "error" in raw:
        result["error"] = raw.get("error")
    for key in ("total", "offset", "limit"):
        result[key] = raw.get(key)
    consumers = raw.get("consumers", [])
    if raw.get("type", "").endswith("consumer_list_response"):
        result["consumers"] = [
            normalize_consumer(item) if isinstance(item, dict) else item
            for item in consumers
        ]
    else:
        result["consumers"] = consumers
    return result


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-consumer-admin.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-consumer-admin-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-consumer-admin-store"),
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

            await request(
                "$JS.API.STREAM.CREATE.ORDERS",
                {"name": "ORDERS", "subjects": ["orders.*"], "storage": "memory"},
            )
            for subject, payload in [
                ("orders.a", b"one"),
                ("orders.b", b"two"),
                ("orders.a", b"three"),
            ]:
                await request(subject, payload)
            for name, config in [
                (
                    "alpha",
                    {
                        "name": "alpha", "durable_name": "alpha", "filter_subject": "orders.*",
                        "ack_policy": "explicit", "deliver_policy": "all",
                    },
                ),
                (
                    "beta",
                    {
                        "name": "beta", "durable_name": "beta", "filter_subject": "orders.b",
                        "ack_policy": "explicit", "deliver_policy": "new",
                    },
                ),
                (
                    "zeta",
                    {
                        "name": "zeta", "durable_name": "zeta", "filter_subject": "orders.*",
                        "deliver_subject": "_INBOX.zeta", "ack_policy": "explicit",
                        "deliver_policy": "all",
                    },
                ),
            ]:
                await request(
                    f"$JS.API.CONSUMER.CREATE.ORDERS.{name}.{config['filter_subject']}",
                    {"stream_name": "ORDERS", "config": config},
                )

            for tag, subject, payload in [
                ("consumer-list", "$JS.API.CONSUMER.LIST.ORDERS", b"{}"),
                ("consumer-list-offset-1", "$JS.API.CONSUMER.LIST.ORDERS", b'{"offset":1}'),
                ("consumer-list-offset-10", "$JS.API.CONSUMER.LIST.ORDERS", b'{"offset":10}'),
                ("consumer-names", "$JS.API.CONSUMER.NAMES.ORDERS", b"{}"),
                ("consumer-names-offset-1", "$JS.API.CONSUMER.NAMES.ORDERS", b'{"offset":1}'),
                ("consumer-names-offset-10", "$JS.API.CONSUMER.NAMES.ORDERS", b'{"offset":10}'),
                ("consumer-list-missing", "$JS.API.CONSUMER.LIST.MISSING", b"{}"),
                ("consumer-names-missing", "$JS.API.CONSUMER.NAMES.MISSING", b"{}"),
            ]:
                raw = await request(subject, payload)
                events.append([tag, normalize_response(raw)])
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-consumer-admin-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S22-jetstream-consumer-admin: {len(reference_events)} normalized events")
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
                "scenario": "S22-jetstream-consumer-admin",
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
    print(f"JetStream consumer admin differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
