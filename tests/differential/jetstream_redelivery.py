#!/usr/bin/env python3
"""Differential tests for S15 JetStream pull NAK and ack_wait redelivery."""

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
from nats.js import api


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


def normalize_consumer(raw: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "error" in raw:
        result["error"] = raw["error"]
        return result
    for key in (
        "stream_name",
        "name",
        "config",
        "num_ack_pending",
        "num_redelivered",
        "num_waiting",
        "num_pending",
    ):
        result[key] = raw.get(key)
    for key in ("delivered", "ack_floor"):
        sequence = dict(raw.get(key) or {})
        sequence.pop("last_active", None)
        result[key] = sequence
    return result


def normalize_fetch(messages: list[Any]) -> list[dict[str, Any]]:
    result = []
    for message in messages:
        reply = message.reply or ""
        tokens = reply.split(".")
        result.append(
            {
                "subject": message.subject,
                "data": base64.b64encode(message.data).decode(),
                "reply_prefix": ".".join(tokens[:4]),
                "reply_tokens": len(tokens),
                "headers": message.headers,
            }
        )
    return result


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-redelivery.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-redelivery-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-redelivery-store"),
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
            await js.add_stream(name="ORDERS", subjects=["retry.*"], storage="memory")
            await js.publish("retry.a", b"one")
            sub = await js.pull_subscribe(
                "retry.*",
                durable="retry",
                stream="ORDERS",
                config=api.ConsumerConfig(ack_wait=0.2),
            )

            async def info(tag: str) -> None:
                message = await nc.request(
                    "$JS.API.CONSUMER.INFO.ORDERS.retry", b"{}", timeout=3
                )
                events.append([tag, normalize_consumer(json.loads(message.data))])

            async def fetch(tag: str) -> Any:
                messages = await sub.fetch(1, timeout=2)
                assert len(messages) == 1
                events.append([tag, normalize_fetch(messages)])
                return messages[0]

            await info("info-init")
            first = await fetch("fetch-1")
            await info("info-after-fetch-1")
            await first.nak()
            await asyncio.sleep(0.05)
            second = await fetch("fetch-2-after-nak")
            await info("info-after-fetch-2")
            await second.ack()
            await asyncio.sleep(0.05)
            await info("info-after-ack-2")
            await js.publish("retry.b", b"two")
            third = await fetch("fetch-3-new-message")
            await info("info-after-fetch-3")
            await asyncio.sleep(0.32)
            fourth = await fetch("fetch-4-after-ack-wait")
            await info("info-after-fetch-4")
            await fourth.ack()
            await asyncio.sleep(0.05)
            await info("info-after-ack-4")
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-redelivery-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S15-jetstream-redelivery: {len(reference_events)} normalized events")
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
                "scenario": "S15-jetstream-redelivery",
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
    print(f"JetStream redelivery differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
