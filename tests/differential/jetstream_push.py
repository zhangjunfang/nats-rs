#!/usr/bin/env python3
"""Differential tests for S16 JetStream push consumers and deliver_subject delivery."""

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


def normalize_consumer(raw: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "error" in raw:
        result["error"] = raw["error"]
        return result
    for key in (
        "stream_name",
        "name",
        "num_ack_pending",
        "num_redelivered",
        "num_waiting",
        "num_pending",
    ):
        result[key] = raw.get(key)
    config = dict(raw.get("config") or {})
    if "deliver_subject" in config:
        config["deliver_subject"] = "<deliver_subject>"
    result["config"] = config
    for key in ("delivered", "ack_floor"):
        sequence = dict(raw.get(key) or {})
        sequence.pop("last_active", None)
        result[key] = sequence
    return result


def normalize_fetched(messages: list[Any]) -> list[dict[str, Any]]:
    result = []
    for message in messages:
        tokens = (message.reply or "").split(".")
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
    log = (work_dir / f"{label}-jetstream-push.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-push-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-push-store"),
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
            await js.add_stream(name="ORDERS", subjects=["orders.*"], storage="memory")
            for subject, payload in [("orders.a", b"one"), ("orders.b", b"two")]:
                ack = await js.publish(subject, payload)
                assert ack.stream == "ORDERS"
            sub = await js.subscribe("orders.*", durable="pusher", stream="ORDERS")

            async def info(tag: str) -> None:
                message = await nc.request(
                    "$JS.API.CONSUMER.INFO.ORDERS.pusher", b"{}", timeout=3
                )
                events.append([tag, normalize_consumer(json.loads(message.data))])

            first = await sub.next_msg(timeout=2)
            events.append(["fetch-existing-1", normalize_fetched([first])])
            await first.ack()
            second = await sub.next_msg(timeout=2)
            events.append(["fetch-existing-2", normalize_fetched([second])])
            await second.ack()
            await asyncio.sleep(0.1)
            await info("consumer-info-after-existing-acks")

            await js.publish("orders.c", b"three")
            third = await sub.next_msg(timeout=2)
            events.append(["fetch-new", normalize_fetched([third])])
            await third.ack()
            await asyncio.sleep(0.1)
            await info("consumer-info-after-new-ack")

            deleted = await js.delete_consumer("ORDERS", "pusher")
            events.append(["consumer-delete", deleted])
            missing = await nc.request(
                "$JS.API.CONSUMER.INFO.ORDERS.pusher", b"{}", timeout=3
            )
            events.append(["consumer-info-missing", normalize_consumer(json.loads(missing.data))])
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-push-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S16-jetstream-push: {len(reference_events)} normalized events")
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
                "scenario": "S16-jetstream-push",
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
    print(f"JetStream push differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
