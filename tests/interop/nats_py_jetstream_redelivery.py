#!/usr/bin/env python3
"""Official nats-py interop for v0.8 JetStream NAK and ack_wait redelivery."""

from __future__ import annotations

import argparse
import asyncio
import importlib.metadata
import json
import logging
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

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


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-js-redelivery-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-js-redelivery",
                "--jetstream", "--store_dir", str(Path(temp_dir) / "jetstream"),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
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

                first = (await sub.fetch(1, timeout=2))[0]
                assert first.subject == "retry.a" and first.data == b"one"
                await first.nak()
                await asyncio.sleep(0.05)
                second = (await sub.fetch(1, timeout=2))[0]
                assert second.subject == "retry.a" and second.data == b"one"
                info = await js.consumer_info("ORDERS", "retry")
                assert info.delivered.consumer_seq == 2, info
                assert info.delivered.stream_seq == 1, info
                assert info.num_redelivered == 1, info
                assert info.num_ack_pending == 1, info
                assert info.ack_floor.stream_seq == 0, info
                await second.ack()
                await asyncio.sleep(0.05)
                info = await js.consumer_info("ORDERS", "retry")
                assert info.ack_floor.consumer_seq == 2, info
                assert info.ack_floor.stream_seq == 1, info
                assert info.num_ack_pending == 0, info
                assert info.num_redelivered == 0, info

                await js.publish("retry.b", b"two")
                third = (await sub.fetch(1, timeout=2))[0]
                assert third.subject == "retry.b" and third.data == b"two"
                await asyncio.sleep(0.32)
                fourth = (await sub.fetch(1, timeout=2))[0]
                assert fourth.subject == "retry.b" and fourth.data == b"two"
                info = await js.consumer_info("ORDERS", "retry")
                assert info.delivered.consumer_seq == 4, info
                assert info.delivered.stream_seq == 2, info
                assert info.num_redelivered == 1, info
                assert info.num_ack_pending == 1, info
                assert info.ack_floor.stream_seq == 1, info
                await fourth.ack()
                await asyncio.sleep(0.05)
                info = await js.consumer_info("ORDERS", "retry")
                assert info.ack_floor.consumer_seq == 4, info
                assert info.ack_floor.stream_seq == 2, info
                assert info.num_ack_pending == 0, info
                assert info.num_redelivered == 0, info
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "nak_redelivery": "retry.a:one",
                    "ack_wait_redelivery": "retry.b:two",
                    "ack_wait_seconds": 0.2,
                    "delivered_after_nak": {"consumer_seq": 2, "stream_seq": 1},
                    "num_redelivered_after_nak": 1,
                    "ack_floor_after_ack": {"consumer_seq": 2, "stream_seq": 1},
                    "delivered_after_ack_wait": {"consumer_seq": 4, "stream_seq": 2},
                    "num_redelivered_after_ack_wait": 1,
                    "final_ack_floor": {"consumer_seq": 4, "stream_seq": 2},
                    "final_num_ack_pending": 0,
                    "final_num_redelivered": 0,
                }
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


async def main() -> int:
    logging.getLogger("nats").setLevel(logging.CRITICAL)
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    summary = await exercise(binary)
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(json.dumps(summary, sort_keys=True))
    print(f"nats-py JetStream redelivery interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream redelivery interop result: FAIL: {error}", file=sys.stderr)
        raise
