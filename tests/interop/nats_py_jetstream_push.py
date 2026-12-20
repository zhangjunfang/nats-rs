#!/usr/bin/env python3
"""Official nats-py interop for v0.9 push consumers and deliver_subject delivery."""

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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-push-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-js-push",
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
                await js.add_stream(name="ORDERS", subjects=["orders.*"], storage="memory")
                for subject, payload in [
                    ("orders.a", b"one"),
                    ("orders.b", b"two"),
                ]:
                    ack = await js.publish(subject, payload)
                    assert ack.stream == "ORDERS"
                sub = await js.subscribe("orders.*", durable="pusher", stream="ORDERS")
                fetched: list[str] = []
                for expected_subject, expected_data in [
                    ("orders.a", b"one"),
                    ("orders.b", b"two"),
                ]:
                    message = await sub.next_msg(timeout=2)
                    assert message.subject == expected_subject, message
                    assert message.data == expected_data, message
                    assert message.reply is not None
                    assert message.reply.startswith("$JS.ACK.ORDERS.pusher.")
                    fetched.append(message.data.decode())
                    await message.ack()
                    await asyncio.sleep(0.05)
                info = await js.consumer_info("ORDERS", "pusher")
                assert info.config.deliver_subject is not None, info
                assert info.config.max_waiting is None, info
                assert info.config.flow_control is None, info
                assert info.num_pending == 0, info
                assert info.num_ack_pending == 0, info
                assert info.delivered.consumer_seq == 2, info
                assert info.ack_floor.consumer_seq == 2, info

                await js.publish("orders.c", b"three")
                third = await sub.next_msg(timeout=2)
                assert third.subject == "orders.c", third
                assert third.data == b"three", third
                assert third.reply is not None
                await third.ack()
                await asyncio.sleep(0.05)
                info = await js.consumer_info("ORDERS", "pusher")
                assert info.delivered.consumer_seq == 3, info
                assert info.delivered.stream_seq == 3, info
                assert info.ack_floor.consumer_seq == 3, info
                assert info.ack_floor.stream_seq == 3, info
                assert info.num_pending == 0 and info.num_ack_pending == 0, info
                assert await js.delete_consumer("ORDERS", "pusher") is True
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "push_subscription": "pusher",
                    "delivered_existing_subjects": ["orders.a", "orders.b"],
                    "delivered_existing_payloads": fetched,
                    "delivered_new_subject": "orders.c:three",
                    "config_max_waiting_omitted": True,
                    "config_flow_control_omitted": True,
                    "delivered": {"consumer_seq": 3, "stream_seq": 3},
                    "ack_floor": {"consumer_seq": 3, "stream_seq": 3},
                    "num_pending": 0,
                    "num_ack_pending": 0,
                    "delete_consumer": True,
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
    print(f"nats-py JetStream push interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream push interop result: FAIL: {error}", file=sys.stderr)
        raise
