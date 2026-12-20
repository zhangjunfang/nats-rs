#!/usr/bin/env python3
"""Official nats-py interop for v0.6 in-memory JetStream Stream API and publishing."""

from __future__ import annotations

import argparse
import asyncio
import base64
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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-") as temp_dir:
        store_dir = Path(temp_dir) / "jetstream"
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-js",
                "--jetstream", "--store_dir", str(store_dir),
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
                account = await nc.request("$JS.API.INFO", b"", timeout=3)
                account_json = json.loads(account.data)
                assert account_json["type"].endswith("account_info_response")
                assert account_json["streams"] == 0

                info = await js.add_stream(
                    name="ORDERS", subjects=["orders.*"], storage="memory"
                )
                assert info.config.name == "ORDERS"
                assert info.state.messages == 0
                assert info.config.storage == "memory"

                ack1 = await js.publish("orders.new", b"hello")
                assert ack1.stream == "ORDERS" and ack1.seq == 1, ack1
                ack2 = await js.publish("orders.urgent", b"world")
                assert ack2.stream == "ORDERS" and ack2.seq == 2, ack2
                ack3 = await js.publish(
                    "orders.header", b"head", headers={"X-Test": "yes"}
                )
                assert ack3.stream == "ORDERS" and ack3.seq == 3, ack3

                info = await js.stream_info("ORDERS")
                assert info.state.messages == 3
                assert info.state.first_seq == 1
                assert info.state.last_seq == 3

                first = await js.get_msg("ORDERS", seq=1)
                first_data = first.data
                if isinstance(first_data, str):
                    first_data = base64.b64decode(first_data)
                assert first_data == b"hello", first_data
                assert first.subject == "orders.new"

                last = await js.get_last_msg("ORDERS", "orders.new")
                last_data = last.data
                if isinstance(last_data, str):
                    last_data = base64.b64decode(last_data)
                assert last_data == b"hello"

                assert await js.purge_stream("ORDERS") is True
                info = await js.stream_info("ORDERS")
                assert info.state.messages == 0
                assert info.state.first_seq == 4

                assert await js.delete_stream("ORDERS") is True
                try:
                    await js.stream_info("ORDERS")
                    deleted_rejected = False
                except Exception:
                    deleted_rejected = True
                assert deleted_rejected
                await nc.close()
            finally:
                try:
                    await nc.close()
                except Exception:
                    pass
            return {
                "nats_py_version": importlib.metadata.version("nats-py"),
                "stream_create_and_info": "ok",
                "publish_acks": [1, 2, 3],
                "headers_publish": "ok",
                "get_msg_seq": "hello",
                "get_last_msg": "hello",
                "purge": True,
                "delete": True,
                "deleted_stream_rejected": True,
            }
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
    print(f"nats-py JetStream interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream interop result: FAIL: {error}", file=sys.stderr)
        raise
