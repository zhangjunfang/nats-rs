#!/usr/bin/env python3
"""Official nats-py interop for v0.10 Stream update/list/names and message delete."""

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


def raw_data(message: object) -> bytes:
    data = message.data
    return base64.b64decode(data) if isinstance(data, str) else data


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-js-admin-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-js-admin",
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
                for name, subject in [("ORDERS", "orders.*"), ("AUDIT", "audit.*")]:
                    await js.add_stream(
                        name=name, subjects=[subject], storage="memory"
                    )
                for subject, payload in [
                    ("orders.new", b"hello"),
                    ("orders.urgent", b"world"),
                    ("orders.new", b"again"),
                ]:
                    await js.publish(subject, payload)

                info = await js.stream_info("ORDERS")
                updated = await js.update_stream(
                    info.config, description="updated", max_msgs=100
                )
                assert updated.config.description == "updated", updated
                assert updated.config.max_msgs == 100, updated
                assert updated.state.messages == 3, updated
                assert updated.config.name == "ORDERS"

                names_message = await nc.request("$JS.API.STREAM.NAMES", b"{}", timeout=3)
                names = json.loads(names_message.data)
                assert names["streams"] == ["AUDIT", "ORDERS"], names
                assert names["total"] == 2 and names["limit"] == 1024, names
                names_offset = await nc.request(
                    "$JS.API.STREAM.NAMES", b'{"offset":1}', timeout=3
                )
                assert json.loads(names_offset.data)["streams"] == ["ORDERS"]

                listing = await js.streams_info()
                assert [stream.config.name for stream in listing] == ["AUDIT", "ORDERS"], listing
                offset_listing = await js.streams_info(offset=1)
                assert [stream.config.name for stream in offset_listing] == ["ORDERS"], offset_listing
                listed_orders = offset_listing[0]
                assert listed_orders.config.description == "updated", listed_orders
                assert listed_orders.config.max_msgs == 100, listed_orders
                assert listed_orders.state.messages == 3, listed_orders

                assert await js.delete_msg("ORDERS", 2) is True
                info = await js.stream_info("ORDERS")
                assert info.state.messages == 2, info
                assert info.state.num_deleted == 1, info
                assert info.state.first_seq == 1 and info.state.last_seq == 3, info
                missing_rejected = False
                try:
                    await js.get_msg("ORDERS", seq=2)
                except Exception:
                    missing_rejected = True
                assert missing_rejected
                remaining = await js.get_msg("ORDERS", seq=3)
                assert raw_data(remaining) == b"again", remaining
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "update_stream": {
                        "description": "updated",
                        "max_msgs": 100,
                        "messages_preserved": 3,
                    },
                    "stream_names": ["AUDIT", "ORDERS"],
                    "stream_names_offset_1": ["ORDERS"],
                    "streams_info": ["AUDIT", "ORDERS"],
                    "streams_info_offset_1": ["ORDERS"],
                    "delete_msg_seq": 2,
                    "after_delete": {
                        "messages": 2,
                        "num_deleted": 1,
                        "first_seq": 1,
                        "last_seq": 3,
                    },
                    "deleted_msg_get_rejected": True,
                    "remaining_seq_3_data": raw_data(remaining).decode(),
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
    print(f"nats-py JetStream admin interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream admin interop result: FAIL: {error}", file=sys.stderr)
        raise
