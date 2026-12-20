#!/usr/bin/env python3
"""Official nats-py interop for v0.11 purge options and next_by_subj lookup."""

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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-cleanup-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-js-cleanup",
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

                async def populate(stream: str, prefix: str) -> None:
                    await js.add_stream(
                        name=stream, subjects=[f"{prefix}.*"], storage="memory"
                    )
                    for index, suffix in enumerate(["a", "b", "a", "b", "a"]):
                        ack = await js.publish(
                            f"{prefix}.{suffix}", str(index + 1).encode()
                        )
                        assert ack.stream == stream and ack.seq == index + 1

                await populate("ORDERS", "orders")
                assert await js.purge_stream("ORDERS", seq=2) is True
                info = await js.stream_info("ORDERS")
                assert info.state.messages == 4, info
                assert info.state.first_seq == 2 and info.state.last_seq == 5, info
                assert await js.purge_stream("ORDERS", subject="orders.b") is True
                info = await js.stream_info("ORDERS")
                assert info.state.messages == 2, info
                assert info.state.first_seq == 3 and info.state.last_seq == 5, info
                assert info.state.num_deleted == 1, info
                assert await js.purge_stream("ORDERS", keep=1) is True
                info = await js.stream_info("ORDERS")
                assert info.state.messages == 1, info
                assert info.state.first_seq == 5 and info.state.last_seq == 5, info

                await populate("ORDERS2", "orders2")
                assert (
                    await js.purge_stream(
                        "ORDERS2", subject="orders2.a", keep=1
                    )
                    is True
                )
                info = await js.stream_info("ORDERS2")
                assert info.state.messages == 3, info
                assert info.state.first_seq == 2 and info.state.last_seq == 5, info
                assert info.state.num_deleted == 1, info

                await js.add_stream(
                    name="LOOKUP", subjects=["lookup.*"], storage="memory"
                )
                for subject, payload in [
                    ("lookup.a", b"one"),
                    ("lookup.b", b"two"),
                    ("lookup.a", b"three"),
                    ("lookup.b", b"four"),
                ]:
                    await js.publish(subject, payload)
                second = await js.get_msg(
                    "LOOKUP", seq=1, subject="lookup.b", next=True
                )
                assert second.subject == "lookup.b" and second.seq == 2, second
                assert raw_data(second) == b"two", second
                fourth = await js.get_msg(
                    "LOOKUP", seq=3, subject="lookup.b", next=True
                )
                assert fourth.subject == "lookup.b" and fourth.seq == 4, fourth
                assert raw_data(fourth) == b"four", fourth
                none_rejected = False
                try:
                    await js.get_msg("LOOKUP", seq=5, subject="lookup.b", next=True)
                except Exception:
                    none_rejected = True
                assert none_rejected
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "purge_seq_2": {"messages": 4, "first_seq": 2, "last_seq": 5},
                    "purge_subject_orders_b": {
                        "messages": 2,
                        "first_seq": 3,
                        "last_seq": 5,
                        "num_deleted": 1,
                    },
                    "purge_keep_1": {"messages": 1, "first_seq": 5, "last_seq": 5},
                    "purge_filter_keep": {
                        "messages": 3,
                        "first_seq": 2,
                        "last_seq": 5,
                        "num_deleted": 1,
                    },
                    "next_by_subj_seq_1_b": {"seq": 2, "data": "two"},
                    "next_by_subj_seq_3_b": {"seq": 4, "data": "four"},
                    "next_by_subj_none_rejected": True,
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
    print(f"nats-py JetStream cleanup interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream cleanup interop result: FAIL: {error}", file=sys.stderr)
        raise
