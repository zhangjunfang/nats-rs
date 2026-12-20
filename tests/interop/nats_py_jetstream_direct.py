#!/usr/bin/env python3
"""Official nats-py interop for v0.12 JetStream direct get with response headers."""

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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-direct-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-js-direct",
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
                await js.add_stream(
                    name="ORDERS",
                    subjects=["orders.*"],
                    storage="memory",
                    allow_direct=True,
                )
                for subject, payload in [
                    ("orders.a", b"one"),
                    ("orders.b", b"two"),
                    ("orders.a", b"three"),
                    ("orders.b", b"four"),
                ]:
                    await js.publish(subject, payload)

                first = await js.get_msg("ORDERS", seq=1, direct=True)
                assert first.subject == "orders.a" and first.seq == 1, first
                assert first.data == b"one", first
                assert first.headers.get("Nats-Stream") == "ORDERS", first.headers
                assert first.headers.get("Nats-Subject") == "orders.a", first.headers
                assert first.headers.get("Nats-Sequence") == "1", first.headers
                assert first.headers.get("Nats-Time-Stamp"), first.headers

                second = await js.get_msg("ORDERS", seq=2, direct=True)
                assert second.subject == "orders.b" and second.seq == 2, second
                assert second.data == b"two", second

                last = await js.get_last_msg("ORDERS", "orders.a", direct=True)
                assert last.subject == "orders.a" and last.seq == 3, last
                assert last.data == b"three", last

                next_b = await js.get_msg(
                    "ORDERS", seq=1, subject="orders.b", next=True, direct=True
                )
                assert next_b.subject == "orders.b" and next_b.seq == 2, next_b
                assert next_b.data == b"two", next_b

                missing_rejected = False
                try:
                    await js.get_msg("ORDERS", seq=9, direct=True)
                except nats.js.errors.NotFoundError:
                    missing_rejected = True
                assert missing_rejected

                await js.add_stream(
                    name="NODIRECT",
                    subjects=["n.*"],
                    storage="memory",
                    allow_direct=False,
                )
                await js.publish("n.a", b"x")
                no_direct_rejected = False
                try:
                    await js.get_msg("NODIRECT", seq=1, direct=True)
                except nats.errors.NoRespondersError:
                    no_direct_rejected = True
                assert no_direct_rejected
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "direct_seq_1": {
                        "subject": "orders.a",
                        "seq": 1,
                        "data": "one",
                        "headers": ["Nats-Stream", "Nats-Subject", "Nats-Sequence", "Nats-Time-Stamp"],
                    },
                    "direct_seq_2": {"subject": "orders.b", "seq": 2, "data": "two"},
                    "direct_last_by_subject": {
                        "subject": "orders.a",
                        "seq": 3,
                        "data": "three",
                    },
                    "direct_next_by_subject": {
                        "subject": "orders.b",
                        "seq": 2,
                        "data": "two",
                    },
                    "missing_seq_9_not_found": True,
                    "allow_direct_false_no_responders": True,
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
    print(f"nats-py JetStream direct get interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream direct get interop result: FAIL: {error}", file=sys.stderr)
        raise
