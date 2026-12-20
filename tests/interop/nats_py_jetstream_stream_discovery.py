#!/usr/bin/env python3
"""Official nats-py interop for v0.19 STREAM.NAMES subject discovery and subscribe without stream."""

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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-names-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n",
                "interop-js-names", "--jetstream",
                "--store_dir", str(Path(temp_dir) / "jetstream"),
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
                for name, subjects in [
                    ("ORDERS", ["orders.*"]),
                    ("AUDIT", ["audit.*"]),
                    ("EVENTS", ["events.>"]),
                    ("MULTI", ["m.*", "multi.*"]),
                ]:
                    await js.add_stream(name=name, subjects=subjects, storage="memory")

                found = {}
                for subject in ["orders.new", "audit.new", "events.a.b", "m.x", "multi.a"]:
                    found[subject] = await js.find_stream_name_by_subject(subject)
                assert found == {
                    "orders.new": "ORDERS",
                    "audit.new": "AUDIT",
                    "events.a.b": "EVENTS",
                    "m.x": "MULTI",
                    "multi.a": "MULTI",
                }, found
                missing_raised = False
                try:
                    await js.find_stream_name_by_subject("unknown.x")
                except nats.js.errors.NotFoundError:
                    missing_raised = True
                assert missing_raised

                names_message = await nc.request(
                    "$JS.API.STREAM.NAMES",
                    b'{"subject":"orders.new"}',
                    timeout=3,
                )
                names = json.loads(names_message.data)
                assert names == {
                    "type": "io.nats.jetstream.api.v1.stream_names_response",
                    "total": 1,
                    "offset": 0,
                    "limit": 1024,
                    "streams": ["ORDERS"],
                }, names

                await js.publish("orders.new", b"hello")
                subscription = await asyncio.wait_for(js.subscribe("orders.new"), 5)
                msg = await subscription.next_msg(timeout=2)
                assert msg.subject == "orders.new" and msg.data == b"hello", msg
                assert msg.reply and msg.reply.startswith("$JS.ACK.ORDERS."), msg.reply
                await msg.ack()
                await subscription.unsubscribe()
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "found_streams": found,
                    "unknown_not_found": True,
                    "names_response": {
                        "total": names["total"],
                        "offset": names["offset"],
                        "streams": names["streams"],
                    },
                    "subscribe_without_stream": {
                        "subject": msg.subject,
                        "data": msg.data.decode(),
                        "ack_prefix": "$JS.ACK.ORDERS.",
                        "acked": True,
                    },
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
    print(f"nats-py JetStream stream discovery interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(
            f"nats-py JetStream stream discovery interop result: FAIL: {error}",
            file=sys.stderr,
        )
        raise
