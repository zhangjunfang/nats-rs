#!/usr/bin/env python3
"""Official nats-py interop for v0.17 JetStream max_age TTL expiry."""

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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-ttl-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n",
                "interop-js-ttl", "--jetstream",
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
                await js.add_stream(
                    name="TTL", subjects=["ttl.*"], storage="memory", max_age=0.6
                )
                info = await js.stream_info("TTL")
                assert info.config.max_age == 0.6, info.config
                assert info.config.duplicate_window == 0.6, info.config

                revisions = [
                    (await js.publish("ttl.a", str(index).encode())).seq
                    for index in range(1, 4)
                ]
                assert revisions == [1, 2, 3], revisions
                info = await js.stream_info("TTL")
                assert (
                    info.state.messages, info.state.first_seq, info.state.last_seq
                ) == (3, 1, 3), info
                await asyncio.sleep(0.9)
                info = await js.stream_info("TTL")
                assert (
                    info.state.messages, info.state.first_seq, info.state.last_seq
                ) == (0, 4, 3), info

                expired_errors = []
                for seq in (1, 3):
                    try:
                        await js.get_msg("TTL", seq=seq)
                        expired_errors.append("unexpected-success")
                    except nats.js.errors.NotFoundError as error:
                        expired_errors.append(
                            {
                                "type": type(error).__name__,
                                "code": getattr(error, "code", None),
                                "err_code": getattr(error, "err_code", None),
                                "description": getattr(error, "description", None),
                            }
                        )
                assert all(
                    isinstance(item, dict)
                    and item["code"] == 404
                    and item["err_code"] == 10037
                    and item["description"] == "no message found"
                    for item in expired_errors
                ), expired_errors

                ack = await js.publish("ttl.a", b"4")
                assert ack.seq == 4, ack
                info = await js.stream_info("TTL")
                assert (
                    info.state.messages, info.state.first_seq, info.state.last_seq
                ) == (1, 4, 4), info
                await asyncio.sleep(0.9)
                info = await js.stream_info("TTL")
                assert (
                    info.state.messages, info.state.first_seq, info.state.last_seq
                ) == (0, 5, 4), info
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "stream": "TTL",
                    "max_age": 0.6,
                    "duplicate_window": 0.6,
                    "published_revisions": revisions,
                    "immediate_state": {"messages": 3, "first_seq": 1, "last_seq": 3},
                    "expired_state": {"messages": 0, "first_seq": 4, "last_seq": 3},
                    "expired_get_errors": expired_errors,
                    "publish_after_expiry_seq": 4,
                    "after_publish_state": {"messages": 1, "first_seq": 4, "last_seq": 4},
                    "second_expired_state": {"messages": 0, "first_seq": 5, "last_seq": 4},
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
    print(f"nats-py JetStream TTL interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream TTL interop result: FAIL: {error}", file=sys.stderr)
        raise
