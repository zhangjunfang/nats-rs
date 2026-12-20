#!/usr/bin/env python3
"""Official nats-py interop for v0.16 KV keys/history/watch via ordered consumers."""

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
from typing import Any

import nats
from nats.js.api import KeyValueConfig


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


def plain_entries(entries: list[Any]) -> list[tuple[Any, ...]]:
    return [
        (
            entry.key,
            entry.value.decode() if isinstance(entry.value, bytes) else entry.value,
            entry.revision,
            entry.operation,
            entry.delta,
        )
        for entry in entries
    ]


async def collect_watch(watcher: Any) -> list[tuple[Any, ...]]:
    entries = []
    async for entry in watcher:
        if entry is None:
            break
        entries.append(entry)
    await watcher.stop()
    return plain_entries(entries)


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-js-kv-watch-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n",
                "interop-js-kv-watch", "--jetstream",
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
                kv = await js.create_key_value(
                    config=KeyValueConfig(bucket="CFG", storage="memory", history=3)
                )
                revisions = [await kv.put("a", value) for value in (b"v1", b"v2", b"v3")]
                assert revisions == [1, 2, 3], revisions
                assert await kv.put("b", b"bee") == 4
                assert await kv.delete("b") is True

                keys = await asyncio.wait_for(kv.keys(), 5)
                assert keys == ["a"], keys
                history_a = plain_entries(await asyncio.wait_for(kv.history("a"), 5))
                assert history_a == [
                    ("a", "v1", 1, None, 2),
                    ("a", "v2", 2, None, 1),
                    ("a", "v3", 3, None, 0),
                ], history_a
                history_b = plain_entries(await asyncio.wait_for(kv.history("b"), 5))
                assert history_b == [
                    ("b", "bee", 4, None, 1),
                    ("b", "", 5, "DEL", 0),
                ], history_b
                watch_a = await asyncio.wait_for(
                    collect_watch(await kv.watch("a")), 5
                )
                assert watch_a == [("a", "v3", 3, None, 0)], watch_a
                watch_b = await asyncio.wait_for(
                    collect_watch(await kv.watch("b")), 5
                )
                assert watch_b == [("b", "", 5, "DEL", 0)], watch_b
                watch_all = await asyncio.wait_for(
                    collect_watch(await kv.watchall()), 5
                )
                assert watch_all == [
                    ("a", "v3", 3, None, 1),
                    ("b", "", 5, "DEL", 0),
                ], watch_all
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "bucket": "CFG",
                    "history": 3,
                    "put_revisions": revisions,
                    "delete_b_revision": 5,
                    "keys": keys,
                    "history_a": history_a,
                    "history_b": history_b,
                    "watch_a": watch_a,
                    "watch_b": watch_b,
                    "watchall": watch_all,
                    "ordered_consumer_metadata": {
                        "history_a_deltas": [entry[4] for entry in history_a],
                        "watch_a_delta": watch_a[0][4],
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
    print(f"nats-py JetStream KV watch/history interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(
            f"nats-py JetStream KV watch/history interop result: FAIL: {error}",
            file=sys.stderr,
        )
        raise
