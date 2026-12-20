#!/usr/bin/env python3
"""Official nats-py interop for v0.21 KV live watch updates and post-idle delivery."""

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


def normalize_entry(entry: Any) -> list[Any]:
    if entry is None:
        return ["<none-marker>"]
    return [
        entry.key,
        entry.value.decode() if isinstance(entry.value, bytes) else entry.value,
        entry.revision,
        entry.operation,
        entry.delta,
    ]


async def next_update(watcher: Any) -> list[Any]:
    entry = await asyncio.wait_for(watcher.updates(timeout=2), 3)
    return normalize_entry(entry)


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-js-kv-live-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n",
                "interop-js-kv-live", "--jetstream",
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
                watcher = await asyncio.wait_for(kv.watchall(), 5)
                updates = []
                initial = await next_update(watcher)
                assert initial == ["<none-marker>"], initial
                for action, expected in [
                    (("put", "a", b"v1"), ["a", "v1", 1, None, 0]),
                    (("put", "a", b"v2"), ["a", "v2", 2, None, 0]),
                    (("delete", "a"), ["a", "", 3, "DEL", 0]),
                    (("put", "b", b"bee"), ["b", "bee", 4, None, 0]),
                    (("put", "a", b"v3"), ["a", "v3", 5, None, 0]),
                ]:
                    if action[0] == "put":
                        await kv.put(action[1], action[2])
                    else:
                        await kv.delete(action[1])
                    current = await next_update(watcher)
                    assert current == expected, (current, expected)
                    updates.append(current)
                await asyncio.sleep(6.0)
                assert await kv.put("a", b"v4") == 6
                after_idle = await next_update(watcher)
                assert after_idle == ["a", "v4", 6, None, 0], after_idle
                updates.append(after_idle)
                await watcher.stop()

                watcher_a = await asyncio.wait_for(kv.watch("a"), 5)
                initial_a = await next_update(watcher_a)
                assert initial_a == ["a", "v4", 6, None, 0], initial_a
                initial_a_done = await next_update(watcher_a)
                assert initial_a_done == ["<none-marker>"], initial_a_done
                assert await kv.delete("a") is True
                deleted_a = await next_update(watcher_a)
                assert deleted_a == ["a", "", 7, "DEL", 0], deleted_a
                await watcher_a.stop()
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "bucket": "CFG",
                    "initial_marker": "None",
                    "live_updates": updates,
                    "post_idle_delay_seconds": 6.0,
                    "watch_a_initial": initial_a,
                    "watch_a_after_delete": deleted_a,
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
    print(f"nats-py JetStream KV live watch interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(
            f"nats-py JetStream KV live watch interop result: FAIL: {error}",
            file=sys.stderr,
        )
        raise
