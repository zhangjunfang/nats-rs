#!/usr/bin/env python3
"""Official nats-py interop for v0.18 direct get user headers and direct KV reads."""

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
from nats.js.api import KeyValueConfig
from nats.js.errors import KeyNotFoundError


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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-direct-kv-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n",
                "interop-js-direct-kv", "--jetstream",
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
                    name="ORDERS", subjects=["orders.*"], storage="memory", allow_direct=True
                )
                await js.publish(
                    "orders.a", b"one", headers={"X-Test": "abc", "X-More": "123"}
                )
                raw = await js.get_msg("ORDERS", seq=1, direct=True)
                assert raw.subject == "orders.a" and raw.seq == 1, raw
                assert raw.data == b"one", raw
                assert raw.headers.get("X-Test") == "abc", raw.headers
                assert raw.headers.get("X-More") == "123", raw.headers
                assert raw.headers.get("Nats-Stream") == "ORDERS", raw.headers
                assert raw.headers.get("Nats-Subject") == "orders.a", raw.headers
                assert raw.headers.get("Nats-Sequence") == "1", raw.headers
                assert raw.headers.get("Nats-Time-Stamp"), raw.headers

                kv = await js.create_key_value(
                    config=KeyValueConfig(bucket="DCFG", storage="memory", direct=True)
                )
                info = await js.stream_info("KV_DCFG")
                assert info.config.allow_direct is True, info.config
                assert kv._direct is True
                assert await kv.put("a", b"v1") == 1
                entry = await kv.get("a")
                assert entry.value == b"v1" and entry.revision == 1, entry
                assert await kv.put("a", b"v2") == 2
                entry = await kv.get("a")
                assert entry.value == b"v2" and entry.revision == 2, entry
                assert await kv.delete("a") is True
                deleted_op = None
                deleted_revision = None
                try:
                    await kv.get("a")
                except KeyNotFoundError as error:
                    deleted_op = error.op
                    deleted_revision = error.entry.revision if error.entry else None
                assert deleted_op == "DEL", deleted_op
                assert deleted_revision == 3, deleted_revision
                assert await kv.purge("a") is True
                purged_op = None
                purged_revision = None
                try:
                    await kv.get("a")
                except KeyNotFoundError as error:
                    purged_op = error.op
                    purged_revision = error.entry.revision if error.entry else None
                assert purged_op == "PURGE", purged_op
                assert purged_revision == 4, purged_revision
                history = await kv.history("a")
                assert len(history) == 1, history
                assert history[0].operation == "PURGE" and history[0].revision == 4, history
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "direct_user_headers": {
                        "X-Test": raw.headers.get("X-Test"),
                        "X-More": raw.headers.get("X-More"),
                        "Nats-Stream": raw.headers.get("Nats-Stream"),
                        "Nats-Subject": raw.headers.get("Nats-Subject"),
                        "Nats-Sequence": raw.headers.get("Nats-Sequence"),
                    },
                    "direct_kv": {
                        "bucket": "DCFG",
                        "allow_direct": True,
                        "kv_client_direct": True,
                        "put_revisions": [1, 2],
                        "delete_operation": {"op": deleted_op, "revision": deleted_revision},
                        "purge_operation": {"op": purged_op, "revision": purged_revision},
                        "history_after_purge": [
                            {
                                "value": entry.value.decode(),
                                "revision": entry.revision,
                                "operation": entry.operation,
                            }
                            for entry in history
                        ],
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
    print(f"nats-py JetStream direct headers/KV interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(
            f"nats-py JetStream direct headers/KV interop result: FAIL: {error}",
            file=sys.stderr,
        )
        raise
