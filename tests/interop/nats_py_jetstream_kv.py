#!/usr/bin/env python3
"""Official nats-py interop for v0.13 JetStream Key/Value basic memory-bucket operations."""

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
from nats.js.errors import KeyNotFoundError, KeyWrongLastSequenceError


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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-kv-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-js-kv",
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
                kv = await js.create_key_value(
                    config=KeyValueConfig(bucket="CONFIG", storage="memory")
                )
                info = await js.stream_info("KV_CONFIG")
                config = info.config
                assert config.name == "KV_CONFIG", config
                assert config.subjects == ["$KV.CONFIG.>"], config
                assert config.allow_direct is False, config
                assert config.allow_rollup_hdrs is True, config
                assert config.allow_msg_ttl is True, config
                assert config.deny_delete is True, config
                assert str(config.discard).lower().endswith("new"), config
                assert config.max_msgs_per_subject == 1, config
                assert str(config.storage).lower().endswith("memory"), config
                assert config.metadata["_nats.req.level"] == "1", config.metadata

                revision = await kv.put("db.host", b"localhost")
                assert revision == 1, revision
                entry = await kv.get("db.host")
                assert (entry.bucket, entry.key, entry.value, entry.revision) == (
                    "CONFIG", "db.host", b"localhost", 1
                ), entry
                revision = await kv.put("db.host", b"remote")
                assert revision == 2, revision
                entry = await kv.get("db.host")
                assert entry.value == b"remote" and entry.revision == 2, entry

                assert await kv.delete("db.host") is True
                deleted_operation = None
                deleted_revision = None
                try:
                    await kv.get("db.host")
                except KeyNotFoundError as error:
                    deleted_operation = error.op
                    deleted_revision = error.entry.revision if error.entry else None
                assert deleted_operation == "DEL", deleted_operation
                assert deleted_revision == 3, deleted_revision

                revision = await kv.create("db.host", b"new")
                assert revision == 4, revision
                entry = await kv.get("db.host")
                assert entry.value == b"new" and entry.revision == 4, entry

                existing_error = None
                try:
                    await kv.create("db.host", b"again")
                except KeyWrongLastSequenceError as error:
                    existing_error = error.description
                assert existing_error == "wrong last sequence: 4", existing_error

                stale_error = None
                try:
                    await kv.update("db.host", b"stale", last=1)
                except KeyWrongLastSequenceError as error:
                    stale_error = error.description
                assert stale_error == "wrong last sequence: 4", stale_error

                revision = await kv.update("db.host", b"version5", last=4)
                assert revision == 5, revision
                entry = await kv.get("db.host")
                assert entry.value == b"version5" and entry.revision == 5, entry

                assert await kv.purge("db.host") is True
                purged_operation = None
                purged_revision = None
                try:
                    await kv.get("db.host")
                except KeyNotFoundError as error:
                    purged_operation = error.op
                    purged_revision = error.entry.revision if error.entry else None
                assert purged_operation == "PURGE", purged_operation
                assert purged_revision == 6, purged_revision

                raw_info = await nc.request(
                    "$JS.API.STREAM.INFO.KV_CONFIG", b"{}", timeout=3
                )
                state = json.loads(raw_info.data)["state"]
                assert state["messages"] == 1, state
                assert state["first_seq"] == 6 and state["last_seq"] == 6, state
                assert state["num_subjects"] == 1, state
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "stream": "KV_CONFIG",
                    "bucket": "CONFIG",
                    "stream_config": {
                        "allow_direct": False,
                        "allow_rollup_hdrs": True,
                        "allow_msg_ttl": True,
                        "deny_delete": True,
                        "discard": "new",
                        "max_msgs_per_subject": 1,
                        "storage": "memory",
                        "metadata_req_level": "1",
                    },
                    "put_get_revisions": [1, 2],
                    "delete_operation": {"op": deleted_operation, "revision": deleted_revision},
                    "create_after_delete_revision": 4,
                    "create_existing_error": existing_error,
                    "update_stale_error": stale_error,
                    "update_ok_revision": 5,
                    "purge_operation": {"op": purged_operation, "revision": purged_revision},
                    "final_stream_state": {
                        "messages": state["messages"],
                        "first_seq": state["first_seq"],
                        "last_seq": state["last_seq"],
                        "num_subjects": state["num_subjects"],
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
    print(f"nats-py JetStream KV interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream KV interop result: FAIL: {error}", file=sys.stderr)
        raise
