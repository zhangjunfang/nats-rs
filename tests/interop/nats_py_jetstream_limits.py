#!/usr/bin/env python3
"""Official nats-py interop for v0.14 JetStream max limits, discard new, max_msg_size and dedup."""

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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-limits-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-js-limits",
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
                    name="LIMITS", subjects=["lim.*"], storage="memory", max_msgs=3
                )
                revisions = [
                    (await js.publish("lim.a", str(index).encode())).seq
                    for index in range(1, 6)
                ]
                assert revisions == [1, 2, 3, 4, 5], revisions
                info = await js.stream_info("LIMITS")
                assert (info.state.messages, info.state.first_seq, info.state.last_seq) == (
                    3, 3, 5
                ), info

                await js.add_stream(
                    name="DISCARDNEW",
                    subjects=["dn.*"],
                    storage="memory",
                    max_msgs=3,
                    discard="new",
                )
                accepted = [
                    (await js.publish("dn.a", str(index).encode())).seq
                    for index in range(1, 4)
                ]
                assert accepted == [1, 2, 3], accepted
                discard_errors = []
                for index in (4, 5):
                    try:
                        await js.publish("dn.a", str(index).encode())
                        discard_errors.append("unexpected-success")
                    except Exception as error:
                        discard_errors.append(
                            {
                                "type": type(error).__name__,
                                "err_code": getattr(error, "err_code", None),
                                "description": getattr(error, "description", None),
                            }
                        )
                assert all(
                    isinstance(item, dict)
                    and item["err_code"] == 10077
                    and item["description"] == "maximum messages exceeded"
                    for item in discard_errors
                ), discard_errors
                info = await js.stream_info("DISCARDNEW")
                assert (info.state.messages, info.state.first_seq, info.state.last_seq) == (
                    3, 1, 3
                ), info

                await js.add_stream(
                    name="SIZE", subjects=["sz.*"], storage="memory", max_msg_size=5
                )
                assert (await js.publish("sz.a", b"12345")).seq == 1
                try:
                    await js.publish("sz.b", b"123456")
                    size_error = "unexpected-success"
                except Exception as error:
                    size_error = {
                        "type": type(error).__name__,
                        "err_code": getattr(error, "err_code", None),
                        "description": getattr(error, "description", None),
                    }
                assert isinstance(size_error, dict), size_error
                assert size_error["err_code"] == 10054, size_error
                assert size_error["description"] == "message size exceeds maximum allowed", size_error
                assert (await js.publish("sz.c", b"")).seq == 2
                info = await js.stream_info("SIZE")
                assert (info.state.messages, info.state.first_seq, info.state.last_seq) == (
                    2, 1, 2
                ), info

                await js.add_stream(name="DEDUP", subjects=["dd.*"], storage="memory")
                info = await js.stream_info("DEDUP")
                assert info.config.duplicate_window == 120.0, info.config.duplicate_window
                id1 = {"Nats-Msg-Id": "id1"}
                id2 = {"Nats-Msg-Id": "id2"}
                first = await js.publish("dd.a", b"one", headers=id1)
                duplicate = await js.publish("dd.a", b"two", headers=id1)
                third = await js.publish("dd.a", b"three", headers=id2)
                duplicate_again = await js.publish("dd.a", b"four", headers=id1)
                assert first.seq == 1 and first.duplicate in (None, False), first
                assert duplicate.seq == 1 and duplicate.duplicate is True, duplicate
                assert third.seq == 2 and third.duplicate in (None, False), third
                assert duplicate_again.seq == 1 and duplicate_again.duplicate is True, duplicate_again
                info = await js.stream_info("DEDUP")
                assert (info.state.messages, info.state.first_seq, info.state.last_seq) == (
                    2, 1, 2
                ), info
                raw = await js.get_msg("DEDUP", seq=1)
                assert raw.seq == 1 and raw.data == b"one", raw
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "limits": {
                        "max_msgs": 3,
                        "ack_revisions": revisions,
                        "state": {"messages": 3, "first_seq": 3, "last_seq": 5},
                    },
                    "discard_new": {
                        "accepted": accepted,
                        "rejected": discard_errors,
                        "state": {"messages": 3, "first_seq": 1, "last_seq": 3},
                    },
                    "max_msg_size": {
                        "allowed_len": 5,
                        "rejected_len": 6,
                        "error": size_error,
                        "empty_allowed_seq": 2,
                        "state": {"messages": 2, "first_seq": 1, "last_seq": 2},
                    },
                    "dedup": {
                        "duplicate_window": 120.0,
                        "first": {"seq": 1, "duplicate": False},
                        "duplicate": {"seq": 1, "duplicate": True},
                        "id2": {"seq": 2, "duplicate": False},
                        "duplicate_again": {"seq": 1, "duplicate": True},
                        "state": {"messages": 2, "first_seq": 1, "last_seq": 2},
                        "seq1_data": "one",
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
    print(f"nats-py JetStream limits/dedup interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream limits/dedup interop result: FAIL: {error}", file=sys.stderr)
        raise
