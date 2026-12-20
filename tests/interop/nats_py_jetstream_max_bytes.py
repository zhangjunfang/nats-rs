#!/usr/bin/env python3
"""Official nats-py interop for v0.20 stream state bytes formula and max_bytes retention."""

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
    with tempfile.TemporaryDirectory(prefix="nats-py-js-max-bytes-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n",
                "interop-js-max-bytes", "--jetstream",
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
                    name="BYTES", subjects=["bytes.*"], storage="memory"
                )
                await js.publish("bytes.a", b"hello")
                info = await js.stream_info("BYTES")
                assert info.state.bytes == 28, info.state
                await js.publish("bytes.a", b"hello", headers={"X": "y"})
                info = await js.stream_info("BYTES")
                assert info.state.bytes == 74, info.state
                await js.publish("bytes.longer", b"hello")
                info = await js.stream_info("BYTES")
                assert info.state.bytes == 107, info.state
                assert info.state.messages == 3, info.state

                await js.add_stream(
                    name="LIMITOLD", subjects=["mb.*"], storage="memory", max_bytes=50
                )
                old_states = []
                for index in range(1, 5):
                    ack = await js.publish("mb.a", f"hello{index}".encode())
                    assert ack.seq == index, ack
                    info = await js.stream_info("LIMITOLD")
                    assert info.state.messages == 1, info.state
                    assert info.state.bytes == 26, info.state
                    assert info.state.first_seq == index and info.state.last_seq == index, info.state
                    old_states.append(
                        {
                            "messages": info.state.messages,
                            "bytes": info.state.bytes,
                            "first_seq": info.state.first_seq,
                            "last_seq": info.state.last_seq,
                        }
                    )

                await js.add_stream(
                    name="TOOBIG", subjects=["tb.*"], storage="memory", max_bytes=10
                )
                ack = await js.publish("tb.a", b"hello")
                assert ack.seq == 1, ack
                info = await js.stream_info("TOOBIG")
                assert (
                    info.state.messages, info.state.bytes, info.state.first_seq,
                    info.state.last_seq,
                ) == (0, 0, 2, 1), info.state

                await js.add_stream(
                    name="DISCARDNEW",
                    subjects=["dn.*"],
                    storage="memory",
                    max_bytes=50,
                    discard="new",
                )
                assert (await js.publish("dn.a", b"hello1")).seq == 1
                discard_errors = []
                for index in range(2, 4):
                    try:
                        await js.publish("dn.a", f"hello{index}".encode())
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
                    and item["description"] == "maximum bytes exceeded"
                    for item in discard_errors
                ), discard_errors
                info = await js.stream_info("DISCARDNEW")
                assert (
                    info.state.messages, info.state.bytes, info.state.first_seq,
                    info.state.last_seq,
                ) == (1, 26, 1, 1), info.state

                await js.add_stream(
                    name="DNTOOBIG",
                    subjects=["dt.*"],
                    storage="memory",
                    max_bytes=10,
                    discard="new",
                )
                try:
                    await js.publish("dt.a", b"hello")
                    too_big_error = "unexpected-success"
                except Exception as error:
                    too_big_error = {
                        "type": type(error).__name__,
                        "err_code": getattr(error, "err_code", None),
                        "description": getattr(error, "description", None),
                    }
                assert isinstance(too_big_error, dict), too_big_error
                assert too_big_error["err_code"] == 10077, too_big_error
                assert too_big_error["description"] == "maximum bytes exceeded", too_big_error
                info = await js.stream_info("DNTOOBIG")
                assert (
                    info.state.messages, info.state.bytes, info.state.first_seq,
                    info.state.last_seq,
                ) == (0, 0, 0, 0), info.state
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "bytes_formula_states": [28, 74, 107],
                    "limitold_states": old_states,
                    "toobig": {"messages": 0, "bytes": 0, "first_seq": 2, "last_seq": 1},
                    "discardnew_errors": discard_errors,
                    "discardnew_state": {
                        "messages": 1, "bytes": 26, "first_seq": 1, "last_seq": 1
                    },
                    "dntoobig_error": too_big_error,
                    "dntoobig_state": {
                        "messages": 0, "bytes": 0, "first_seq": 0, "last_seq": 0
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
    print(f"nats-py JetStream max_bytes interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream max_bytes interop result: FAIL: {error}", file=sys.stderr)
        raise
