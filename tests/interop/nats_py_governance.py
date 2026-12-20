#!/usr/bin/env python3
"""Official nats-py interoperability checks for v0.2.0 governance features."""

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
from nats.errors import Error as NatsError


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


async def wait_ready(port: int, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited early with {process.returncode}")
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            line = await asyncio.wait_for(reader.readline(), timeout=0.3)
            writer.close()
            await writer.wait_closed()
            if line.startswith(b"INFO "):
                return
        except (OSError, asyncio.TimeoutError):
            await asyncio.sleep(0.04)
    raise RuntimeError("server did not become ready")


async def launch(binary: Path, port: int, args: list[str]):
    log = tempfile.TemporaryFile()
    process = subprocess.Popen(
        [str(binary), *args], stdout=log, stderr=subprocess.STDOUT
    )
    try:
        await wait_ready(port, process)
        return process, log
    except Exception:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=4)
        log.close()
        raise


def stop(process: subprocess.Popen[bytes], log) -> str:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=4)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=2)
    log.seek(0)
    tail = log.read().decode(errors="replace")[-1000:]
    log.close()
    return tail


async def exercise_auth(binary: Path, port: int, mode: str) -> dict[str, object]:
    if mode == "userpass":
        args = [
            "-a",
            "127.0.0.1",
            "-p",
            str(port),
            "-n",
            "interop-governance",
            "--user",
            "alice",
            "--pass",
            "s3cret",
        ]
        good_options = {"user": "alice", "password": "s3cret"}
        bad_options = {"user": "alice", "password": "wrong"}
    elif mode == "token":
        args = [
            "-a",
            "127.0.0.1",
            "-p",
            str(port),
            "-n",
            "interop-governance",
            "--auth",
            "topsecret",
        ]
        good_options = {"token": "topsecret"}
        bad_options = {"token": "wrong"}
    else:
        raise ValueError(mode)

    process, log = await launch(binary, port, args)
    try:
        try:
            bad = await nats.connect(
                servers=[f"nats://127.0.0.1:{port}"],
                allow_reconnect=False,
                connect_timeout=2,
                max_reconnect_attempts=0,
                **bad_options,
            )
        except NatsError as error:
            # nats-py 2.17.0 surfaces the server's CONNECT error text as a
            # generic nats.errors.Error rather than AuthorizationError.
            if "Authorization Violation" not in str(error):
                raise
        else:
            await bad.close()
            raise AssertionError(f"bad {mode} credentials unexpectedly connected")

        nc = await nats.connect(
            servers=[f"nats://127.0.0.1:{port}"],
            allow_reconnect=False,
            connect_timeout=2,
            max_reconnect_attempts=0,
            **good_options,
        )
        received = asyncio.get_running_loop().create_future()

        async def on_message(message) -> None:
            if not received.done():
                received.set_result(message.data)

        await nc.subscribe("governance.auth", cb=on_message)
        await nc.flush()
        await nc.publish("governance.auth", b"authorized")
        data = await asyncio.wait_for(received, 2)
        if data != b"authorized":
            raise AssertionError(data)
        await nc.close()
        return {
            "mode": mode,
            "bad_credentials": "nats.errors.Error: Authorization Violation",
            "round_trip": "ok",
        }
    finally:
        _ = stop(process, log)


async def exercise_keepalive(binary: Path, port: int, work_dir: Path) -> dict[str, object]:
    config = work_dir / "nats-py-keepalive.conf"
    config.write_text(
        f'host: "127.0.0.1"\nport: {port}\nserver_name: "interop-governance"\n'
        'ping_interval: "40ms"\nping_max: 2\n',
        encoding="utf-8",
    )
    process, log = await launch(binary, port, ["-c", str(config)])
    try:
        nc = await nats.connect(
            servers=[f"nats://127.0.0.1:{port}"],
            allow_reconnect=False,
            connect_timeout=2,
            max_reconnect_attempts=0,
            ping_interval=5,
            max_outstanding_pings=2,
        )
        received = asyncio.get_running_loop().create_future()

        async def on_message(message) -> None:
            if not received.done():
                received.set_result(message.data)

        await nc.subscribe("governance.ping", cb=on_message)
        await nc.flush()
        # Cross several server ping periods while nats-py answers server PINGs.
        await asyncio.sleep(0.35)
        if not nc.is_connected:
            raise AssertionError("client was disconnected by server keepalive")
        await nc.publish("governance.ping", b"alive")
        data = await asyncio.wait_for(received, 2)
        if data != b"alive":
            raise AssertionError(data)
        await nc.flush()
        await asyncio.sleep(0.15)
        still_connected = nc.is_connected
        await nc.close()
        if not still_connected:
            raise AssertionError("client lost connection after keepalive cycles")
        return {
            "ping_interval_ms": 40,
            "ping_max": 2,
            "sleep_ms": 350,
            "still_connected": True,
            "round_trip": "alive",
        }
    finally:
        _ = stop(process, log)


async def run(binary: Path, work_dir: Path) -> dict[str, object]:
    work_dir.mkdir(parents=True, exist_ok=True)
    results = {
        "nats_py_version": importlib.metadata.version("nats-py"),
        "userpass_auth": await exercise_auth(binary, free_port(), "userpass"),
        "token_auth": await exercise_auth(binary, free_port(), "token"),
        "keepalive": await exercise_keepalive(binary, free_port(), work_dir),
    }
    return results


async def main() -> int:
    # Expected rejected-auth probes make nats-py log internal error
    # tracebacks at ERROR level; the caught exception and assertion below are
    # the authoritative result.
    logging.getLogger("nats").setLevel(logging.CRITICAL)
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    with tempfile.TemporaryDirectory(prefix="nats-py-governance-") as temp_dir:
        summary = await run(binary, Path(temp_dir))
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(summary, sort_keys=True))
    print(f"nats-py governance interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py governance interop result: FAIL: {error}", file=sys.stderr)
        raise
