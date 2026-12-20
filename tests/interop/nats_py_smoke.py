#!/usr/bin/env python3
"""Official nats-py interoperability smoke test for a given server binary."""

from __future__ import annotations

import argparse
import asyncio
import importlib.metadata
import json
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import nats
from nats.errors import NoRespondersError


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


async def exercise(port: int) -> dict[str, int | str]:
    nc = await nats.connect(
        servers=[f"nats://127.0.0.1:{port}"],
        name="nats-py-interop",
        allow_reconnect=False,
        connect_timeout=2,
        max_reconnect_attempts=0,
    )
    if nc.is_connected is False:
        raise AssertionError("client did not connect")

    wildcard_messages = []

    async def on_wildcard(message) -> None:
        wildcard_messages.append(message)

    wildcard = await nc.subscribe("interop.*", cb=on_wildcard)

    async def on_rpc(message) -> None:
        await nc.publish(message.reply, b"echo:" + message.data)

    reply_subscription = await nc.subscribe("rpc.echo", cb=on_rpc)

    worker_counts = {"w1": 0, "w2": 0, "other": 0}

    async def on_w1(message) -> None:
        worker_counts["w1"] += 1

    async def on_w2(message) -> None:
        worker_counts["w2"] += 1

    async def on_other(message) -> None:
        worker_counts["other"] += 1

    worker1 = await nc.subscribe("jobs.run", queue="workers", cb=on_w1)
    worker2 = await nc.subscribe("jobs.*", queue="workers", cb=on_w2)
    other = await nc.subscribe("jobs.run", queue="other", cb=on_other)
    await nc.flush()

    await nc.publish("interop.plain", b"hello")
    await nc.publish("interop.header", b"data", headers={"X-Test": "yes"})
    await nc.flush()

    response = await nc.request("rpc.echo", b"ping", timeout=2)
    if response.data != b"echo:ping":
        raise AssertionError(f"unexpected RPC response: {response.data!r}")

    try:
        await nc.request("nobody.listening", b"", timeout=2)
    except NoRespondersError:
        pass
    else:
        raise AssertionError("request without responders did not raise NoRespondersError")

    limited_messages = []

    async def on_limited(message) -> None:
        limited_messages.append(message.data)

    limited = await nc.subscribe("limited", cb=on_limited)
    await limited.unsubscribe(limit=2)
    await nc.flush()

    for index in range(40):
        await nc.publish("jobs.run", f"job-{index:02}".encode())
    for index in range(3):
        await nc.publish("limited", str(index).encode())
    await nc.flush()
    await asyncio.sleep(0.15)

    if worker_counts["w1"] + worker_counts["w2"] != 40:
        raise AssertionError(f"workers did not receive exactly 40 jobs: {worker_counts}")
    if worker_counts["other"] != 40:
        raise AssertionError(f"other queue group did not receive 40 jobs: {worker_counts}")
    if len(limited_messages) != 2:
        raise AssertionError(f"auto-unsubscribe limit produced {limited_messages!r}")

    plain = [message for message in wildcard_messages if message.subject == "interop.plain"]
    with_header = [message for message in wildcard_messages if message.subject == "interop.header"]
    if len(plain) != 1 or plain[0].data != b"hello":
        raise AssertionError(f"plain wildcard delivery mismatch: {plain!r}")
    if len(with_header) != 1 or with_header[0].data != b"data":
        raise AssertionError(f"header wildcard delivery mismatch: {with_header!r}")
    if with_header[0].headers.get("X-Test") != "yes":
        raise AssertionError(f"header was not preserved: {with_header[0].headers!r}")

    await wildcard.unsubscribe()
    await reply_subscription.unsubscribe()
    await worker1.unsubscribe()
    await worker2.unsubscribe()
    await other.unsubscribe()
    await nc.flush()
    await nc.close()
    return {
        "nats_py_version": importlib.metadata.version("nats-py"),
        "wildcard_deliveries": len(wildcard_messages),
        "rpc_response": response.data.decode(),
        "no_responders": "NoRespondersError",
        "worker_counts": worker_counts,
        "other_count": worker_counts["other"],
        "limited_deliveries": len(limited_messages),
    }


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    port = free_port()
    with tempfile.TemporaryFile() as log:
        process = subprocess.Popen(
            [str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "interop-probe"],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            await wait_ready(port, process)
            summary = await exercise(port)
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
            log.seek(0)
            log_tail = log.read().decode(errors="replace")[-2000:]
    report = {"binary": str(binary), "passed": True, "summary": summary, "log_tail": log_tail}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(report["summary"], sort_keys=True))
    print(f"nats-py interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py interop result: FAIL: {error}", file=sys.stderr)
        raise
