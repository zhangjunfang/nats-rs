#!/usr/bin/env python3
"""Official nats-py interop for S10 multi-user permissions."""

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


CONFIG_TEMPLATE = r'''
host: "127.0.0.1"
port: __PORT__
server_name: "interop-authz"
ping_interval: "120s"
authorization {
    timeout: 0.5
    users: [
        { user: "alice", password: "alicepw", permissions: {
            publish: { allow: ["pub.*", "req.>"], deny: ["pub.secret"] }
            subscribe: { allow: ["sub.*", "pub.*", "inbox.>"], deny: ["sub.secret"] }
        } }
        { user: "bob", password: "bobpw", permissions: { publish: ">", subscribe: ">" } }
    ]
}
'''


async def wait_for(predicate, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not reached before timeout")


async def exercise(binary: Path) -> dict[str, object]:
    port = free_port()
    with tempfile.TemporaryDirectory(prefix="nats-py-authz-") as temp_dir:
        config = Path(temp_dir) / "authorization.conf"
        config.write_text(CONFIG_TEMPLATE.replace("__PORT__", str(port)), encoding="utf-8")
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [str(binary), "-c", str(config)], stdout=log, stderr=subprocess.STDOUT
        )
        try:
            await wait_ready(port, process)

            errors: list[str] = []
            alice_messages: list[tuple[str, bytes]] = []

            async def on_error(error) -> None:
                errors.append(str(error))

            async def on_message(message) -> None:
                alice_messages.append((message.subject, message.data))

            alice = await nats.connect(
                servers=[f"nats://127.0.0.1:{port}"],
                user="alice",
                password="alicepw",
                error_cb=on_error,
                allow_reconnect=False,
                connect_timeout=2,
                max_reconnect_attempts=0,
            )
            await alice.subscribe("sub.*", cb=on_message)
            await alice.subscribe("pub.*", cb=on_message)
            await alice.flush()

            # Allowed publish and self delivery through the wildcard subscription.
            await alice.publish("pub.ok", b"allowed")
            await alice.flush()
            await wait_for(lambda: any(s == "pub.ok" and d == b"allowed" for s, d in alice_messages))

            # Denied publish is surfaced via error_cb, not delivered anywhere.
            await alice.publish("pub.secret", b"denied")
            await alice.flush()
            await wait_for(
                lambda: any(
                    'permissions violation for publish to "pub.secret"' in e.lower()
                    for e in errors
                )
            )

            # Denied subscription is surfaced via error_cb.
            await alice.subscribe("other", cb=on_message)
            await alice.flush()
            await wait_for(
                lambda: any(
                    'permissions violation for subscription to "other"' in e.lower()
                    for e in errors
                )
            )

            bob = await nats.connect(
                servers=[f"nats://127.0.0.1:{port}"],
                user="bob",
                password="bobpw",
                allow_reconnect=False,
                connect_timeout=2,
                max_reconnect_attempts=0,
            )
            await bob.publish("sub.ok", b"ok")
            await bob.publish("sub.secret", b"hidden")
            await bob.flush()
            await wait_for(lambda: any(s == "sub.ok" and d == b"ok" for s, d in alice_messages))
            await asyncio.sleep(0.12)
            if any(s == "sub.secret" for s, _ in alice_messages):
                raise AssertionError("denied wildcard delivery leak for sub.secret")
            if any(s == "pub.secret" for s, _ in alice_messages):
                raise AssertionError("denied publish was delivered")
            # Switching users/permissions through a manual second CONNECT is
            # covered by the raw differential suite; here we check normal close.
            await bob.close()
            await alice.close()
            return {
                "nats_py_version": importlib.metadata.version("nats-py"),
                "alice_messages": sorted(subject for subject, _ in alice_messages),
                "permission_errors": sorted(set(errors)),
                "denied_publish_delivered": False,
                "denied_delivery_leaked": False,
            }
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
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(summary, sort_keys=True))
    print(f"nats-py authorization interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py authorization interop result: FAIL: {error}", file=sys.stderr)
        raise
