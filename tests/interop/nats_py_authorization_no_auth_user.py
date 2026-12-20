#!/usr/bin/env python3
"""Official nats-py interop for v0.23 no_auth_user fallback, permissions, INFO and validation."""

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


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


async def wait_port(port: int, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 5.0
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


USERS = [
    {
        "user": "guest",
        "password": "guestpw",
        "permissions": {
            "publish": {"allow": ["guest.>"]},
            "subscribe": {"allow": ["guest.>"]},
        },
    },
    {
        "user": "alice",
        "password": "secret",
        "permissions": {"publish": ["alice.>"], "subscribe": ["alice.>"]},
    },
]


def config_text(port: int, no_auth_user: str | None, users: list[dict[str, Any]] | None) -> str:
    body = ""
    if users:
        body = "authorization { users: [\n" + "\n".join(json.dumps(u) for u in users) + "\n] }\n"
    if no_auth_user is not None:
        body += f'no_auth_user: "{no_auth_user}"\n'
    return f'host: "127.0.0.1"\nport: {port}\nserver_name: "interop-noauth"\n' + body


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-noauth-") as temp_dir:
        work = Path(temp_dir)
        port = free_port()
        config = work / "valid.conf"
        config.write_text(config_text(port, "guest", USERS), encoding="utf-8")
        log = tempfile.TemporaryFile()
        process = subprocess.Popen([str(binary), "-c", str(config)], stdout=log, stderr=subprocess.STDOUT)
        try:
            await wait_port(port, process)
            errors: list[str] = []

            async def error_cb(error: Exception) -> None:
                errors.append(str(error))

            nc = await nats.connect(
                servers=[f"nats://127.0.0.1:{port}"],
                allow_reconnect=False,
                connect_timeout=2,
                max_reconnect_attempts=0,
                error_cb=error_cb,
            )
            try:
                assert "auth_required" not in nc._server_info, nc._server_info
                await nc.publish("guest.ok", b"hi")
                await nc.flush()
                await asyncio.sleep(0.1)
                assert not errors, errors
                errors.clear()
                await nc.publish("alice.x", b"no")
                await nc.flush()
                await asyncio.sleep(0.15)
                assert any(
                    'permissions violation for publish to "alice.x"' in e.lower() for e in errors
                ), errors
                errors.clear()
                await nc.subscribe("guest.>")
                await nc.flush()
                await asyncio.sleep(0.1)
                assert not errors, errors
                errors.clear()
                await nc.subscribe("alice.>")
                await nc.flush()
                await asyncio.sleep(0.15)
                assert any(
                    'permissions violation for subscription to "alice.>"' in e.lower()
                    for e in errors
                ), errors
            finally:
                await nc.close()

            for tag, kwargs, subject in [
                ("guest", {"user": "guest", "password": "guestpw"}, "guest.ok"),
                ("alice", {"user": "alice", "password": "secret"}, "alice.ok"),
            ]:
                explicit = await nats.connect(
                    servers=[f"nats://127.0.0.1:{port}"],
                    allow_reconnect=False,
                    connect_timeout=2,
                    max_reconnect_attempts=0,
                    **kwargs,
                )
                try:
                    errors.clear()
                    await explicit.publish(subject, b"ok")
                    await explicit.flush()
                    await asyncio.sleep(0.1)
                    assert not errors, (tag, errors)
                finally:
                    await explicit.close()

            bad_results = []
            for tag, kwargs in [
                ("wrong-password", {"user": "guest", "password": "wrong"}),
                ("unknown-user", {"user": "nobody", "password": "x"}),
            ]:
                try:
                    bad = await nats.connect(
                        servers=[f"nats://127.0.0.1:{port}"],
                        allow_reconnect=False,
                        connect_timeout=2,
                        max_reconnect_attempts=0,
                        **kwargs,
                    )
                    await bad.close()
                    raise AssertionError(f"{tag} unexpectedly authenticated")
                except nats.errors.Error as error:
                    assert "Authorization Violation" in str(error), (tag, error)
                    bad_results.append([tag, "Authorization Violation"])
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
            log.close()

        validation = []
        for name, no_auth, users in [("nousers", "guest", None), ("missing", "missing", USERS)]:
            bad_port = free_port()
            bad_config = work / f"{name}.conf"
            bad_config.write_text(config_text(bad_port, no_auth, users), encoding="utf-8")
            result = subprocess.run(
                [str(binary), "-c", str(bad_config)],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            output = result.stdout + result.stderr
            expected = (
                'no_auth_user: "guest" present, but users/nkeys are not defined'
                if name == "nousers"
                else 'no_auth_user: "missing" not present as user or nkey in authorization block or account configuration'
            )
            assert result.returncode != 0, (name, result.returncode, output)
            assert expected in output, (name, output)
            validation.append({"config": name, "failed": True, "message": expected})

        return {
            "nats_py_version": importlib.metadata.version("nats-py"),
            "auth_required_in_info": "absent",
            "no_credentials_guest_permissions": {
                "publish_guest_ok": True,
                "publish_alice_denied": True,
                "subscribe_guest_ok": True,
                "subscribe_alice_denied": True,
            },
            "explicit_guest_and_alice_ok": True,
            "bad_credentials": bad_results,
            "config_validation": validation,
        }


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
    print(f"nats-py no_auth_user authorization interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py no_auth_user authorization interop result: FAIL: {error}", file=sys.stderr)
        raise
