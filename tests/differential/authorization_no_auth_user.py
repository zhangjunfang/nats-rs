#!/usr/bin/env python3
"""Differential tests for S30 no_auth_user fallback, permissions, INFO and config validation."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import re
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


async def wait_port(port: int, process: subprocess.Popen[bytes]) -> bool:
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if process.poll() is not None:
            return False
        try:
            probe = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            probe.close()
            await asyncio.sleep(0.05)
            return True
        except OSError:
            await asyncio.sleep(0.04)
    return False


def config_text(port: int, no_auth_user: str | None, users: list[dict[str, Any]] | None) -> str:
    body = ""
    if users:
        entries = []
        for user in users:
            entries.append(json.dumps(user))
        body = "authorization { users: [\n" + "\n".join(entries) + "\n] }\n"
    if no_auth_user is not None:
        body += f'no_auth_user: "{no_auth_user}"\n'
    return f'host: "127.0.0.1"\nport: {port}\nserver_name: "noauth-diff"\n' + body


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


async def start_and_exercise(binary: Path, work_dir: Path, label: str) -> list[Any]:
    events: list[Any] = []
    port = free_port()
    config = work_dir / f"{label}-noauth.conf"
    config.write_text(config_text(port, "guest", USERS), encoding="utf-8")
    log = (work_dir / f"{label}-noauth.log").open("wb")
    process = subprocess.Popen([str(binary), "-c", str(config)], stdout=log, stderr=subprocess.STDOUT)
    try:
        assert await wait_port(port, process)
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
            events.append(
                [
                    "info-noauth-auth-required",
                    nc._server_info.get("auth_required", "<absent>"),
                    nc._server_info.get("max_payload"),
                ]
            )
            errors.clear()
            await nc.publish("guest.ok", b"hi")
            await nc.flush()
            await asyncio.sleep(0.1)
            events.append(["noauth-guest-publish", len(errors)])

            errors.clear()
            await nc.publish("alice.x", b"no")
            await nc.flush()
            await asyncio.sleep(0.15)
            events.append(
                [
                    "noauth-alice-publish-denied",
                    any('permissions violation for publish to "alice.x"' in e.lower() for e in errors),
                ]
            )

            errors.clear()
            await nc.subscribe("guest.>")
            await nc.flush()
            await asyncio.sleep(0.1)
            events.append(["noauth-guest-subscribe", len(errors)])

            errors.clear()
            await nc.subscribe("alice.>")
            await nc.flush()
            await asyncio.sleep(0.15)
            events.append(
                [
                    "noauth-alice-subscribe-denied",
                    any('permissions violation for subscription to "alice.>"' in e.lower() for e in errors),
                ]
            )
        finally:
            await nc.close()

        for tag, kwargs, publish_subject in [
            ("guest-creds", {"user": "guest", "password": "guestpw"}, "guest.ok"),
            ("alice-creds", {"user": "alice", "password": "secret"}, "alice.ok"),
        ]:
            nc2 = await nats.connect(
                servers=[f"nats://127.0.0.1:{port}"],
                allow_reconnect=False,
                connect_timeout=2,
                max_reconnect_attempts=0,
                **kwargs,
            )
            try:
                errors.clear()
                await nc2.publish(publish_subject, b"ok")
                await nc2.flush()
                await asyncio.sleep(0.1)
                events.append([tag, nc2._server_info.get("auth_required", "<absent>"), len(errors)])
            finally:
                await nc2.close()

        for tag, kwargs in [
            ("guest-wrong-password", {"user": "guest", "password": "wrong"}),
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
                events.append([tag, "unexpected-success"])
            except Exception as error:
                events.append([tag, "auth-error", "Authorization Violation" in str(error)])
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=2)
        log.close()

    for name, no_auth, users in [
        ("nousers", "guest", None),
        ("missing", "missing", USERS),
    ]:
        bad_port = free_port()
        bad_config = work_dir / f"{label}-noauth-{name}.conf"
        bad_config.write_text(config_text(bad_port, no_auth, users), encoding="utf-8")
        bad_log = work_dir / f"{label}-noauth-{name}.log"
        with bad_log.open("wb") as handle:
            bad = subprocess.run(
                [str(binary), "-c", str(bad_config)],
                stdout=handle,
                stderr=subprocess.STDOUT,
                timeout=5,
                check=False,
            )
        text = bad_log.read_text(encoding="utf-8", errors="replace")
        message = ""
        for line in text.splitlines():
            match = re.match(r"^(?:nats-server|nats-rs): (.*)$", line)
            if match:
                message = match.group(1)
                break
        events.append(["config-" + name, bad.returncode != 0, message])
    return events


async def async_main() -> int:
    logging.getLogger("nats").setLevel(logging.CRITICAL)
    parser = argparse.ArgumentParser()
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args()
    reference = args.reference.resolve()
    candidate = args.candidate.resolve()
    for path in (reference, candidate):
        if not path.is_file():
            parser.error(f"server binary does not exist: {path}")
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-noauth-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await start_and_exercise(reference, work_dir, "reference")
    candidate_events = await start_and_exercise(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S30-authorization-no-auth-user: {len(reference_events)} normalized events")
    else:
        print("[DIFF]", file=sys.stderr)
        for index in range(max(len(reference_events), len(candidate_events))):
            a = reference_events[index] if index < len(reference_events) else "<missing>"
            b = candidate_events[index] if index < len(candidate_events) else "<missing>"
            if a != b:
                print(f"  at {index}: reference={a!r}\n           candidate={b!r}", file=sys.stderr)
                break
    report = {
        "reference": str(reference),
        "candidate": str(candidate),
        "target_nats_server": "v2.15.4",
        "passed": equal,
        "scenarios": [
            {
                "scenario": "S30-authorization-no-auth-user",
                "equal": equal,
                "reference_events": len(reference_events),
                "candidate_events": len(candidate_events),
            }
        ],
        "reference_transcript": reference_events,
        "candidate_transcript": candidate_events,
    }
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        print(f"report: {args.report}")
    print(f"no_auth_user differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
