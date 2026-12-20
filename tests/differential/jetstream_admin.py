#!/usr/bin/env python3
"""Differential tests for S17 JetStream stream update/list/names and message delete."""

from __future__ import annotations

import argparse
import asyncio
import json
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


def normalize_state(state: dict[str, Any]) -> dict[str, Any]:
    return {
        "messages": state.get("messages"),
        "first_seq": state.get("first_seq"),
        "last_seq": state.get("last_seq"),
        "consumer_count": state.get("consumer_count"),
        "num_subjects": state.get("num_subjects", 0),
        "num_deleted": state.get("num_deleted", 0),
        "bytes_nonzero": bool(state.get("bytes", 0)),
        "first_ts_present": state.get("first_ts") != "0001-01-01T00:00:00Z",
        "last_ts_present": state.get("last_ts") != "0001-01-01T00:00:00Z",
    }


def normalize_stream(raw: dict[str, Any], kind: str) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "error" in raw:
        result["error"] = raw.get("error")
        for key in ("total", "offset", "limit"):
            if key in raw:
                result[key] = raw[key]
        return result
    result["config"] = raw.get("config")
    result["created"] = "<time>"
    result["ts"] = "<time>"
    result["state"] = normalize_state(raw.get("state") or {})
    if kind == "info":
        for key in ("total", "offset", "limit"):
            result[key] = raw.get(key)
        result["cluster"] = raw.get("cluster")
    return result


def normalize_list(raw: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "error" in raw:
        result["error"] = raw.get("error")
        for key in ("total", "offset", "limit"):
            if key in raw:
                result[key] = raw[key]
        return result
    for key in ("total", "offset", "limit"):
        result[key] = raw.get(key)
    result["streams"] = [
        {
            "config": item.get("config"),
            "created": "<time>",
            "ts": "<time>",
            "state": normalize_state(item.get("state") or {}),
        }
        for item in raw.get("streams", [])
    ]
    return result


def normalize_names(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": raw.get("type"),
        "total": raw.get("total"),
        "offset": raw.get("offset"),
        "limit": raw.get("limit"),
        "streams": raw.get("streams"),
    }


def normalize_msg_get(raw: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "message" in raw:
        result["message"] = {
            "subject": raw["message"].get("subject"),
            "seq": raw["message"].get("seq"),
            "data": raw["message"].get("data"),
            "time": "<time>",
        }
    if "error" in raw:
        result["error"] = raw["error"]
    return result


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    log = (work_dir / f"{label}-jetstream-admin.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-admin-diff",
            "--jetstream", "--store_dir", str(work_dir / f"{label}-admin-store"),
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    events: list[Any] = []
    try:
        await wait_port(port, process)
        nc = await nats.connect(
            servers=[f"nats://127.0.0.1:{port}"],
            allow_reconnect=False,
            connect_timeout=3,
            max_reconnect_attempts=0,
        )
        try:
            async def request(subject: str, payload: Any) -> dict[str, Any]:
                body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                message = await nc.request(subject, body, timeout=3)
                return json.loads(message.data)

            for config in [
                {"name": "ORDERS", "subjects": ["orders.*"], "storage": "memory"},
                {"name": "AUDIT", "subjects": ["audit.*"], "storage": "memory"},
            ]:
                created = await request(
                    f"$JS.API.STREAM.CREATE.{config['name']}", config
                )
                assert created["did_create"] is True
            for subject, payload in [
                ("orders.new", b"hello"),
                ("orders.urgent", b"world"),
                ("orders.new", b"again"),
            ]:
                ack = await nc.request(subject, payload, timeout=3)
                assert json.loads(ack.data)["stream"] == "ORDERS"

            update = await request(
                "$JS.API.STREAM.UPDATE.ORDERS",
                {
                    "name": "ORDERS",
                    "subjects": ["orders.*"],
                    "max_msgs": 100,
                    "description": "updated",
                    "storage": "memory",
                },
            )
            events.append(["stream-update", normalize_stream(update, "update")])
            listing = await request("$JS.API.STREAM.LIST", {})
            events.append(["stream-list", normalize_list(listing)])
            listing = await request("$JS.API.STREAM.LIST", {"offset": 1})
            events.append(["stream-list-offset-1", normalize_list(listing)])
            names = await request("$JS.API.STREAM.NAMES", {})
            events.append(["stream-names", normalize_names(names)])
            names = await request("$JS.API.STREAM.NAMES", {"offset": 1})
            events.append(["stream-names-offset-1", normalize_names(names)])
            deleted = await request("$JS.API.STREAM.MSG.DELETE.ORDERS", {"seq": 2})
            events.append(["msg-delete-2", deleted])
            info = await request("$JS.API.STREAM.INFO.ORDERS", {})
            events.append(["stream-info-after-delete", normalize_stream(info, "info")])
            missing = await request("$JS.API.STREAM.MSG.GET.ORDERS", {"seq": 2})
            events.append(["msg-get-deleted-error", normalize_msg_get(missing)])
            remaining = await request("$JS.API.STREAM.MSG.GET.ORDERS", {"seq": 3})
            events.append(["msg-get-seq-3", normalize_msg_get(remaining)])
            await nc.close()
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
    return events


async def async_main() -> int:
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-admin-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S17-jetstream-admin: {len(reference_events)} normalized events")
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
                "scenario": "S17-jetstream-admin",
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
    print(f"JetStream admin differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
