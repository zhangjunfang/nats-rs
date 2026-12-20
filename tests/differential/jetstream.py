#!/usr/bin/env python3
"""Differential tests for S13 JetStream Stream API and in-memory publishing."""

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


def normalize_config(config: dict[str, Any]) -> dict[str, Any]:
    return config


def normalize_state(state: dict[str, Any]) -> dict[str, Any]:
    result = {
        "messages": state.get("messages"),
        "first_seq": state.get("first_seq"),
        "last_seq": state.get("last_seq"),
        "consumer_count": state.get("consumer_count"),
        "num_subjects": state.get("num_subjects", 0),
        "bytes_nonzero": bool(state.get("bytes", 0)),
        "first_ts_present": state.get("first_ts") != "0001-01-01T00:00:00Z",
        "last_ts_present": state.get("last_ts") != "0001-01-01T00:00:00Z",
    }
    return result


def normalize_stream_response(raw: dict[str, Any], kind: str) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "config" in raw:
        result["config"] = normalize_config(raw["config"])
    if "state" in raw:
        result["state"] = normalize_state(raw["state"])
    if kind == "create":
        result["did_create"] = raw.get("did_create")
        result["created"] = "<time>"
        result["ts"] = "<time>"
        result["has_cluster"] = "cluster" in raw
    elif kind == "info":
        result["total"] = raw.get("total")
        result["offset"] = raw.get("offset")
        result["limit"] = raw.get("limit")
        result["created"] = "<time>"
        result["ts"] = "<time>"
        result["cluster"] = raw.get("cluster")
    elif kind == "error":
        result["error"] = raw.get("error")
        for key in ("total", "offset", "limit"):
            if key in raw:
                result[key] = raw[key]
    return result


def normalize_msg_get(raw: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {"type": raw.get("type")}
    if "message" in raw:
        message = raw["message"]
        result["message"] = {
            "subject": message.get("subject"),
            "seq": message.get("seq"),
            "data": message.get("data"),
            "has_hdrs": "hdrs" in message and bool(message.get("hdrs")),
            "time": "<time>",
        }
    if "error" in raw:
        result["error"] = raw["error"]
    return result


def normalize_account(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": raw.get("type"),
        "streams": raw.get("streams"),
        "consumers": raw.get("consumers"),
        "limits": raw.get("limits"),
        "has_api": isinstance(raw.get("api"), dict) and raw["api"].get("level") == 5,
    }


async def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    store_dir = work_dir / f"{label}-store"
    log_path = work_dir / f"{label}-jetstream.log"
    log = log_path.open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "js-diff",
            "--jetstream", "--store_dir", str(store_dir),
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
            async def request(subject: str, payload: bytes, headers=None) -> dict[str, Any]:
                message = await nc.request(subject, payload, timeout=3, headers=headers)
                return json.loads(message.data)

            account = await request("$JS.API.INFO", b"")
            events.append(["account-info", normalize_account(account)])

            config = {
                "name": "ORDERS",
                "subjects": ["orders.*"],
                "storage": "memory",
            }
            created = await request(
                "$JS.API.STREAM.CREATE.ORDERS", json.dumps(config).encode()
            )
            events.append(["stream-create", normalize_stream_response(created, "create")])

            info = await request("$JS.API.STREAM.INFO.ORDERS", b"{}")
            events.append(["stream-info-empty", normalize_stream_response(info, "info")])

            ack1 = await request("orders.new", b"hello")
            events.append(["publish-1", ack1])
            ack2 = await request("orders.urgent", b"world")
            events.append(["publish-2", ack2])
            ack3 = await request("orders.header", b"head", headers={"X-Test": "yes"})
            events.append(["publish-3-headers", ack3])

            info = await request("$JS.API.STREAM.INFO.ORDERS", b"{}")
            events.append(["stream-info-three", normalize_stream_response(info, "info")])
            first = await request("$JS.API.STREAM.MSG.GET.ORDERS", b'{"seq":1}')
            events.append(["msg-get-seq", normalize_msg_get(first)])
            last = await request(
                "$JS.API.STREAM.MSG.GET.ORDERS", b'{"last_by_subj":"orders.new"}'
            )
            events.append(["msg-get-last-by-subj", normalize_msg_get(last)])
            header = await request("$JS.API.STREAM.MSG.GET.ORDERS", b'{"seq":3}')
            events.append(["msg-get-headers", normalize_msg_get(header)])

            purged = await request("$JS.API.STREAM.PURGE.ORDERS", b"{}")
            events.append(["stream-purge", purged])
            info = await request("$JS.API.STREAM.INFO.ORDERS", b"{}")
            events.append(["stream-info-purged", normalize_stream_response(info, "info")])
            deleted = await request("$JS.API.STREAM.DELETE.ORDERS", b"{}")
            events.append(["stream-delete", deleted])
            missing = await request("$JS.API.STREAM.INFO.ORDERS", b"{}")
            events.append(["stream-info-missing", normalize_stream_response(missing, "error")])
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-js-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = await run_suite(reference, work_dir, "reference")
    candidate_events = await run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S13-jetstream-stream-api: {len(reference_events)} normalized events")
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
                "scenario": "S13-jetstream-stream-api",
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
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"report: {args.report}")
    print(f"JetStream differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main()))
