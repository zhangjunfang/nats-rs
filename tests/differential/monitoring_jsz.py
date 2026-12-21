#!/usr/bin/env python3
"""Differential tests for S38 `/jsz` JetStream-disabled projection and query validation."""

from __future__ import annotations

import argparse
import http.client as http_client
import json
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any


VALID_PATHS = [
    ("default", "/jsz"),
    (
        "all-flags",
        "/jsz?accounts=1&streams=1&consumers=1&direct-consumers=1&config=1"
        "&offset=-2&limit=-1&leader-only=0&raft=1&stream-leader-only=1",
    ),
    ("empty-values", "/jsz?accounts=&streams=&consumers=&direct-consumers=&config=&offset=&limit=&leader-only=&raft=&stream-leader-only="),
    ("acc-g", "/jsz?acc=$G"),
    ("acc-unknown", "/jsz?acc=NOPE"),
    ("acc-sys", "/jsz?acc=$SYS"),
    ("leader-false", "/jsz?leader-only=false"),
    ("bool-truthy-variants", "/jsz?raft=TRUE&stream-leader-only=0&accounts=t&streams=T"),
    ("offset-and-limit", "/jsz?offset=12&limit=34"),
    ("config-and-direct", "/jsz?config=true&direct-consumers=1"),
]

ERROR_CASES = [
    ("accounts-maybe", "/jsz?accounts=maybe",
     "Error decoding boolean for 'accounts': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("streams-maybe", "/jsz?streams=maybe",
     "Error decoding boolean for 'streams': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("consumers-maybe", "/jsz?consumers=maybe",
     "Error decoding boolean for 'consumers': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("direct-consumers-maybe", "/jsz?direct-consumers=maybe",
     "Error decoding boolean for 'direct-consumers': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("config-maybe", "/jsz?config=maybe",
     "Error decoding boolean for 'config': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("offset-maybe", "/jsz?offset=maybe",
     "Error decoding int for 'offset': strconv.Atoi: parsing \"maybe\": invalid syntax"),
    ("limit-maybe", "/jsz?limit=maybe",
     "Error decoding int for 'limit': strconv.Atoi: parsing \"maybe\": invalid syntax"),
    ("leader-only-maybe", "/jsz?leader-only=maybe",
     "Error decoding boolean for 'leader-only': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("raft-maybe", "/jsz?raft=maybe",
     "Error decoding boolean for 'raft': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("stream-leader-only-maybe", "/jsz?stream-leader-only=maybe",
     "Error decoding boolean for 'stream-leader-only': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("limit-overflow", "/jsz?limit=999999999999999999999999",
     "Error decoding int for 'limit': strconv.Atoi: parsing \"999999999999999999999999\": value out of range"),
    ("order-accounts-before-offset", "/jsz?accounts=maybe&offset=maybe",
     "Error decoding boolean for 'accounts': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("order-raft-before-stream-leader", "/jsz?raft=maybe&stream-leader-only=maybe",
     "Error decoding boolean for 'raft': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("leader-only-one", "/jsz?leader-only=1", "filtered response: not leader"),
    ("leader-only-true", "/jsz?leader-only=true", "filtered response: not leader"),
]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def wait_port(port: int, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited early with {process.returncode}")
        try:
            probe = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            probe.close()
            time.sleep(0.05)
            return
        except OSError:
            time.sleep(0.04)
    raise RuntimeError("server did not become ready")


def normalize(payload: dict[str, Any]) -> dict[str, Any]:
    normalized = json.loads(json.dumps(payload))
    normalized["server_id"] = "<server_id>"
    normalized["now"] = "<now>"
    return normalized


def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    monitor_port = free_port()
    nats_port = free_port()
    while nats_port == monitor_port:
        nats_port = free_port()
    log = (work_dir / f"{label}-jsz.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(nats_port), "-m", str(monitor_port),
            "-n", "jsz-disabled-diff",
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    events: list[Any] = []
    try:
        wait_port(monitor_port, process)
        for label_, path, kind, extra in (
            [("valid", p, "json", None) for _, p in VALID_PATHS]
            + [(name, path, "text400", text) for name, path, text in ERROR_CASES]
        ):
            # Keep original event labels from the path tables.
            if kind == "json":
                event_label = next(name for name, p in VALID_PATHS if p == path)
            else:
                event_label = label_
            client = http_client.HTTPConnection("127.0.0.1", monitor_port, timeout=3)
            try:
                client.request("GET", path)
                response = client.getresponse()
                raw = response.read().decode("utf-8", "replace")
                content_type = response.getheader("Content-Type", "")
                if kind == "json":
                    body: Any = normalize(json.loads(raw))
                    expected_status = 200
                else:
                    body = raw
                    expected_status = 400
                assert response.status == expected_status, (event_label, response.status, body)
                events.append([event_label, path, [response.status, content_type, body]])
            finally:
                client.close()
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


def main() -> int:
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-jsz-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = run_suite(reference, work_dir, "reference")
    candidate_events = run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S38-monitoring-jsz-disabled: {len(reference_events)} normalized events")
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
                "scenario": "S38-monitoring-jsz-disabled",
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
    print(f"jsz disabled differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(main())
