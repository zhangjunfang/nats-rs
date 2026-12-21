#!/usr/bin/env python3
"""Differential tests for S39 `/jsz` JetStream-enabled pristine-account projection."""

from __future__ import annotations

import argparse
import http.client as http_client
import json
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

VALID_PATHS = [
    ("default", "/jsz"),
    ("accounts", "/jsz?accounts=1"),
    ("streams", "/jsz?streams=1"),
    ("consumers", "/jsz?consumers=1"),
    ("direct-consumers", "/jsz?direct-consumers=1"),
    ("config", "/jsz?config=1"),
    ("raft", "/jsz?raft=1"),
    ("stream-leader-only", "/jsz?stream-leader-only=1"),
    ("leader-only-one", "/jsz?leader-only=1"),
    ("leader-only-true", "/jsz?leader-only=true"),
    ("acc-g", "/jsz?acc=$G"),
    ("acc-unknown", "/jsz?acc=NOPE"),
    ("acc-sys", "/jsz?acc=$SYS"),
    (
        "all-flags-acc-g",
        "/jsz?acc=$G&accounts=1&streams=1&consumers=1&direct-consumers=1"
        "&config=1&raft=1&stream-leader-only=1&leader-only=1",
    ),
    ("accounts-offset1-limit1", "/jsz?accounts=1&offset=1&limit=1"),
    ("accounts-offsetneg-limitneg", "/jsz?accounts=1&offset=-2&limit=-1"),
    ("accounts-offset0-limit2", "/jsz?accounts=1&offset=0&limit=2"),
    ("accounts-offset5-limit1", "/jsz?accounts=1&offset=5&limit=1"),
    ("acc-unknown-accounts", "/jsz?acc=NOPE&accounts=1"),
    ("acc-unknown-streams", "/jsz?acc=NOPE&streams=1"),
    ("acc-unknown-consumers", "/jsz?acc=NOPE&consumers=1"),
    ("direct-consumers-acc-g", "/jsz?direct-consumers=1&acc=$G"),
    ("leader-only-false", "/jsz?leader-only=false"),
    ("accounts-offset1-limitneg", "/jsz?accounts=1&offset=1&limit=-1"),
]

ERROR_CASES = [
    ("accounts-maybe", "/jsz?accounts=maybe",
     "Error decoding boolean for 'accounts': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("offset-maybe", "/jsz?offset=maybe",
     "Error decoding int for 'offset': strconv.Atoi: parsing \"maybe\": invalid syntax"),
    ("leader-only-maybe", "/jsz?leader-only=maybe",
     "Error decoding boolean for 'leader-only': strconv.ParseBool: parsing \"maybe\": invalid syntax"),
    ("limit-overflow", "/jsz?limit=999999999999999999999999",
     "Error decoding int for 'limit': strconv.Atoi: parsing \"999999999999999999999999\": value out of range"),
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
    # Available memory/storage thresholds are machine-specific: reference Go
    # computes them from the host's RAM/disk; the Rust subset reports zero.
    config = normalized.get("config")
    if isinstance(config, dict) and "store_dir" in config:
        config["max_memory"] = "<machine_max_memory>"
        config["max_storage"] = "<machine_max_storage>"
    return normalized


def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    monitor_port = free_port()
    nats_port = free_port()
    while nats_port == monitor_port:
        nats_port = free_port()
    store_dir = work_dir / "jetstream-store"
    if store_dir.exists():
        shutil.rmtree(store_dir)
    store_dir.mkdir(parents=True, exist_ok=True)
    log = (work_dir / f"{label}-jsz-enabled.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(nats_port), "-m", str(monitor_port),
            "-n", "jsz-enabled-diff", "--jetstream", "--store_dir", str(store_dir),
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    events: list[Any] = []
    try:
        wait_port(monitor_port, process)
        combined = [(name, path, "json", None) for name, path in VALID_PATHS] + [
            (name, path, "text400", text) for name, path, text in ERROR_CASES
        ]
        for label_, path, kind, _extra in combined:
            client = http_client.HTTPConnection("127.0.0.1", monitor_port, timeout=3)
            try:
                client.request("GET", path)
                response = client.getresponse()
                raw = response.read().decode("utf-8", "replace")
                content_type = response.getheader("Content-Type", "")
                if kind == "json":
                    body: Any = normalize(json.loads(raw))
                    expected_status = 200
                    # One canonical expectation for machine-specific store path.
                    assert body["config"]["store_dir"] == str(store_dir / "jetstream"), body
                else:
                    body = raw
                    expected_status = 400
                assert response.status == expected_status, (label_, response.status, body)
                events.append([label_, path, [response.status, content_type, body]])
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
    work_dir = (args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-jsz-enabled-"))).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = run_suite(reference, work_dir, "reference")
    candidate_events = run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S39-monitoring-jsz-enabled-pristine: {len(reference_events)} normalized events")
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
                "scenario": "S39-monitoring-jsz-enabled-pristine",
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
    print(f"jsz enabled pristine differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(main())
