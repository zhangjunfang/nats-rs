#!/usr/bin/env python3
"""Differential tests for S41 `/subsz` with JetStream enabled (dynamic $G only)."""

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
    # Reference internal account client cid is startup-order dependent (3/4);
    # the first external client is always 5. Canonicalize only cid<5 entries.
    for item in normalized.get("subscriptions_list", []):
        if item.get("cid") in (3, 4):
            item["cid"] = 4
    return normalized


def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    monitor_port = free_port()
    while monitor_port == port:
        monitor_port = free_port()
    log = (work_dir / f"{label}-subsz-js.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-m", str(monitor_port),
            "-n", "subsz-js-diff", "--jetstream", "--store_dir",
            str(work_dir / "subsz-js-store"),
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    events: list[Any] = []
    try:
        wait_port(monitor_port, process)
        time.sleep(0.1)

        def http(label_: str, path: str) -> None:
            client = http_client.HTTPConnection("127.0.0.1", monitor_port, timeout=3)
            try:
                client.request("GET", path)
                response = client.getresponse()
                raw = response.read().decode("utf-8", "replace")
                content_type = response.getheader("Content-Type", "")
                body: Any = normalize(json.loads(raw)) if response.status == 200 else raw
                events.append([label_, path, [response.status, content_type, body]])
            finally:
                client.close()

        for label_, path in [
            ("idle-stats", "/subsz?acc=$G"),
            ("idle-details", "/subsz?subs=1&acc=$G"),
            ("idle-page", "/subsz?subs=1&acc=$G&offset=1&limit=6"),
            ("idle-test-miss", "/subsz?subs=1&acc=$G&test=foo"),
            ("idle-offset-limit-defaults", "/subsz?acc=$G&offset=-3&limit=0"),
            ("idle-unknown", "/subsz?subs=1&acc=BAD"),
        ]:
            http(label_, path)

        class RawClient:
            def __init__(self) -> None:
                self.sock = socket.create_connection(("127.0.0.1", port), timeout=3)
                self.buffer = b""
                self.receive_until(b"\r\n")
                self.sock.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true}\r\n')

            def receive_until(self, marker: bytes) -> bytes:
                while marker not in self.buffer:
                    chunk = self.sock.recv(4096)
                    if not chunk:
                        raise RuntimeError("raw NATS client connection closed")
                    self.buffer += chunk
                index = self.buffer.index(marker) + len(marker)
                received, self.buffer = self.buffer[:index], self.buffer[index:]
                return received

            def command(self, data: bytes) -> bytes:
                self.sock.sendall(data + b"PING\r\n")
                return self.receive_until(b"PONG\r\n")

            def close(self) -> None:
                self.sock.close()

        client = RawClient()
        try:
            client.command(b"SUB foo 1\r\nSUB work q1 2\r\n")
            time.sleep(0.08)
            http("after-subs-stats", "/subsz?acc=$G")
            http("after-subs-details", "/subsz?subs=1&acc=$G")
            http("after-subs-page", "/subsz?subs=1&acc=$G&offset=4&limit=10")

            client.command(b"PUB foo 1\r\nx\r\n")
            time.sleep(0.08)
            http("after-first-pub-stats", "/subsz?acc=$G")
            http("after-first-pub-details", "/subsz?subs=1&acc=$G")
            http("after-first-pub-test-foo", "/subsz?subs=1&acc=$G&test=foo")
            http("after-first-pub-test-work", "/subsz?subs=1&acc=$G&test=work")

            client.command(b"PUB foo 1\r\ny\r\n")
            time.sleep(0.08)
            http("after-second-pub-stats", "/subsz?acc=$G")
            http("after-second-pub-details", "/subsz?subs=1&acc=$G")

            client.command(b"UNSUB 1\r\n")
            time.sleep(0.08)
            http("after-unsub-stats", "/subsz?acc=$G")
            http("after-unsub-details", "/subsz?subs=1&acc=$G")
        finally:
            client.close()
        time.sleep(0.25)
        http("after-close-stats", "/subsz?acc=$G")
        http("after-close-details", "/subsz?subs=1&acc=$G")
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
    work_dir = (args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-subsz-js-"))).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = run_suite(reference, work_dir, "reference")
    candidate_events = run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S41-monitoring-subsz-jetstream: {len(reference_events)} normalized events")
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
        "scenarios": [{
            "scenario": "S41-monitoring-subsz-jetstream",
            "equal": equal,
            "reference_events": len(reference_events),
            "candidate_events": len(candidate_events),
        }],
        "reference_transcript": reference_events,
        "candidate_transcript": candidate_events,
    }
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"report: {args.report}")
    print(f"subsz jetstream differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(main())
