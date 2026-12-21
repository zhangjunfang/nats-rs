#!/usr/bin/env python3
"""Differential tests for S37 `/subsz` aligned subset (JetStream off, default account)."""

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
    # Upstream assigns the four internal $G service-import subscriptions to
    # an internal account client whose numeric cid depends on goroutine
    # startup ordering (observed as 3 in a clean/loaded run and 4 locally),
    # while the first external client is always 5. Canonicalize only those
    # internal detail entries; all external client cids remain exact.
    for item in normalized.get("subscriptions_list", []):
        if item.get("subject", "").startswith("$SYS.REQ."):
            item["cid"] = 4
    return normalized


def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    monitor_port = free_port()
    while monitor_port == port:
        monitor_port = free_port()
    log = (work_dir / f"{label}-subsz.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-m", str(monitor_port),
            "-n", "subsz-diff",
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    events: list[Any] = []
    try:
        wait_port(monitor_port, process)

        def http(label_: str, path: str) -> None:
            client = http_client.HTTPConnection("127.0.0.1", monitor_port, timeout=3)
            try:
                client.request("GET", path)
                response = client.getresponse()
                raw = response.read().decode("utf-8", "replace")
                content_type = response.getheader("Content-Type", "")
                if response.status == 200:
                    body: Any = normalize(json.loads(raw))
                else:
                    body = raw
                events.append([label_, path, [response.status, content_type, body]])
            finally:
                client.close()

        # Pristine server: aggregate, per-account and detailed projections plus
        # query validation/echo before any client touches the sublists.
        for label_, path in [
            ("idle-aggregate", "/subsz"),
            ("idle-g", "/subsz?acc=$G"),
            ("idle-sys", "/subsz?acc=$SYS"),
            ("idle-g-subs", "/subsz?subs=1&acc=$G"),
            ("idle-g-subs-test-miss", "/subsz?subs=1&acc=$G&test=foo"),
            ("unknown-acc", "/subsz?acc=BAD"),
            ("unknown-acc-subs-offset-limit", "/subsz?subs=1&acc=BAD&offset=3&limit=2"),
            ("offset-negative-limit-zero", "/subsz?acc=$G&offset=-3&limit=0"),
            ("offset-positive-limit-negative", "/subsz?acc=$G&offset=7&limit=-2"),
            ("offset-and-limit", "/subsz?acc=$G&offset=2&limit=2"),
            ("subs-empty", "/subsz?subs=&acc=$G"),
            ("offset-empty-limit-empty", "/subsz?offset=&limit=&acc=$G"),
            ("test-valid-without-subs", "/subsz?test=foo&acc=$G"),
            ("encoded-acc-and-subs", "/subsz?acc=%24G&subs=0"),
            ("subs-maybe", "/subsz?subs=maybe&acc=$G"),
            ("offset-maybe", "/subsz?offset=maybe&acc=$G"),
            ("limit-maybe", "/subsz?limit=maybe&acc=$G"),
            ("limit-overflow", "/subsz?limit=999999999999999999999999&acc=$G"),
            ("test-wildcard-invalid", "/subsz?test=foo.*&acc=$G"),
            ("test-empty-token-invalid", "/subsz?test=foo..bar&acc=$G"),
        ]:
            http(label_, path)

        class RawClient:
            def __init__(self) -> None:
                self.sock = socket.create_connection(("127.0.0.1", port), timeout=3)
                self.buffer = b""
                self.receive_until(b"\r\n")
                self.sock.sendall(
                    b'CONNECT {"verbose":false,"pedantic":false,"headers":true}\r\n'
                )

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
            client.command(
                b"SUB foo 1\r\nSUB foo 2\r\nSUB foo 10\r\nSUB bar.* 3\r\n"
                b"UNSUB 1 2\r\nUNSUB 2 5\r\n"
            )
            time.sleep(0.1)
            for label_, path in [
                ("after-subs-stats", "/subsz?acc=$G"),
                ("after-subs-details", "/subsz?subs=1&acc=$G"),
                ("after-subs-test-foo", "/subsz?subs=1&acc=$G&test=foo"),
                ("after-subs-test-bar-x", "/subsz?subs=1&acc=$G&test=bar.x"),
                ("after-subs-test-nomatch", "/subsz?subs=1&acc=$G&test=nomatch"),
                ("after-subs-offset4-limit2", "/subsz?subs=true&acc=$G&offset=4&limit=2"),
                ("after-subs-offset1-limit2", "/subsz?subs=1&acc=$G&offset=1&limit=2"),
                ("after-subs-offset99-limit2", "/subsz?subs=1&acc=$G&offset=99&limit=2"),
                ("after-subs-offsetneg-limitneg", "/subsz?subs=1&acc=$G&offset=-5&limit=-1"),
                ("after-subs-encoded-test", "/subsz?subs=1&acc=$G&test=bar%2Ex"),
                ("after-subs-unknown-acc", "/subsz?subs=1&acc=BAD"),
            ]:
                http(label_, path)

            client.command(b"PUB foo 1\r\nx\r\n")
            time.sleep(0.08)
            http("after-first-foo-stats", "/subsz?acc=$G")
            http("after-first-foo-details", "/subsz?subs=1&acc=$G")

            client.command(b"PUB foo 1\r\ny\r\n")
            time.sleep(0.08)
            http("after-auto-unsub-details", "/subsz?subs=1&acc=$G")
            http("after-auto-unsub-stats", "/subsz?acc=$G")

            client.command(b"PUB bar.x 1\r\nz\r\n")
            time.sleep(0.08)
            http("after-bar-pub-details", "/subsz?subs=1&acc=$G")
            http("after-bar-pub-filtered", "/subsz?subs=1&acc=$G&test=bar.x")

            client.command(b"UNSUB 10 100\r\n")
            time.sleep(0.08)
            http("after-unsub-max100-offset4", "/subsz?subs=1&acc=$G&offset=4&limit=10")
        finally:
            client.close()
        time.sleep(0.25)
        http("after-disconnect-stats", "/subsz?acc=$G")
        http("after-disconnect-details", "/subsz?subs=1&acc=$G")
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-subsz-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = run_suite(reference, work_dir, "reference")
    candidate_events = run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S37-monitoring-subsz: {len(reference_events)} normalized events")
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
                "scenario": "S37-monitoring-subsz",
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
    print(f"subsz differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(main())
