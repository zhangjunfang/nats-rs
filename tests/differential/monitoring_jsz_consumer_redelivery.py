#!/usr/bin/env python3
"""Differential tests for S44 jsz consumer_detail: NAK redelivery, delivered/ack_floor last_active and num_redelivered."""

from __future__ import annotations

import argparse
import http.client as http_client
import json
import re
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$")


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
            time.sleep(0.1)
            return
        except OSError:
            time.sleep(0.04)
    raise RuntimeError("server did not become ready")


def normalize(value: Any, key: str = "") -> Any:
    if isinstance(value, str):
        return "<timestamp>" if TIMESTAMP.match(value) else value
    if isinstance(value, dict):
        result = {name: normalize(child, name) for name, child in value.items()}
        if key == "":
            result["server_id"] = "<server_id>"
            result["now"] = "<now>"
        for config_key in ("config",):
            config = result.get(config_key)
            if isinstance(config, dict):
                if "max_memory" in config and "max_storage" in config:
                    config["max_memory"] = "<machine_max_memory>"
                    config["max_storage"] = "<machine_max_storage>"
                if "store_dir" in config:
                    config["store_dir"] = "<store_dir>"
        if isinstance(result.get("account_details"), list):
            for detail in result["account_details"]:
                if not isinstance(detail, dict):
                    continue
                if isinstance(detail.get("stream_detail"), list):
                    detail["stream_detail"].sort(key=lambda item: item.get("name", ""))
                    for stream in detail["stream_detail"]:
                        if isinstance(stream.get("consumer_detail"), list):
                            stream["consumer_detail"].sort(key=lambda item: item.get("name", ""))
        return result
    if isinstance(value, list):
        return [normalize(item, key) for item in value]
    return value


def run_suite(binary: Path, work_dir: Path, label: str) -> list[Any]:
    port = free_port()
    monitor_port = free_port()
    while monitor_port == port:
        monitor_port = free_port()
    log = (work_dir / f"{label}-jsz-redelivery.log").open("wb")
    process = subprocess.Popen(
        [
            str(binary), "-a", "127.0.0.1", "-p", str(port), "-m", str(monitor_port),
            "-n", "jsz-redelivery-diff", "--jetstream", "--store_dir",
            str(work_dir / "jsz-redelivery-store"),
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
                body: Any = normalize(json.loads(raw)) if response.status == 200 else raw
                events.append([label_, path, [response.status, content_type, body]])
            finally:
                client.close()

        class RawClient:
            def __init__(self) -> None:
                self.sock = socket.create_connection(("127.0.0.1", port), timeout=3)
                self.buffer = b""
                self.sid = 0
                self.readline()
                self.sock.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true}\r\n')

            def readline(self) -> bytes:
                while b"\r\n" not in self.buffer:
                    chunk = self.sock.recv(65536)
                    if not chunk:
                        raise RuntimeError("raw NATS connection closed")
                    self.buffer += chunk
                line, self.buffer = self.buffer.split(b"\r\n", 1)
                return line

            def read_payload(self, length: int) -> bytes:
                while len(self.buffer) < length + 2:
                    chunk = self.sock.recv(65536)
                    if not chunk:
                        raise RuntimeError("raw NATS payload closed")
                    self.buffer += chunk
                data = self.buffer[:length]
                self.buffer = self.buffer[length + 2 :]
                return data

            def next_inbox(self) -> tuple[str, int]:
                self.sid += 1
                inbox = f"_INBOX.cons.{self.sid}"
                self.sock.sendall(f"SUB {inbox} {self.sid}\r\n".encode())
                return inbox, self.sid

            def request(self, subject: str, payload: Any) -> Any:
                body = json.dumps(payload, separators=(",", ":")).encode()
                inbox, sid = self.next_inbox()
                self.sock.sendall(
                    f"PUB {subject} {inbox} {len(body)}\r\n".encode() + body + b"\r\n"
                )
                while True:
                    line = self.readline()
                    if line.startswith(b"MSG ") and line.split()[2] == str(sid).encode():
                        length = int(line.split()[-1])
                        return json.loads(self.read_payload(length))

            def publish(self, subject: str, data: bytes) -> None:
                self.sock.sendall(f"PUB {subject} {len(data)}\r\n".encode() + data + b"\r\n")
                self.sock.sendall(b"PING\r\n")
                while self.readline() != b"PONG":
                    pass

            def pull_next(self) -> tuple[str, bytes]:
                inbox, sid = self.next_inbox()
                body = b'{"batch":1}'
                self.sock.sendall(
                    f"PUB $JS.API.CONSUMER.MSG.NEXT.ORDERS.C1 {inbox} {len(body)}\r\n".encode()
                    + body + b"\r\n"
                )
                while True:
                    line = self.readline()
                    if not line.startswith(b"MSG "):
                        continue
                    parts = line.split()
                    if parts[2] != str(sid).encode():
                        continue
                    reply = parts[3].decode()
                    payload = self.read_payload(int(parts[-1]))
                    return reply, payload

            def ack(self, reply: str) -> None:
                self.publish(reply, b"")

            def close(self) -> None:
                self.sock.close()

        client = RawClient()
        try:
            created = client.request(
                "$JS.API.STREAM.CREATE.ORDERS",
                {"name": "ORDERS", "subjects": ["orders.>"], "storage": "memory"},
            )
            assert created.get("did_create") is True, created
            client.publish("orders.new", b"hello")
            client.publish("orders.new", b"world!!")
            consumer = client.request(
                "$JS.API.CONSUMER.CREATE.ORDERS.C1",
                {
                    "stream_name": "ORDERS",
                    "config": {
                        "durable_name": "C1", "ack_policy": "explicit",
                        "filter_subject": "orders.>",
                    },
                },
            )
            assert consumer["name"] == "C1", consumer

            http("after-create-consumers", "/jsz?consumers=1")
            ack_reply, payload = client.pull_next()
            assert payload == b"hello", payload
            assert ack_reply.startswith("$JS.ACK.ORDERS.C1."), ack_reply
            http("after-first-delivery", "/jsz?consumers=1")

            client.publish(ack_reply, b"-NAK")
            http("after-nak-before-redelivery", "/jsz?consumers=1")

            redelivery_reply, redelivery_payload = client.pull_next()
            assert redelivery_payload == b"hello", redelivery_payload
            assert redelivery_reply.startswith("$JS.ACK.ORDERS.C1.2.1.2."), redelivery_reply
            http("after-nak-redelivery", "/jsz?consumers=1")
            http("after-nak-redelivery-config", "/jsz?consumers=1&config=1")

            client.ack(redelivery_reply)
            http("after-ack-redelivery", "/jsz?consumers=1")

            second_reply, second_payload = client.pull_next()
            assert second_payload == b"world!!", second_payload
            assert second_reply.startswith("$JS.ACK.ORDERS.C1.1.2.3."), second_reply
            http("after-second-delivery", "/jsz?consumers=1")
            client.ack(second_reply)
            http("after-ack-second", "/jsz?consumers=1")
            http("after-ack-second-streams-consumers-config", "/jsz?streams=1&consumers=1&config=1")
        finally:
            client.close()
        time.sleep(0.1)
        http("after-disconnect-consumers", "/jsz?consumers=1")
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
    work_dir = (args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-jsz-consumer-"))).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_events = run_suite(reference, work_dir, "reference")
    candidate_events = run_suite(candidate, work_dir, "candidate")
    equal = reference_events == candidate_events
    if equal:
        print(f"[PASS] S44-monitoring-jsz-consumer-redelivery: {len(reference_events)} normalized events")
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
            "scenario": "S44-monitoring-jsz-consumer-redelivery",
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
    print(f"jsz consumer redelivery differential result: {'PASS' if equal else 'FAIL'}")
    return 0 if equal else 1


if __name__ == "__main__":
    raise SystemExit(main())
