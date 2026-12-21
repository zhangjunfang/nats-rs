#!/usr/bin/env python3
"""HTTP interop for S34-S36 accountz detail and dynamic sublist stats (JetStream off)."""

from __future__ import annotations

import argparse
import http.client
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
    result = json.loads(json.dumps(payload))
    result["server_id"] = "<server_id>"
    result["now"] = "<now>"
    detail = result["account_detail"]
    detail["update_time"] = "<update_time>"
    detail["imports"] = sorted(
        detail["imports"], key=lambda item: (item.get("to", ""), item.get("subject", ""))
    )
    if "exports" in detail:
        detail["exports"] = sorted(detail["exports"], key=lambda item: item.get("subject", ""))
    return result


def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="accountz-detail-") as temp_dir:
        port = free_port()
        monitor_port = free_port()
        while monitor_port == port:
            monitor_port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-m", str(monitor_port),
                "-n", "interop-accountz-detail",
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_port(monitor_port, process)
            checks = []
            for path in [
                "/accountz?acc=$G", "/accountz?acc=$G&include_unused=true",
                "/accountz?acc=$SYS", "/accountz?acc=$SYS&include_unused=true",
            ]:
                client = http.client.HTTPConnection("127.0.0.1", monitor_port, timeout=3)
                try:
                    client.request("GET", path)
                    response = client.getresponse()
                    raw = response.read().decode("utf-8", "replace")
                    content_type = response.getheader("Content-Type", "")
                    assert response.status == 200, (path, response.status, raw)
                    assert content_type.startswith("application/json"), (path, content_type)
                    payload = json.loads(raw)
                    assert isinstance(payload["server_id"], str) and payload["server_id"]
                    assert isinstance(payload["now"], str) and payload["now"].endswith("Z")
                    normalized = normalize(payload)
                    detail = normalized["account_detail"]
                    assert normalized["system_account"] == "$SYS", normalized
                    assert detail["expired"] is False, normalized
                    assert detail["complete"] is True, normalized
                    assert detail["jetstream_enabled"] is False, normalized
                    assert detail["leafnode_connections"] == 0, normalized
                    assert detail["client_connections"] == 0, normalized
                    if "acc=$G" in path:
                        assert detail["account_name"] == "$G", normalized
                        assert detail["subscriptions"] == 4, normalized
                        assert detail["name_tag"] == "$G", normalized
                        assert detail["sublist_stats"] == {
                            "num_subscriptions": 4, "num_cache": 0, "num_inserts": 4,
                            "num_removes": 0, "num_matches": 0, "cache_hit_rate": 0,
                            "max_fanout": 0, "avg_fanout": 0,
                        }, normalized
                        assert len(detail["imports"]) == 4, normalized
                        assert {item["to"] for item in detail["imports"]} == {
                            "$SYS.REQ.ACCOUNT.PING.STATZ", "$SYS.REQ.USER.INFO",
                            "$SYS.REQ.ACCOUNT.PING.CONNZ", "$SYS.REQ.SERVER.PING.CONNZ",
                        }, normalized
                    else:
                        assert detail["account_name"] == "$SYS", normalized
                        assert detail["is_system"] is True, normalized
                        assert detail["subscriptions"] == 56, normalized
                        assert detail["name_tag"] == "$SYS", normalized
                        assert detail["sublist_stats"] == {
                            "num_subscriptions": 56, "num_cache": 4, "num_inserts": 56,
                            "num_removes": 0, "num_matches": 5, "cache_hit_rate": 0.2,
                            "max_fanout": 1, "avg_fanout": 0.75,
                        }, normalized
                        assert len(detail["imports"]) == 1, normalized
                        assert detail["imports"][0]["to"] == "$SYS.REQ.USER.INFO", normalized
                        assert detail["imports"][0]["share"] is True, normalized
                        assert len(detail["exports"]) == 4, normalized
                        assert {item["subject"] for item in detail["exports"]} == {
                            "$SYS.REQ.ACCOUNT.*.CONNZ", "$SYS.REQ.ACCOUNT.*.STATZ",
                            "$SYS.DEBUG.SUBSCRIBERS", "$SYS.REQ.USER.*.INFO",
                        }, normalized
                    checks.append({"path": path, "status": 200, "detail": normalized})
                finally:
                    client.close()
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

            def record_g(
                label: str, clients: int, subscriptions: int, expected: dict[str, Any]
            ) -> None:
                client = http.client.HTTPConnection("127.0.0.1", monitor_port, timeout=3)
                try:
                    client.request("GET", "/accountz?acc=$G")
                    response = client.getresponse()
                    raw = response.read().decode("utf-8", "replace")
                    assert response.status == 200, (response.status, raw)
                    assert response.getheader("Content-Type", "").startswith(
                        "application/json"
                    ), raw
                    detail = json.loads(raw)["account_detail"]
                    assert detail["client_connections"] == clients, (label, detail)
                    assert detail["subscriptions"] == subscriptions, (label, detail)
                    assert detail["sublist_stats"] == expected, (label, detail)
                    checks.append(
                        {
                            "path": "/accountz?acc=$G#" + label,
                            "status": 200,
                            "client_connections": clients,
                            "subscriptions": subscriptions,
                            "sublist_stats": expected,
                        }
                    )
                finally:
                    client.close()

            stats = lambda subs, cache, inserts, removes, matches, hit, maxf, avg: {  # noqa: E731
                "num_subscriptions": subs, "num_cache": cache, "num_inserts": inserts,
                "num_removes": removes, "num_matches": matches, "cache_hit_rate": hit,
                "max_fanout": maxf, "avg_fanout": avg,
            }
            subscriber = RawClient()
            try:
                subscriber.command(b"SUB foo 1\r\n")
                time.sleep(0.1)
                record_g("subscribed-before-publish", 1, 5, stats(5, 0, 5, 0, 0, 0, 0, 0))

                subscriber.command(b"PUB foo 1\r\nx\r\n")
                time.sleep(0.08)
                record_g("after-pub-once", 1, 5, stats(5, 1, 5, 0, 1, 0, 1, 1))

                subscriber.command(b"PUB foo 1\r\ny\r\n")
                time.sleep(0.08)
                record_g("after-pub-same-client-l1", 1, 5, stats(5, 1, 5, 0, 1, 0, 1, 1))

                publisher = RawClient()
                try:
                    publisher.command(b"PUB foo 1\r\nz\r\n")
                    time.sleep(0.08)
                    record_g(
                        "after-second-client-cache-hit", 2, 5,
                        stats(5, 1, 5, 0, 2, 0.5, 1, 1),
                    )

                    publisher.command(b"PUB bar 1\r\nq\r\n")
                    time.sleep(0.08)
                    record_g(
                        "after-no-interest-pub", 2, 5,
                        stats(5, 2, 5, 0, 3, 1.0 / 3.0, 1, 0.5),
                    )

                    publisher.command(b"SUB bar 1\r\n")
                    time.sleep(0.08)
                    record_g(
                        "after-subscribe-bar", 2, 6,
                        stats(6, 2, 6, 0, 3, 1.0 / 3.0, 1, 1),
                    )

                    subscriber.command(b"PUB foo 1\r\nw\r\n")
                    time.sleep(0.08)
                    record_g(
                        "after-pub-following-insert", 2, 6,
                        stats(6, 2, 6, 0, 4, 0.5, 1, 1),
                    )

                    publisher.command(b"UNSUB 1\r\n")
                    time.sleep(0.08)
                    record_g(
                        "after-unsub-bar", 2, 5,
                        stats(5, 1, 6, 1, 4, 0.5, 1, 1),
                    )
                finally:
                    publisher.close()
            finally:
                subscriber.close()
            time.sleep(0.25)
            record_g("after-disconnect-remove-batch", 0, 4, stats(4, 0, 6, 2, 4, 0.5, 0, 0))
            return {"checks": checks}
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
            log.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    summary = exercise(binary)
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(json.dumps(summary, sort_keys=True))
    print(f"HTTP accountz detail interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"HTTP accountz detail interop result: FAIL: {error}", file=sys.stderr)
        raise
