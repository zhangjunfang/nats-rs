#!/usr/bin/env python3
"""Differential tests for S12 HTTP monitoring: /healthz, /varz, /connz."""

from __future__ import annotations

import argparse
import http.client
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

import core_protocol as cp
from governance import launch, quiet_connect

WireClient = cp.WireClient
free_port = cp.free_port

VARZ_FIELDS = [
    "server_id",
    "server_name",
    "version",
    "proto",
    "host",
    "port",
    "max_connections",
    "ping_interval",
    "ping_max",
    "http_host",
    "http_port",
    "http_base_path",
    "https_port",
    "auth_timeout",
    "max_control_line",
    "max_connect_line",
    "max_payload",
    "max_pending",
    "tls_timeout",
    "write_deadline",
    "start",
    "now",
    "uptime",
    "mem",
    "cores",
    "gomaxprocs",
    "cpu",
    "connections",
    "total_connections",
    "routes",
    "remotes",
    "leafnodes",
    "in_msgs",
    "in_bytes",
    "in_client_msgs",
    "in_client_bytes",
    "out_msgs",
    "out_bytes",
    "out_client_msgs",
    "out_client_bytes",
    "slow_consumers",
    "stale_connections",
    "stalled_clients",
    "http_req_stats",
    "config_load_time",
    "config_digest",
    "auth_required",
    "tls_required",
    "tls_verify",
]

VARZ_DYNAMIC = {
    "server_id",
    "port",
    "http_port",
    "start",
    "now",
    "uptime",
    "mem",
    "cores",
    "gomaxprocs",
    "cpu",
    "config_load_time",
}


def http_get(port: int, path: str) -> tuple[int, dict[str, str], bytes]:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3.0)
    connection.request("GET", path)
    response = connection.getresponse()
    body = response.read()
    headers = {key.lower(): value for key, value in response.getheaders()}
    status = response.status
    connection.close()
    return status, headers, body


def normalize_varz(raw: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key in VARZ_FIELDS:
        if key not in raw:
            continue
        value = raw[key]
        if key in VARZ_DYNAMIC:
            value = "<dynamic>"
        result[key] = value
    return result


def normalize_connz(raw: dict[str, Any]) -> dict[str, Any]:
    result = {
        "server_id": "<server-id>",
        "now": "<time>",
        "num_connections": raw["num_connections"],
        "total": raw["total"],
        "offset": raw["offset"],
        "limit": raw["limit"],
        "connections": [],
    }
    for connection in raw["connections"]:
        item: dict[str, Any] = {}
        for key in (
            "cid",
            "kind",
            "type",
            "ip",
            "port",
            "start",
            "last_activity",
            "uptime",
            "idle",
            "pending_bytes",
            "in_msgs",
            "out_msgs",
            "in_bytes",
            "out_bytes",
            "subscriptions",
            "name",
            "lang",
            "version",
            "subscriptions_list",
        ):
            if key not in connection:
                continue
            value = connection[key]
            if key in ("cid", "port", "start", "last_activity", "uptime", "idle"):
                value = f"<{key}>"
            if key == "subscriptions_list":
                # nats-server iterates client.subs (a Go map), so the order of
                # this list is not stable across runs. Compare it as a set.
                value = sorted(value)
            item[key] = value
        result["connections"].append(item)
    return result


def json_body(status: int, headers: dict[str, str], body: bytes) -> Any:
    assert status == 200, (status, body[:200])
    assert headers.get("content-type") == "application/json", headers
    assert headers.get("access-control-allow-origin") == "*", headers
    return json.loads(body)


def scenario_monitoring(
    port: int,
    transcript: list[Any],
    binary: Path,
    log_path: Path,
) -> None:
    monitor_port = free_port()
    with launch(binary, port, log_path, extra_args=["-m", str(monitor_port)]):
        client = WireClient("monitor-client", port, transcript)
        client.connect_and_record_info()
        client.send(
            quiet_connect(
                extra={"name": "monitor-client", "lang": "py", "version": "1.2.3"}
            )
            + "PING\r\n"
        )
        client.barrier()
        client.send("SUB foo.* 1\r\nSUB bar workers 2\r\n")
        client.barrier()
        client.send_bytes(b"PUB foo.a 3\r\nabc\r\n")
        client.barrier()

        status, headers, body = http_get(monitor_port, "/healthz")
        health = json_body(status, headers, body)
        assert body == b'{"status":"ok"}', body
        transcript.append(["http-healthz", status, health])

        status, headers, body = http_get(monitor_port, "/varz")
        varz_before = normalize_varz(json_body(status, headers, body))
        transcript.append(["http-varz-before-connz", status, varz_before])

        status, headers, body = http_get(monitor_port, "/connz")
        connz = normalize_connz(json_body(status, headers, body))
        transcript.append(["http-connz", status, connz])

        status, headers, body = http_get(monitor_port, "/connz?subs=1&limit=1")
        connz_subs = normalize_connz(json_body(status, headers, body))
        transcript.append(["http-connz-subs-pagination", status, connz_subs])

        status, headers, body = http_get(monitor_port, "/varz")
        varz_after = normalize_varz(json_body(status, headers, body))
        transcript.append(["http-varz-after-connz", status, varz_after])
        client.close()


def run_suite(binary: Path, work_dir: Path, label: str) -> dict[str, list[Any]]:
    _ = work_dir
    port = free_port()
    transcript: list[Any] = []
    log_path = work_dir / f"{label}-monitoring.log"
    scenario_monitoring(port, transcript, binary, log_path)
    return {"S12-monitoring-http": transcript}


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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-monitor-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    reference_results = run_suite(reference, work_dir, "reference")
    candidate_results = run_suite(candidate, work_dir, "candidate")
    scenarios = []
    passed = True
    for name in reference_results:
        left = reference_results[name]
        right = candidate_results[name]
        equal = left == right
        passed = passed and equal
        scenarios.append(
            {
                "scenario": name,
                "equal": equal,
                "reference_events": len(left),
                "candidate_events": len(right),
            }
        )
        if equal:
            print(f"[PASS] {name}: {len(left)} normalized HTTP events")
        else:
            for index in range(max(len(left), len(right))):
                a = left[index] if index < len(left) else "<missing>"
                b = right[index] if index < len(right) else "<missing>"
                if a != b:
                    print(f"[DIFF] {name} at {index}\n reference={a!r}\n candidate={b!r}", file=sys.stderr)
                    break
    report = {
        "reference": str(reference),
        "candidate": str(candidate),
        "target_nats_server": "v2.15.4",
        "passed": passed,
        "scenarios": scenarios,
        "reference_transcripts": reference_results,
        "candidate_transcripts": candidate_results,
    }
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"report: {args.report}")
    print(f"Monitoring differential result: {'PASS' if passed else 'FAIL'}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
