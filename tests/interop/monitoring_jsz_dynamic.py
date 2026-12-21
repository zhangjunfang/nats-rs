#!/usr/bin/env python3
"""Full normalized HTTP assertions for S42 dynamic /jsz."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

DIFFERENTIAL = Path(__file__).resolve().parents[1] / "differential" / "monitoring_jsz_dynamic.py"
SPEC = importlib.util.spec_from_file_location("monitoring_jsz_dynamic_differential", DIFFERENTIAL)
assert SPEC is not None and SPEC.loader is not None
DIFF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DIFF)

STREAM_CONFIG = {
    "allow_direct": False, "allow_msg_ttl": False, "allow_rollup_hdrs": False,
    "compression": "none", "consumer_limits": {}, "deny_delete": False, "deny_purge": False,
    "discard": "old", "duplicate_window": 120000000000, "max_age": 0, "max_bytes": -1,
    "max_consumers": -1, "max_msg_size": -1, "max_msgs": -1, "max_msgs_per_subject": -1,
    "metadata": {"_nats.req.level": "0"}, "mirror_direct": False, "name": "ORDERS",
    "num_replicas": 1, "retention": "limits", "sealed": False, "storage": "memory",
    "subjects": ["orders.>"],
}

# label, path, api_total, api_errors, streams, consumers, messages, bytes,
# has_account_details, has_stream_detail, has_stream_config, has_streams_leader, has_consumers_leader
ROWS = [
    ("after-missing-api-skip", "/jsz", 1, 1, 0, 0, 0, 0, False, False, False, False, False),
    ("after-missing-api-accounts-skip", "/jsz?accounts=1", 1, 1, 0, 0, 0, 0, True, False, False, False, False),
    ("after-missing-api-consumers-unsupported", "/jsz?consumers=1", 1, 1, 0, 0, 0, 0, True, False, False, False, False),
    ("after-create-default", "/jsz", 2, 1, 1, 0, 0, 0, False, False, False, False, False),
    ("after-create-accounts", "/jsz?accounts=1", 2, 1, 1, 0, 0, 0, True, False, False, False, False),
    ("after-create-streams", "/jsz?streams=1", 2, 1, 1, 0, 0, 0, True, True, False, False, False),
    ("after-create-streams-config", "/jsz?streams=1&config=1", 2, 1, 1, 0, 0, 0, True, True, True, False, False),
    ("after-create-raft", "/jsz?raft=1", 2, 1, 1, 0, 0, 0, False, False, False, True, False),
    ("after-create-streams-raft", "/jsz?streams=1&raft=1", 2, 1, 1, 0, 0, 0, True, True, False, True, False),
    ("after-create-config-only", "/jsz?config=1", 2, 1, 1, 0, 0, 0, False, False, False, False, False),
    ("after-one-message-default", "/jsz", 2, 1, 1, 0, 1, 31, False, False, False, False, False),
    ("after-one-message-streams", "/jsz?streams=1", 2, 1, 1, 0, 1, 31, True, True, False, False, False),
    ("after-two-messages-default", "/jsz", 2, 1, 1, 0, 2, 64, False, False, False, False, False),
    ("after-two-messages-streams-config", "/jsz?streams=1&config=1", 2, 1, 1, 0, 2, 64, True, True, True, False, False),
    ("after-consumer-default", "/jsz", 3, 1, 1, 1, 2, 64, False, False, False, False, False),
    ("after-consumer-raft", "/jsz?raft=1", 3, 1, 1, 1, 2, 64, False, False, False, True, True),
    ("after-consumer-streams", "/jsz?streams=1", 3, 1, 1, 1, 2, 64, True, True, False, False, False),
    ("after-stream-info-default", "/jsz", 4, 1, 1, 1, 2, 64, False, False, False, False, False),
    ("after-consumer-info-default", "/jsz", 5, 1, 1, 1, 2, 64, False, False, False, False, False),
    ("after-consumer-info-accounts", "/jsz?accounts=1", 5, 1, 1, 1, 2, 64, True, False, False, False, False),
    ("after-consumer-info-streams-config", "/jsz?streams=1&config=1", 5, 1, 1, 1, 2, 64, True, True, True, False, False),
    ("after-disconnect-default", "/jsz", 5, 1, 1, 1, 2, 64, False, False, False, False, False),
]


def expected_event(row: tuple[Any, ...]) -> list[Any]:
    (label, path, api_total, api_errors, streams, consumers, messages, byte_count,
     has_accounts, has_streams, with_config, leaders, consumer_leaders) = row
    top: dict[str, Any] = {
        "server_id": "<server_id>", "now": "<now>", "memory": byte_count, "storage": 0,
        "reserved_memory": 0, "reserved_storage": 0, "accounts": 1, "ha_assets": 0,
        "api": {"total": api_total, "errors": api_errors, "level": 5},
        "config": {
            "max_memory": "<machine_max_memory>", "max_storage": "<machine_max_storage>",
            "store_dir": "<store_dir>", "strict": True, "sync_interval": 120000000000,
        },
        "limits": {"default_max_consumers": 1000}, "streams": streams,
        "consumers": consumers, "messages": messages, "bytes": byte_count, "total": 1,
    }
    if leaders:
        top["streams_leader"] = streams
    if consumer_leaders:
        top["consumers_leader"] = consumers
    if has_accounts:
        detail: dict[str, Any] = {
            "name": "$G", "id": "$G", "memory": byte_count, "storage": 0,
            "reserved_memory": 18446744073709551615,
            "reserved_storage": 18446744073709551615,
            "accounts": 0, "ha_assets": 0,
            "api": {"total": api_total, "errors": api_errors, "level": 0},
        }
        if has_streams:
            state: dict[str, Any] = {
                "messages": messages, "bytes": byte_count, "consumer_count": consumers,
                "first_seq": 0 if messages == 0 else 1,
                "first_ts": "<timestamp>", "last_seq": 0 if messages == 0 else messages,
                "last_ts": "<timestamp>",
            }
            if messages:
                state["num_subjects"] = 1
            stream_detail: dict[str, Any] = {
                "name": "ORDERS", "created": "<timestamp>", "cluster": {"leader": "jsz-dyn-diff"},
                "state": state,
            }
            if with_config:
                stream_detail["config"] = STREAM_CONFIG
            detail["stream_detail"] = [stream_detail]
        top["account_details"] = [detail]
    return [label, path, [200, "application/json", top]]


def exercise(binary: Path) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="jsz-dynamic-interop-") as temp_dir:
        events = DIFF.run_suite(binary, Path(temp_dir), "interop")
        assert len(events) == len(ROWS) == 22, (len(events), len(ROWS))
        checks = []
        for actual, row in zip(events, ROWS):
            expected = expected_event(row)
            if actual != expected:
                label = row[0]
                a, e = actual, expected
                for index in range(len(e)):
                    if a[index] != e[index]:
                        raise AssertionError(f"{label} field {index}:\nactual={a[index]!r}\nexpected={e[index]!r}")
                raise AssertionError(label)
            checks.append({"event": row[0], "path": row[1], "status": 200})
        return {"events": len(events), "checks": checks}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    try:
        summary = exercise(binary)
    except Exception as error:
        print(f"HTTP jsz-dynamic interop result: FAIL: {error}", file=sys.stderr)
        return 1
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"checked {len(summary['checks'])} jsz-dynamic assertions from {summary['events']} events")
    print(f"HTTP jsz-dynamic interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
