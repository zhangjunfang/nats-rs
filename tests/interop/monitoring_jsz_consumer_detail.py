#!/usr/bin/env python3
"""Full normalized HTTP assertions for S43 jsz consumer_detail."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

DIFFERENTIAL = Path(__file__).resolve().parents[1] / "differential" / "monitoring_jsz_consumer_detail.py"
SPEC = importlib.util.spec_from_file_location("monitoring_jsz_consumer_detail_differential", DIFFERENTIAL)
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
CONSUMER_CONFIG = {
    "durable_name": "C1", "name": "C1", "deliver_policy": "all", "ack_policy": "explicit",
    "ack_wait": 30000000000, "max_deliver": -1, "filter_subject": "orders.>",
    "replay_policy": "instant", "max_waiting": 512, "max_ack_pending": 1000,
    "num_replicas": 0, "metadata": {"_nats.req.level": "0"},
}

# label, path, with_config, delivered_consumer, delivered_stream, ack_consumer, ack_stream,
# ack_pending, pending, has_delivered_last_active, has_ack_last_active
ROWS = [
    ("after-create-consumers", "/jsz?consumers=1", False, 0, 0, 0, 0, 0, 2, False, False),
    ("after-create-consumers-config", "/jsz?consumers=1&config=1", True, 0, 0, 0, 0, 0, 2, False, False),
    ("after-create-streams-consumers", "/jsz?streams=1&consumers=1", False, 0, 0, 0, 0, 0, 2, False, False),
    ("after-create-acc-consumers", "/jsz?acc=$G&consumers=1", False, 0, 0, 0, 0, 0, 2, False, False),
    ("after-create-consumers-limit1", "/jsz?consumers=1&offset=0&limit=1", False, 0, 0, 0, 0, 0, 2, False, False),
    ("after-deliver-first-unacked", "/jsz?consumers=1", False, 1, 1, 0, 0, 1, 1, True, False),
    ("after-ack-first", "/jsz?consumers=1", False, 1, 1, 1, 1, 0, 1, True, True),
    ("after-ack-first-config", "/jsz?consumers=1&config=1", True, 1, 1, 1, 1, 0, 1, True, True),
    ("after-deliver-second-unacked", "/jsz?consumers=1", False, 2, 2, 1, 1, 1, 0, True, True),
    ("after-ack-second", "/jsz?consumers=1", False, 2, 2, 2, 2, 0, 0, True, True),
    ("after-ack-second-streams-consumers", "/jsz?streams=1&consumers=1&config=1", True, 2, 2, 2, 2, 0, 0, True, True),
    ("after-disconnect-consumers", "/jsz?consumers=1", False, 2, 2, 2, 2, 0, 0, True, True),
]


def expected_event(row: tuple[Any, ...]) -> list[Any]:
    (label, path, with_config, dc, ds, ac, astr, ack_pending, pending,
     delivered_last, ack_last) = row
    top: dict[str, Any] = {
        "server_id": "<server_id>", "now": "<now>", "memory": 64, "storage": 0,
        "reserved_memory": 0, "reserved_storage": 0, "accounts": 1, "ha_assets": 0,
        "api": {"total": 2, "errors": 0, "level": 5},
        "config": {
            "max_memory": "<machine_max_memory>", "max_storage": "<machine_max_storage>",
            "store_dir": "<store_dir>", "strict": True, "sync_interval": 120000000000,
        },
        "limits": {"default_max_consumers": 1000}, "streams": 1, "consumers": 1,
        "messages": 2, "bytes": 64, "total": 1,
    }
    delivered: dict[str, Any] = {"consumer_seq": dc, "stream_seq": ds}
    if delivered_last:
        delivered["last_active"] = "<timestamp>"
    ack: dict[str, Any] = {"consumer_seq": ac, "stream_seq": astr}
    if ack_last:
        ack["last_active"] = "<timestamp>"
    consumer: dict[str, Any] = {
        "stream_name": "ORDERS", "name": "C1", "created": "<timestamp>",
        "delivered": delivered, "ack_floor": ack,
        "num_ack_pending": ack_pending, "num_redelivered": 0, "num_waiting": 0,
        "num_pending": pending, "ts": "<timestamp>",
    }
    if with_config:
        consumer["config"] = CONSUMER_CONFIG
    stream_detail: dict[str, Any] = {
        "name": "ORDERS", "created": "<timestamp>", "cluster": {"leader": "jsz-consumer-diff"},
        "state": {
            "messages": 2, "bytes": 64, "consumer_count": 1, "first_seq": 1,
            "first_ts": "<timestamp>", "last_seq": 2, "last_ts": "<timestamp>",
            "num_subjects": 1,
        },
        "consumer_detail": [consumer],
    }
    if with_config:
        stream_detail["config"] = STREAM_CONFIG
    top["account_details"] = [{
        "name": "$G", "id": "$G", "memory": 64, "storage": 0,
        "reserved_memory": 18446744073709551615,
        "reserved_storage": 18446744073709551615,
        "accounts": 0, "ha_assets": 0,
        "api": {"total": 2, "errors": 0, "level": 0},
        "stream_detail": [stream_detail],
    }]
    return [label, path, [200, "application/json", top]]


def exercise(binary: Path) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="jsz-consumer-interop-") as temp_dir:
        events = DIFF.run_suite(binary, Path(temp_dir), "interop")
        assert len(events) == len(ROWS) == 12, (len(events), len(ROWS))
        checks = []
        for actual, row in zip(events, ROWS):
            expected = expected_event(row)
            if actual != expected:
                label = row[0]
                for index in range(len(expected)):
                    if actual[index] != expected[index]:
                        raise AssertionError(
                            f"{label} field {index}:\nactual={actual[index]!r}\nexpected={expected[index]!r}"
                        )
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
        print(f"HTTP jsz-consumer-detail interop result: FAIL: {error}", file=sys.stderr)
        return 1
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"checked {len(summary['checks'])} jsz-consumer-detail assertions from {summary['events']} events")
    print(f"HTTP jsz-consumer-detail interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
