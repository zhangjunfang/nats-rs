#!/usr/bin/env python3
"""HTTP-only interop assertions for S40 accountz with JetStream on."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

DIFFERENTIAL = Path(__file__).resolve().parents[1] / "differential" / "monitoring_accountz_jetstream.py"
SPEC = importlib.util.spec_from_file_location("monitoring_accountz_jetstream_differential", DIFFERENTIAL)
assert SPEC is not None and SPEC.loader is not None
DIFF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DIFF)

G_IMPORTS = [
    {"subject": "$JS.API.>", "account": "$SYS", "to": "$JS.API.>", "local_subject": "$JS.API.>",
     "type": "service", "invalid": False, "share": True, "tracking": False},
    {"subject": "$SYS.REQ.ACCOUNT.$G.CONNZ", "account": "$SYS", "to": "$SYS.REQ.ACCOUNT.PING.CONNZ",
     "local_subject": "$SYS.REQ.ACCOUNT.PING.CONNZ", "type": "service", "invalid": False,
     "share": False, "tracking": False},
    {"subject": "$SYS.REQ.ACCOUNT.$G.STATZ", "account": "$SYS", "to": "$SYS.REQ.ACCOUNT.PING.STATZ",
     "local_subject": "$SYS.REQ.ACCOUNT.PING.STATZ", "type": "service", "invalid": False,
     "share": False, "tracking": False},
    {"subject": "$SYS.REQ.ACCOUNT.$G.CONNZ", "account": "$SYS", "to": "$SYS.REQ.SERVER.PING.CONNZ",
     "local_subject": "$SYS.REQ.SERVER.PING.CONNZ", "type": "service", "invalid": False,
     "share": False, "tracking": False},
    {"subject": "$SYS.REQ.USER.$G.INFO", "account": "$SYS", "to": "$SYS.REQ.USER.INFO",
     "local_subject": "$SYS.REQ.USER.INFO", "type": "service", "invalid": False,
     "share": True, "tracking": False},
]
SYS_EXPORTS = [
    {"subject": "$JS.API.>", "type": "service", "response_type": "Singleton"},
    {"subject": "$SYS.DEBUG.SUBSCRIBERS", "type": "service", "response_type": "Singleton"},
    {"subject": "$SYS.REQ.ACCOUNT.*.CONNZ", "type": "service", "response_type": "Streamed"},
    {"subject": "$SYS.REQ.ACCOUNT.*.STATZ", "type": "service", "response_type": "Streamed"},
    {"subject": "$SYS.REQ.USER.*.INFO", "type": "service", "response_type": "Singleton"},
]
SYS_IMPORTS = [{
    "subject": "$SYS.REQ.USER.$SYS.INFO", "account": "$SYS", "to": "$SYS.REQ.USER.INFO",
    "local_subject": "$SYS.REQ.USER.INFO", "type": "service", "invalid": False,
    "share": True, "tracking": False,
}]


def stats(subscriptions: int, cache: int, inserts: int, removes: int, matches: int,
          rate: float, max_fanout: int, avg_fanout: float) -> dict[str, Any]:
    return {
        "num_subscriptions": subscriptions, "num_cache": cache, "num_inserts": inserts,
        "num_removes": removes, "num_matches": matches, "cache_hit_rate": rate,
        "max_fanout": max_fanout, "avg_fanout": avg_fanout,
    }


G_STATES = {
    "idle#$G": (0, stats(5, 0, 5, 0, 0, 0, 0, 0)),
    "idle-include-unused#$G": (0, stats(5, 0, 5, 0, 0, 0, 0, 0)),
    "after-subs#$G": (1, stats(7, 0, 7, 0, 0, 0, 0, 0)),
    "after-first-pub#$G": (1, stats(7, 1, 7, 0, 1, 0, 1, 1)),
    "after-same-client-l1#$G": (1, stats(7, 1, 7, 0, 1, 0, 1, 1)),
    "after-second-client-cache-hit#$G": (2, stats(7, 1, 7, 0, 2, 0.5, 1, 1)),
    "after-subscribe-bar#$G": (2, stats(8, 1, 8, 0, 2, 0.5, 1, 1)),
    "after-pub-following-insert#$G": (2, stats(8, 1, 8, 0, 3, 2.0 / 3.0, 1, 1)),
    "after-unsub-bar#$G": (2, stats(7, 1, 8, 1, 3, 2.0 / 3.0, 1, 1)),
    "after-first-disconnect#$G": (1, stats(5, 0, 8, 3, 3, 2.0 / 3.0, 0, 0)),
    "after-second-disconnect#$G": (0, stats(5, 0, 8, 3, 3, 2.0 / 3.0, 0, 0)),
}
SYS_EXPECTED_DETAIL = {
    "account_name": "$SYS",
    "update_time": "<update_time>",
    "is_system": True,
    "expired": False,
    "complete": True,
    "jetstream_enabled": False,
    "leafnode_connections": 0,
    "client_connections": 0,
    "subscriptions": 58,
    "exports": SYS_EXPORTS,
    "imports": SYS_IMPORTS,
    "name_tag": "$SYS",
    "sublist_stats": stats(58, 4, 58, 0, 5, 0.2, 1, 0.75),
}


def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="accountz-js-interop-") as temp_dir:
        events = DIFF.run_suite(binary, Path(temp_dir), "interop")
        assert len(events) == 13, len(events)
        checks: list[dict[str, Any]] = []
        for event_label, path, (status, content_type, body) in events:
            assert status == 200, (event_label, status, body)
            assert content_type == "application/json", (event_label, content_type)
            assert isinstance(body, dict), (event_label, body)
            if event_label in ("idle#$SYS", "idle-include-unused#$SYS"):
                expected = {
                    "server_id": "<server_id>", "now": "<now>", "system_account": "$SYS",
                    "account_detail": SYS_EXPECTED_DETAIL,
                }
            else:
                clients, sublist = G_STATES[event_label]
                expected = {
                    "server_id": "<server_id>", "now": "<now>", "system_account": "$SYS",
                    "account_detail": {
                        "account_name": "$G", "update_time": "<update_time>",
                        "expired": False, "complete": True, "jetstream_enabled": True,
                        "leafnode_connections": 0, "client_connections": clients,
                        "subscriptions": sublist["num_subscriptions"], "imports": G_IMPORTS,
                        "name_tag": "$G", "sublist_stats": sublist,
                    },
                }
            assert body == expected, (event_label, body, expected)
            checks.append({
                "event": event_label, "path": path, "status": status,
                "client_connections": expected["account_detail"]["client_connections"],
                "subscriptions": expected["account_detail"]["subscriptions"],
            })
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
        print(f"HTTP accountz-jetstream interop result: FAIL: {error}", file=sys.stderr)
        return 1
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"checked {len(summary['checks'])} accountz-js assertions from {summary['events']} events")
    print(f"HTTP accountz-jetstream interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
