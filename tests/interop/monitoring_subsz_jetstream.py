#!/usr/bin/env python3
"""HTTP-only interop assertions for S41 `/subsz` with JetStream enabled."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

DIFFERENTIAL = Path(__file__).resolve().parents[1] / "differential" / "monitoring_subsz_jetstream.py"
SPEC = importlib.util.spec_from_file_location("monitoring_subsz_jetstream_differential", DIFFERENTIAL)
assert SPEC is not None and SPEC.loader is not None
DIFF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DIFF)

STAT_KEYS = (
    "num_subscriptions", "num_cache", "num_inserts", "num_removes", "num_matches",
    "cache_hit_rate", "max_fanout", "avg_fanout",
)


def stats(subscriptions: int, cache: int, inserts: int, removes: int, matches: int,
          rate: float, max_fanout: int, avg_fanout: float) -> dict[str, Any]:
    return {
        "num_subscriptions": subscriptions, "num_cache": cache, "num_inserts": inserts,
        "num_removes": removes, "num_matches": matches, "cache_hit_rate": rate,
        "max_fanout": max_fanout, "avg_fanout": avg_fanout,
    }


def detail(cid: int, sid: str, subject: str, msgs: int = 0, max_messages: int | None = None,
           qgroup: str | None = None) -> dict[str, Any]:
    item: dict[str, Any] = {
        "account": "$G", "account_tag": "$G", "cid": cid, "msgs": msgs,
        "sid": sid, "subject": subject,
    }
    if max_messages is not None:
        item["max"] = max_messages
    if qgroup is not None:
        item["qgroup"] = qgroup
    return item


INTERNAL = [
    detail(4, "1", "$SYS.REQ.ACCOUNT.PING.CONNZ"),
    detail(4, "2", "$SYS.REQ.SERVER.PING.CONNZ"),
    detail(4, "3", "$SYS.REQ.ACCOUNT.PING.STATZ"),
    detail(4, "4", "$SYS.REQ.USER.INFO"),
    detail(4, "5", "$JS.API.>"),
]
FOO0 = detail(5, "1", "foo")
WORK0 = detail(5, "2", "work", qgroup="q1")
G_IDLE = stats(5, 0, 5, 0, 0, 0, 0, 0)
G_SUBS = stats(7, 0, 7, 0, 0, 0, 0, 0)
G_PUB = stats(7, 1, 7, 0, 1, 0, 1, 1)
G_UNSUB = stats(6, 0, 7, 1, 1, 0, 0, 0)
G_CLOSE = stats(5, 0, 7, 2, 1, 0, 0, 0)
ZERO = stats(0, 0, 0, 0, 0, 0, 0, 0)

# label -> (stats, total, offset, limit, details or None)
EXPECTED: dict[str, tuple[dict[str, Any], int, int, int, list[dict[str, Any]] | None]] = {
    "idle-stats": (G_IDLE, 0, 0, 1024, None),
    "idle-details": (G_IDLE, 5, 0, 1024, INTERNAL),
    "idle-page": (G_IDLE, 5, 1, 6, INTERNAL[1:]),
    "idle-test-miss": (G_IDLE, 0, 0, 1024, None),
    "idle-offset-limit-defaults": (G_IDLE, 0, 0, 1024, None),
    "idle-unknown": (ZERO, 0, 0, 1024, None),
    "after-subs-stats": (G_SUBS, 0, 0, 1024, None),
    "after-subs-details": (G_SUBS, 7, 0, 1024, INTERNAL + [FOO0, WORK0]),
    "after-subs-page": (G_SUBS, 7, 4, 10, [INTERNAL[4], FOO0, WORK0]),
    "after-first-pub-stats": (G_PUB, 0, 0, 1024, None),
    "after-first-pub-details": (G_PUB, 7, 0, 1024, INTERNAL + [detail(5, "1", "foo", msgs=1), WORK0]),
    "after-first-pub-test-foo": (G_PUB, 1, 0, 1024, [detail(5, "1", "foo", msgs=1)]),
    "after-first-pub-test-work": (G_PUB, 1, 0, 1024, [WORK0]),
    "after-second-pub-stats": (G_PUB, 0, 0, 1024, None),
    "after-second-pub-details": (G_PUB, 7, 0, 1024, INTERNAL + [detail(5, "1", "foo", msgs=2), WORK0]),
    "after-unsub-stats": (G_UNSUB, 0, 0, 1024, None),
    "after-unsub-details": (G_UNSUB, 6, 0, 1024, INTERNAL + [WORK0]),
    "after-close-stats": (G_CLOSE, 0, 0, 1024, None),
    "after-close-details": (G_CLOSE, 5, 0, 1024, INTERNAL),
}


def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="subsz-js-interop-") as temp_dir:
        events = DIFF.run_suite(binary, Path(temp_dir), "interop")
        assert len(events) == 19 == len(EXPECTED), (len(events), len(EXPECTED))
        checks: list[dict[str, Any]] = []
        for label, path, (status, content_type, body) in events:
            expected_stats, total, offset, limit, details = EXPECTED[label]
            assert status == 200, (label, status, body)
            assert content_type == "application/json", (label, content_type)
            assert isinstance(body, dict), (label, body)
            assert body.get("server_id") == "<server_id>", (label, body)
            assert body.get("now") == "<now>", (label, body)
            actual_stats = {key: body.get(key) for key in STAT_KEYS}
            assert actual_stats == expected_stats, (label, actual_stats, expected_stats)
            assert body.get("total") == total, (label, body.get("total"), total)
            assert body.get("offset") == offset, (label, body.get("offset"), offset)
            assert body.get("limit") == limit, (label, body.get("limit"), limit)
            if details is None:
                assert "subscriptions_list" not in body, (label, body)
            else:
                assert body.get("subscriptions_list") == details, (label, body.get("subscriptions_list"))
            checks.append({"event": label, "path": path, "status": status, "total": total})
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
        print(f"HTTP subsz-jetstream interop result: FAIL: {error}", file=sys.stderr)
        return 1
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"checked {len(summary['checks'])} subsz-js assertions from {summary['events']} events")
    print(f"HTTP subsz-jetstream interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
