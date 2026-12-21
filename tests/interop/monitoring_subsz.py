#!/usr/bin/env python3
"""HTTP-only interop assertions for the S37 `/subsz` aligned subset."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

DIFFERENTIAL = Path(__file__).resolve().parents[1] / "differential" / "monitoring_subsz.py"
SPEC = importlib.util.spec_from_file_location("monitoring_subsz_differential", DIFFERENTIAL)
assert SPEC is not None and SPEC.loader is not None
DIFF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DIFF)

STAT_KEYS = (
    "num_subscriptions", "num_cache", "num_inserts", "num_removes", "num_matches",
    "cache_hit_rate", "max_fanout", "avg_fanout",
)


def stats(
    subscriptions: int, cache: int, inserts: int, removes: int, matches: int,
    rate: float, max_fanout: int, avg_fanout: float,
) -> dict[str, Any]:
    return {
        "num_subscriptions": subscriptions, "num_cache": cache, "num_inserts": inserts,
        "num_removes": removes, "num_matches": matches, "cache_hit_rate": rate,
        "max_fanout": max_fanout, "avg_fanout": avg_fanout,
    }


def detail(
    cid: int, sid: str, subject: str, msgs: int = 0,
    max_messages: int | None = None, qgroup: str | None = None,
) -> dict[str, Any]:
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
]
BASELINE_G = stats(4, 0, 4, 0, 0, 0, 0, 0)
ZERO = stats(0, 0, 0, 0, 0, 0, 0, 0)


def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="subsz-interop-") as temp_dir:
        events = DIFF.run_suite(binary, Path(temp_dir), "interop")
        by_label = {event[0]: event for event in events}
        assert len(by_label) == len(events) == 40, len(events)
        checks: list[dict[str, Any]] = []

        def event(label: str) -> tuple[str, int, str, Any]:
            entry = by_label[label]
            status, content_type, body = entry[2]
            return entry[1], status, content_type, body

        def check_json(
            label: str, *, expected_stats: dict[str, Any] | None = None,
            total: int | None = None, offset: int | None = None,
            limit: int | None = None, subs_list: list[dict[str, Any]] | None = None,
            no_list: bool = False,
        ) -> None:
            path, status, content_type, body = event(label)
            assert status == 200, (label, status, body)
            assert content_type == "application/json", (label, content_type)
            assert isinstance(body, dict), (label, body)
            # run_suite normalizes the dynamic server_id/now after checking the
            # raw JSON is parseable; both placeholders must be present.
            assert body["server_id"] == "<server_id>", body
            assert body["now"] == "<now>", body
            if expected_stats is not None:
                actual = {key: body.get(key) for key in STAT_KEYS}
                assert actual == expected_stats, (label, actual, expected_stats)
            if total is not None:
                assert body.get("total") == total, (label, body)
            if offset is not None:
                assert body.get("offset") == offset, (label, body)
            if limit is not None:
                assert body.get("limit") == limit, (label, body)
            if subs_list is not None:
                assert body.get("subscriptions_list") == subs_list, (label, body)
            if no_list:
                assert "subscriptions_list" not in body, (label, body)
            checks.append({"event": label, "path": path, "status": 200})

        def check_text(label: str, status_expected: int, text_expected: str) -> None:
            path, status, content_type, body = event(label)
            assert status == status_expected, (label, status, body)
            assert content_type == "text/plain; charset=utf-8", (label, content_type)
            assert body == text_expected, (label, body, text_expected)
            checks.append({"event": label, "path": path, "status": status})

        # Pristine server projections.
        check_json(
            "idle-aggregate", expected_stats=stats(60, 4, 60, 0, 5, 0.2, 1, 0.75),
            total=0, offset=0, limit=1024, no_list=True,
        )
        check_json("idle-g", expected_stats=BASELINE_G, total=0, offset=0, limit=1024, no_list=True)
        check_json(
            "idle-sys", expected_stats=stats(56, 4, 56, 0, 5, 0.2, 1, 0.75),
            total=0, offset=0, limit=1024, no_list=True,
        )
        check_json(
            "idle-g-subs", expected_stats=BASELINE_G, total=4, offset=0, limit=1024,
            subs_list=INTERNAL,
        )
        check_json(
            "idle-g-subs-test-miss", expected_stats=BASELINE_G, total=0,
            offset=0, limit=1024, no_list=True,
        )
        check_json("unknown-acc", expected_stats=ZERO, total=0, offset=0, limit=1024, no_list=True)
        check_json(
            "unknown-acc-subs-offset-limit", expected_stats=ZERO, total=0,
            offset=3, limit=2, no_list=True,
        )
        for label in ("offset-negative-limit-zero", "subs-empty", "offset-empty-limit-empty",
                      "test-valid-without-subs", "encoded-acc-and-subs"):
            check_json(label, expected_stats=BASELINE_G, total=0, offset=0, limit=1024, no_list=True)
        check_json(
            "offset-positive-limit-negative", expected_stats=BASELINE_G, total=0,
            offset=7, limit=1024, no_list=True,
        )
        check_json(
            "offset-and-limit", expected_stats=BASELINE_G, total=0,
            offset=2, limit=2, no_list=True,
        )

        # Query validation texts copied verbatim from Go's HandleSubsz path.
        check_text(
            "subs-maybe", 400,
            "Error decoding boolean for 'subs': strconv.ParseBool: parsing \"maybe\": invalid syntax",
        )
        check_text(
            "offset-maybe", 400,
            "Error decoding int for 'offset': strconv.Atoi: parsing \"maybe\": invalid syntax",
        )
        check_text(
            "limit-maybe", 400,
            "Error decoding int for 'limit': strconv.Atoi: parsing \"maybe\": invalid syntax",
        )
        check_text(
            "limit-overflow", 400,
            "Error decoding int for 'limit': strconv.Atoi: parsing "
            "\"999999999999999999999999\": value out of range",
        )
        check_text(
            "test-wildcard-invalid", 400,
            "invalid test subject, must be valid publish subject: foo.*",
        )
        check_text(
            "test-empty-token-invalid", 400,
            "invalid test subject, must be valid publish subject: foo..bar",
        )

        # Client subscriptions: foo(sids sorted lexically: 1,10,2), bar.*.
        client_four = [
            detail(5, "1", "foo", max_messages=2),
            detail(5, "10", "foo"),
            detail(5, "2", "foo", max_messages=5),
            detail(5, "3", "bar.*"),
        ]
        after_subs = stats(8, 0, 8, 0, 0, 0, 0, 0)
        check_json("after-subs-stats", expected_stats=after_subs, total=0, offset=0, limit=1024, no_list=True)
        check_json(
            "after-subs-details", expected_stats=after_subs, total=8,
            offset=0, limit=1024, subs_list=INTERNAL + client_four,
        )
        check_json(
            "after-subs-test-foo", expected_stats=after_subs, total=3, offset=0, limit=1024,
            subs_list=[client_four[0], client_four[1], client_four[2]],
        )
        check_json(
            "after-subs-test-bar-x", expected_stats=after_subs, total=1,
            offset=0, limit=1024, subs_list=[client_four[3]],
        )
        check_json(
            "after-subs-test-nomatch", expected_stats=after_subs, total=0,
            offset=0, limit=1024, no_list=True,
        )
        check_json(
            "after-subs-offset4-limit2", expected_stats=after_subs, total=8,
            offset=4, limit=2, subs_list=[client_four[0], client_four[1]],
        )
        check_json(
            "after-subs-offset1-limit2", expected_stats=after_subs, total=8,
            offset=1, limit=2, subs_list=[INTERNAL[1], INTERNAL[2]],
        )
        check_json(
            "after-subs-offset99-limit2", expected_stats=after_subs, total=8,
            offset=99, limit=2, no_list=True,
        )
        check_json(
            "after-subs-offsetneg-limitneg", expected_stats=after_subs, total=8,
            offset=0, limit=1024, subs_list=INTERNAL + client_four,
        )
        check_json(
            "after-subs-encoded-test", expected_stats=after_subs, total=1,
            offset=0, limit=1024, subs_list=[client_four[3]],
        )
        check_json(
            "after-subs-unknown-acc", expected_stats=ZERO, total=0,
            offset=0, limit=1024, no_list=True,
        )

        # Publishes: foo x2 auto-unsubscribes sid1 at max2, bar.x refreshes bar.*.
        after_first_foo = stats(8, 1, 8, 0, 1, 0, 3, 3)
        check_json(
            "after-first-foo-stats", expected_stats=after_first_foo,
            total=0, offset=0, limit=1024, no_list=True,
        )
        foo_first = [
            INTERNAL[0], INTERNAL[1], INTERNAL[2], INTERNAL[3],
            detail(5, "1", "foo", msgs=1, max_messages=2),
            detail(5, "10", "foo", msgs=1),
            detail(5, "2", "foo", msgs=1, max_messages=5),
            detail(5, "3", "bar.*", msgs=0),
        ]
        check_json(
            "after-first-foo-details", expected_stats=after_first_foo,
            total=8, offset=0, limit=1024, subs_list=foo_first,
        )
        foo_second = [
            INTERNAL[0], INTERNAL[1], INTERNAL[2], INTERNAL[3],
            detail(5, "10", "foo", msgs=2),
            detail(5, "2", "foo", msgs=2, max_messages=5),
            detail(5, "3", "bar.*", msgs=0),
        ]
        after_auto_unsub = stats(7, 0, 8, 1, 1, 0, 0, 0)
        check_json(
            "after-auto-unsub-details", expected_stats=after_auto_unsub, total=7,
            offset=0, limit=1024, subs_list=foo_second,
        )
        check_json(
            "after-auto-unsub-stats", expected_stats=after_auto_unsub, total=0,
            offset=0, limit=1024, no_list=True,
        )
        after_bar = stats(7, 1, 8, 1, 2, 0, 1, 1)
        bar_second = [
            INTERNAL[0], INTERNAL[1], INTERNAL[2], INTERNAL[3],
            detail(5, "10", "foo", msgs=2),
            detail(5, "2", "foo", msgs=2, max_messages=5),
            detail(5, "3", "bar.*", msgs=1),
        ]
        check_json(
            "after-bar-pub-details", expected_stats=after_bar, total=7,
            offset=0, limit=1024, subs_list=bar_second,
        )
        check_json(
            "after-bar-pub-filtered", expected_stats=after_bar, total=1,
            offset=0, limit=1024, subs_list=[detail(5, "3", "bar.*", msgs=1)],
        )
        check_json(
            "after-unsub-max100-offset4", expected_stats=after_bar, total=7,
            offset=4, limit=10,
            subs_list=[
                detail(5, "10", "foo", msgs=2, max_messages=100),
                detail(5, "2", "foo", msgs=2, max_messages=5),
                detail(5, "3", "bar.*", msgs=1),
            ],
        )

        # Disconnect uses RemoveBatch: all client subs gone, account cache and
        # fanout cleared, cache_hit_rate remains hits/matches (=0/2).
        after_disconnect = stats(4, 0, 8, 4, 2, 0, 0, 0)
        check_json(
            "after-disconnect-stats", expected_stats=after_disconnect, total=0,
            offset=0, limit=1024, no_list=True,
        )
        check_json(
            "after-disconnect-details", expected_stats=after_disconnect, total=4,
            offset=0, limit=1024, subs_list=INTERNAL,
        )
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
        print(f"HTTP subsz interop result: FAIL: {error}", file=sys.stderr)
        return 1
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(f"checked {len(summary['checks'])} subsz assertions from {summary['events']} events")
    print(f"HTTP subsz interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
