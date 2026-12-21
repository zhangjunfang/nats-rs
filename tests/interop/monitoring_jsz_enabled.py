#!/usr/bin/env python3
"""HTTP-only interop assertions for the S39 pristine JetStream-enabled `/jsz` projection."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

DIFFERENTIAL = Path(__file__).resolve().parents[1] / "differential" / "monitoring_jsz_enabled.py"
SPEC = importlib.util.spec_from_file_location("monitoring_jsz_enabled_differential", DIFFERENTIAL)
assert SPEC is not None and SPEC.loader is not None
DIFF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DIFF)

ACCOUNT_DETAILS = [{
    "name": "$G",
    "id": "$G",
    "memory": 0,
    "storage": 0,
    "reserved_memory": 18446744073709551615,
    "reserved_storage": 18446744073709551615,
    "accounts": 0,
    "ha_assets": 0,
    "api": {"total": 0, "errors": 0, "level": 0},
}]

INCLUDE_ACCOUNTS = {
    "default": False,
    "accounts": True,
    "streams": True,
    "consumers": True,
    "direct-consumers": False,
    "config": False,
    "raft": False,
    "stream-leader-only": False,
    "leader-only-one": False,
    "leader-only-true": False,
    "acc-g": True,
    "acc-unknown": False,
    "acc-sys": False,
    "all-flags-acc-g": True,
    "accounts-offset1-limit1": False,
    "accounts-offsetneg-limitneg": True,
    "accounts-offset0-limit2": True,
    "accounts-offset5-limit1": False,
    "acc-unknown-accounts": True,
    "acc-unknown-streams": False,
    "acc-unknown-consumers": False,
    "direct-consumers-acc-g": True,
    "leader-only-false": False,
    "accounts-offset1-limitneg": True,
}


def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="jsz-enabled-interop-") as temp_dir:
        work_dir = Path(temp_dir)
        events = DIFF.run_suite(binary, work_dir, "interop")
        expected_count = len(DIFF.VALID_PATHS) + len(DIFF.ERROR_CASES)
        assert len(events) == expected_count == 28, (len(events), expected_count)
        store_dir = str(work_dir / "jetstream-store" / "jetstream")
        expected_base = {
            "server_id": "<server_id>",
            "now": "<now>",
            "memory": 0,
            "storage": 0,
            "reserved_memory": 0,
            "reserved_storage": 0,
            "accounts": 1,
            "ha_assets": 0,
            "api": {"total": 0, "errors": 0, "level": 5},
            "config": {
                "max_memory": "<machine_max_memory>",
                "max_storage": "<machine_max_storage>",
                "store_dir": store_dir,
                "strict": True,
                "sync_interval": 120000000000,
            },
            "limits": {"default_max_consumers": 1000},
            "streams": 0,
            "consumers": 0,
            "messages": 0,
            "bytes": 0,
            "total": 1,
        }
        expected_errors = {name: text for name, _path, text in DIFF.ERROR_CASES}
        checks: list[dict[str, Any]] = []
        for label, path, (status, content_type, body) in events:
            if label in expected_errors:
                assert status == 400, (label, status, body)
                assert content_type == "text/plain; charset=utf-8", (label, content_type)
                assert body == expected_errors[label], (label, body, expected_errors[label])
            else:
                assert label in INCLUDE_ACCOUNTS, label
                assert status == 200, (label, status, body)
                assert content_type == "application/json", (label, content_type)
                assert isinstance(body, dict), (label, body)
                expected = json.loads(json.dumps(expected_base))
                if INCLUDE_ACCOUNTS[label]:
                    expected["account_details"] = ACCOUNT_DETAILS
                assert body == expected, (label, body, expected)
            checks.append(
                {
                    "event": label,
                    "path": path,
                    "status": status,
                    "content_type": content_type,
                    "account_details": INCLUDE_ACCOUNTS.get(label),
                }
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
        print(f"HTTP jsz-enabled interop result: FAIL: {error}", file=sys.stderr)
        return 1
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(f"checked {len(summary['checks'])} jsz-enabled assertions from {summary['events']} events")
    print(f"HTTP jsz-enabled interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
