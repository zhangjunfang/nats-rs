#!/usr/bin/env python3
"""HTTP-only interop assertions for the S38 `/jsz` JetStream-disabled subset."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

DIFFERENTIAL = Path(__file__).resolve().parents[1] / "differential" / "monitoring_jsz.py"
SPEC = importlib.util.spec_from_file_location("monitoring_jsz_differential", DIFFERENTIAL)
assert SPEC is not None and SPEC.loader is not None
DIFF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DIFF)

EXPECTED_DISABLED = {
    "server_id": "<server_id>",
    "now": "<now>",
    "memory": 0,
    "storage": 0,
    "reserved_memory": 0,
    "reserved_storage": 0,
    "accounts": 0,
    "ha_assets": 0,
    "api": {"total": 0, "errors": 0, "level": 0},
    "disabled": True,
    "config": {"max_memory": 0, "max_storage": 0},
    "streams": 0,
    "consumers": 0,
    "messages": 0,
    "bytes": 0,
    "total": 0,
}


def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="jsz-interop-") as temp_dir:
        events = DIFF.run_suite(binary, Path(temp_dir), "interop")
        expected_count = len(DIFF.VALID_PATHS) + len(DIFF.ERROR_CASES)
        assert len(events) == expected_count == 25, (len(events), expected_count)
        expected_errors = {name: text for name, _path, text in DIFF.ERROR_CASES}
        checks: list[dict[str, Any]] = []
        for label, path, (status, content_type, body) in events:
            if label in expected_errors:
                assert status == 400, (label, status, body)
                assert content_type == "text/plain; charset=utf-8", (label, content_type)
                assert body == expected_errors[label], (label, body, expected_errors[label])
            else:
                assert status == 200, (label, status, body)
                assert content_type == "application/json", (label, content_type)
                assert isinstance(body, dict), (label, body)
                assert body == EXPECTED_DISABLED, (label, body)
            checks.append(
                {
                    "event": label,
                    "path": path,
                    "status": status,
                    "content_type": content_type,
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
        print(f"HTTP jsz interop result: FAIL: {error}", file=sys.stderr)
        return 1
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(f"checked {len(summary['checks'])} jsz assertions from {summary['events']} events")
    print(f"HTTP jsz interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
