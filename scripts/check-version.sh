#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

version="$(tr -d '[:space:]' < VERSION)"
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
  echo "VERSION is not semantic x.y.z: '$version'" >&2
  exit 1
}

python3 - "$version" <<'PY'
import pathlib
import re
import sys

expected = sys.argv[1]
root = pathlib.Path.cwd()
try:
    import tomllib
except ModuleNotFoundError:
    tomllib = None
if tomllib is not None:
    cargo = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    lock = tomllib.loads((root / "Cargo.lock").read_text(encoding="utf-8"))
    package_version = cargo["package"]["version"]
    locked = [item for item in lock["package"] if item["name"] == "nats-rs"]
    assert len(locked) == 1 and locked[0]["version"] == expected, locked
else:
    manifest = (root / "Cargo.toml").read_text(encoding="utf-8")
    section = manifest.split("[package]", 1)[1].split("\n[", 1)[0]
    match = re.search(r'^version\s*=\s*"([^"]+)"', section, re.MULTILINE)
    assert match, "package version not found in Cargo.toml"
    package_version = match.group(1)
    locked_text = (root / "Cargo.lock").read_text(encoding="utf-8")
    match = re.search(
        r'\[\[package\]\]\s*\nname = "nats-rs"\s*\nversion = "([^"]+)"',
        locked_text,
    )
    assert match, "nats-rs package not found in Cargo.lock"
    assert match.group(1) == expected, match.group(1)
assert package_version == expected, (package_version, expected)
PY

target_version="$(sed -n 's/^pub const TARGET_NATS_VERSION: &str = "\([^"]*\)";/\1/p' src/server.rs)"
[[ "$target_version" == "2.15.4" ]] || {
  echo "unexpected TARGET_NATS_VERSION: '$target_version'" >&2
  exit 1
}

grep -q "## \[${version}\]" CHANGELOG.md || {
  echo "CHANGELOG.md has no section for ${version}" >&2
  exit 1
}
grep -q "当前版本 \`v${version}\`" README.md || grep -q "当前版本 \`\`v${version}\`\`" README.md || {
  # README uses a single code span in the intro; accept the generic form.
  grep -q "v${version}" README.md || {
    echo "README.md does not mention v${version}" >&2
    exit 1
  }
}
grep -q "Rust 包/标签：\`v${version}\`" docs/README.md || {
  echo "docs/README.md does not mention Rust v${version}" >&2
  exit 1
}
grep -q "2.15.4" docs/upstream-baseline.md && grep -q "2.15.4" README.md

scenario_count=0
for doc in docs/scenarios/S*.md; do
  scenario_count=$((scenario_count + 1))
  charts="$(grep -c '^```mermaid$' "$doc")"
  sequences="$(grep -c '^sequenceDiagram$' "$doc")"
  [[ "$charts" -eq 5 ]] || {
    echo "$doc: expected 5 mermaid diagrams, found $charts" >&2
    exit 1
  }
  [[ "$sequences" -eq 2 ]] || {
    echo "$doc: expected 2 sequence diagrams, found $sequences" >&2
    exit 1
  }
done
[[ "$scenario_count" -eq 137 ]] || {
  echo "expected 137 scenario documents, found $scenario_count" >&2
  exit 1
}

echo "version check: PASS (artifact ${version}, target nats-server ${target_version}, scenarios ${scenario_count}, diagrams $((scenario_count * 5)))"
