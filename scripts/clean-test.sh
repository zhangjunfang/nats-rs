#!/usr/bin/env bash
# Reproducible clean-environment verification for nats-rs v0.1.0.
#
# Every mutable input lives in a fresh mktemp directory: Cargo registry/cache,
# target dir, downloaded upstream release, and Python dependency target.
# Nothing is installed system-wide, and the fresh directory is removed on exit.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# Non-login WSL shells do not source ~/.profile; expose the preinstalled Rust
# toolchain explicitly. All Cargo caches/config still live under WORK_ROOT.
export PATH="${CARGO_BIN_DIR:-$HOME/.cargo/bin}:$PATH"

ARTIFACT_DIR="${ARTIFACT_DIR:-$ROOT/artifacts/verification/v0.1.0}"
WORK_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/nats-rs-clean.XXXXXXXX")"
VERSION="$(tr -d '[:space:]' < "$ROOT/VERSION")"
UPSTREAM_VERSION="2.15.4"
REFERENCE_TARBALL="nats-server-v${UPSTREAM_VERSION}-linux-amd64.tar.gz"
REFERENCE_URL="https://github.com/nats-io/nats-server/releases/download/v${UPSTREAM_VERSION}"

cleanup() {
  local status=$?
  if [[ "${KEEP_WORK:-0}" == "1" ]]; then
    echo "keeping clean work directory: $WORK_ROOT"
  else
    rm -rf -- "$WORK_ROOT"
  fi
  exit "$status"
}
trap cleanup EXIT

export CARGO_HOME="$WORK_ROOT/cargo-home"
export CARGO_TARGET_DIR="$WORK_ROOT/target"
export CARGO_NET_RETRY=3
export PIP_CACHE_DIR="$WORK_ROOT/pip-cache"
export PIP_DISABLE_PIP_VERSION_CHECK=1
export PYTHONDONTWRITEBYTECODE=1
export PYTHONUNBUFFERED=1
mkdir -p "$CARGO_HOME" "$CARGO_TARGET_DIR" "$PIP_CACHE_DIR" "$WORK_ROOT/reference" "$WORK_ROOT/pydeps"

WORKTREE_STATUS_BEFORE_TESTS="$(git status --short 2>/dev/null || true)"
mkdir -p "$ARTIFACT_DIR"
{
  echo "timestamp_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "workspace=$ROOT"
  echo "clean_work_root=$WORK_ROOT"
  echo "version=$VERSION"
  echo "target_nats_server=$UPSTREAM_VERSION"
  echo "uname=$(uname -a)"
  rustc --version
  cargo --version
  python3 --version
  git --version
  echo "head=$(git rev-parse HEAD 2>/dev/null || echo uncommitted)"
  echo "worktree_status_before_tests:"
  printf '%s\n' "$WORKTREE_STATUS_BEFORE_TESTS"
} | tee "$ARTIFACT_DIR/clean-environment.txt"

echo "== [1/8] download and verify official nats-server v${UPSTREAM_VERSION} =="
download() {
  local url="$1"
  local output="$2"
  local attempt
  for attempt in 1 2 3 4 5; do
    if curl -fsSL --connect-timeout 20 --retry 3 --retry-all-errors --retry-delay 2 \
      -o "$output" "$url"; then
      return 0
    fi
    echo "download attempt ${attempt} failed for ${url}; retrying..." >&2
    sleep $((attempt * 2))
  done
  return 1
}
download "$REFERENCE_URL/SHA256SUMS" "$WORK_ROOT/reference/SHA256SUMS"
download "$REFERENCE_URL/$REFERENCE_TARBALL" "$WORK_ROOT/reference/$REFERENCE_TARBALL"
(
  cd "$WORK_ROOT/reference"
  grep "  ${REFERENCE_TARBALL}$" SHA256SUMS | sha256sum -c -
) | tee "$ARTIFACT_DIR/reference-checksum.log"
tar -xzf "$WORK_ROOT/reference/$REFERENCE_TARBALL" -C "$WORK_ROOT/reference"
REFERENCE_BIN="$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64/nats-server"
[[ -x "$REFERENCE_BIN" ]] || { echo "official server binary missing" >&2; exit 1; }

echo "== [2/8] install pinned official nats-py into fresh target =="
python3 -m pip install --quiet --no-input --target "$WORK_ROOT/pydeps" \
  -r "$ROOT/tests/interop/requirements.txt" > "$ARTIFACT_DIR/pip-install.log" 2>&1
PYTHONPATH="$WORK_ROOT/pydeps" python3 - <<'PY' | tee "$ARTIFACT_DIR/python-dependencies.txt"
import importlib.metadata
print("nats-py==" + importlib.metadata.version("nats-py"))
PY

run_logged() {
  local name="$1"
  shift
  echo "== $name =="
  "$@" 2>&1 | tee "$ARTIFACT_DIR/${name}.log"
}

echo "== [3/8] format check =="
run_logged 01-cargo-fmt cargo fmt --all --check

echo "== [4/8] Clippy (warnings are errors) =="
run_logged 02-cargo-clippy cargo clippy --all-targets --locked -- -D warnings

echo "== [5/8] Rust unit and integration tests =="
run_logged 03-cargo-test cargo test --all-targets --locked

echo "== [6/8] release build and version/doc checks =="
run_logged 04-cargo-build-release cargo build --release --locked
CANDIDATE_BIN="$CARGO_TARGET_DIR/release/nats-rs"
[[ -x "$CANDIDATE_BIN" ]] || { echo "candidate binary missing" >&2; exit 1; }
run_logged 05-version-check bash "$ROOT/scripts/check-version.sh"

echo "== [7/8] official nats-server v${UPSTREAM_VERSION} differential transcript =="
python3 "$ROOT/tests/differential/core_protocol.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/differential" \
  --report "$ARTIFACT_DIR/differential-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/06-differential.log"

echo "== [8/8] official nats-py 2.17.0 interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_smoke.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/07-interop-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_smoke.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/08-interop-reference.log"

python3 - "$ARTIFACT_DIR" "$REFERENCE_BIN" "$CANDIDATE_BIN" "$VERSION" "$UPSTREAM_VERSION" <<'PY'
import hashlib
import json
import pathlib
import sys

artifact_dir = pathlib.Path(sys.argv[1])
reference_bin = pathlib.Path(sys.argv[2])
candidate_bin = pathlib.Path(sys.argv[3])
version = sys.argv[4]
upstream = sys.argv[5]

def sha256(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()

differential = json.loads((artifact_dir / "differential-report.json").read_text())
candidate_interop = json.loads((artifact_dir / "interop-candidate.json").read_text())
reference_interop = json.loads((artifact_dir / "interop-reference.json").read_text())
summary = {
    "version": version,
    "target_nats_server": upstream,
    "checks": {
        "cargo_fmt": "pass",
        "cargo_clippy": "pass",
        "cargo_test": "pass",
        "cargo_release_build": "pass",
        "version_document_sync": "pass",
        "differential": "pass" if differential["passed"] else "fail",
        "nats_py_candidate": "pass" if candidate_interop["passed"] else "fail",
        "nats_py_reference": "pass" if reference_interop["passed"] else "fail",
    },
    "differential_scenarios": differential["scenarios"],
    "reference_binary_sha256": sha256(reference_bin),
    "candidate_binary_sha256": sha256(candidate_bin),
    "clean_work_root_removed_on_exit": True,
}
(artifact_dir / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
print(json.dumps(summary, indent=2, sort_keys=True))
PY

echo "CLEAN ENVIRONMENT VERIFICATION: PASS"
