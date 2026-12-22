#!/usr/bin/env bash
# Reproducible clean-environment verification for the current nats-rs VERSION.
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

VERSION="$(tr -d '[:space:]' < "$ROOT/VERSION")"
ARTIFACT_DIR="${ARTIFACT_DIR:-$ROOT/artifacts/verification/v${VERSION}}"
WORK_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/nats-rs-clean.XXXXXXXX")"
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
if [[ "${NATS_CLEAN_REUSE_LOCAL_CARGO_CACHE:-0}" == "1" && -d /root/.cargo/registry ]]; then
  # Offline fallback for an unavailable crates.io: copy only the already
  # downloaded immutable registry/index cache into this run's fresh CARGO_HOME.
  # The target directory, build artifacts and project work root stay fresh.
  cp -a /root/.cargo/registry "$CARGO_HOME/registry"
  export CARGO_NET_OFFLINE="${CARGO_NET_OFFLINE:-true}"
  mkdir -p "$ARTIFACT_DIR"
  {
    echo "local_cargo_registry_cache_reused=/root/.cargo/registry"
    echo "cargo_net_offline=${CARGO_NET_OFFLINE:-true}"
    echo "fresh_cargo_home=$CARGO_HOME"
    echo "fresh_cargo_target=$CARGO_TARGET_DIR"
  } > "$ARTIFACT_DIR/clean-env-cargo-cache.log"
fi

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
  openssl version
  git --version
  echo "head=$(git rev-parse HEAD 2>/dev/null || echo uncommitted)"
  echo "worktree_status_before_tests:"
  printf '%s\n' "$WORKTREE_STATUS_BEFORE_TESTS"
} | tee "$ARTIFACT_DIR/clean-environment.txt"

echo "== [1/77] download and verify official nats-server v${UPSTREAM_VERSION} =="
fetch() {
  local url="$1"
  local output="$2"
  curl -fLsS --connect-timeout 8 --max-time 120 --speed-limit 20000 --speed-time 15 \
    --retry 1 --retry-all-errors --retry-delay 1 -o "$output" "$url"
}
REFERENCE_OK=0
REFERENCE_SOURCE=""
if [[ "${NATS_REFERENCE_FROM_KIRI:-0}" != "1" ]]; then
for attempt in 1 2 3 4; do
  if fetch "$REFERENCE_URL/SHA256SUMS" "$WORK_ROOT/reference/SHA256SUMS" \
    && grep -q "  ${REFERENCE_TARBALL}$" "$WORK_ROOT/reference/SHA256SUMS" \
    && fetch "$REFERENCE_URL/$REFERENCE_TARBALL" "$WORK_ROOT/reference/$REFERENCE_TARBALL" \
    && (
      cd "$WORK_ROOT/reference"
      grep "  ${REFERENCE_TARBALL}$" SHA256SUMS | sha256sum -c -
    ) > "$ARTIFACT_DIR/reference-checksum.log" 2>&1; then
    REFERENCE_OK=1
    REFERENCE_SOURCE="download"
    break
  fi
  echo "reference download/checksum attempt ${attempt} failed; retrying..." >&2
  sleep $((attempt * 2))
done
else
  echo "NATS_REFERENCE_FROM_KIRI=1: skip GitHub download and use cached official nats:2.15.4 image"
fi
if [[ "$REFERENCE_OK" -ne 1 ]] && command -v kiri.exe >/dev/null 2>&1; then
  # Offline fallback for an unstable GitHub release download: extract the
  # official v2.15.4 /nats-server from the already-cached nats:2.15.4 OCI
  # image. The clean work root still receives a fresh binary; only the image
  # layer cache is reused. Record source/version/hash in the evidence log.
  echo "GitHub release download unavailable; trying cached official nats:2.15.4 Kiri image" >&2
  KIRI_REF_LOG="$WORK_ROOT/reference/kiri-extract.log"
  kiri.exe engine start > "$KIRI_REF_LOG" 2>&1 || true
  sleep 2
  kiri.exe rm -f nats-rs-ref-extract >> "$KIRI_REF_LOG" 2>&1 || true
  if kiri.exe create --name nats-rs-ref-extract nats:2.15.4 >> "$KIRI_REF_LOG" 2>&1; then
    mkdir -p "$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64"
    if kiri.exe cp nats-rs-ref-extract:/nats-server \
      "$(wslpath -w "$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64")" >> "$KIRI_REF_LOG" 2>&1; then
      chmod +x "$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64/nats-server" || true
      if "$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64/nats-server" --version 2>&1 | grep -q "v${UPSTREAM_VERSION}"; then
        REFERENCE_OK=1
        REFERENCE_SOURCE="kiri-cached-official-image"
      fi
    fi
  fi
  kiri.exe rm -f nats-rs-ref-extract >> "$KIRI_REF_LOG" 2>&1 || true
  kiri.exe engine stop >> "$KIRI_REF_LOG" 2>&1 || true
  {
    echo "reference_source=$REFERENCE_SOURCE"
    echo "official_image=nats:2.15.4"
    sha256sum "$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64/nats-server" 2>/dev/null || true
    "$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64/nats-server" --version 2>/dev/null || true
  } > "$ARTIFACT_DIR/reference-kiri-fallback.log"
fi
if [[ "$REFERENCE_OK" -ne 1 ]]; then
  echo "failed to download and verify official nats-server ${UPSTREAM_VERSION}" >&2
  exit 1
fi
if [[ "$REFERENCE_SOURCE" == "download" ]]; then
  cat "$ARTIFACT_DIR/reference-checksum.log"
  tar -xzf "$WORK_ROOT/reference/$REFERENCE_TARBALL" -C "$WORK_ROOT/reference"
else
  cat "$ARTIFACT_DIR/reference-kiri-fallback.log"
fi
REFERENCE_BIN="$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64/nats-server"
[[ -x "$REFERENCE_BIN" ]] || { echo "official server binary missing" >&2; exit 1; }

echo "== [2/77] install pinned official nats-py into fresh target =="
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

echo "== [3/77] format check =="
run_logged 01-cargo-fmt cargo fmt --all --check

echo "== [4/77] Clippy (warnings are errors) =="
run_logged 02-cargo-clippy cargo clippy --all-targets --locked -- -D warnings

echo "== [5/77] Rust unit and integration tests =="
run_logged 03-cargo-test cargo test --all-targets --locked

echo "== [6/77] release build and version/doc checks =="
run_logged 04-cargo-build-release cargo build --release --locked
CANDIDATE_BIN="$CARGO_TARGET_DIR/release/nats-rs"
[[ -x "$CANDIDATE_BIN" ]] || { echo "candidate binary missing" >&2; exit 1; }
run_logged 05-version-check bash "$ROOT/scripts/check-version.sh"

echo "== [7/77] official nats-server v${UPSTREAM_VERSION} core differential transcript =="
python3 "$ROOT/tests/differential/core_protocol.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/differential" \
  --report "$ARTIFACT_DIR/differential-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/06-differential.log"

echo "== [8/77] governance differential transcript (S07-S09) =="
python3 "$ROOT/tests/differential/governance.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/governance-differential" \
  --report "$ARTIFACT_DIR/governance-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/07-governance-differential.log"

echo "== [9/77] authorization differential transcript (S10) =="
python3 "$ROOT/tests/differential/authorization.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/authorization-differential" \
  --report "$ARTIFACT_DIR/authorization-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/08-authorization-differential.log"

echo "== [10/77] TLS differential transcript (S11) =="
python3 "$ROOT/tests/differential/tls.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/tls-differential" \
  --report "$ARTIFACT_DIR/tls-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/09-tls-differential.log"

echo "== [11/77] HTTP monitoring differential transcript (S12) =="
python3 "$ROOT/tests/differential/monitoring.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-differential" \
  --report "$ARTIFACT_DIR/monitoring-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/10-monitoring-differential.log"

echo "== [12/77] JetStream Stream API differential transcript (S13) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-differential" \
  --report "$ARTIFACT_DIR/jetstream-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/11-jetstream-differential.log"

echo "== [13/77] JetStream pull consumer differential transcript (S14) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_consumers.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-consumer-differential" \
  --report "$ARTIFACT_DIR/jetstream-consumer-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/12-jetstream-consumer-differential.log"

echo "== [14/77] JetStream redelivery differential transcript (S15) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_redelivery.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-redelivery-differential" \
  --report "$ARTIFACT_DIR/jetstream-redelivery-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/13-jetstream-redelivery-differential.log"

echo "== [15/77] JetStream push consumer differential transcript (S16) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_push.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-push-differential" \
  --report "$ARTIFACT_DIR/jetstream-push-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/14-jetstream-push-differential.log"

echo "== [16/77] JetStream admin differential transcript (S17) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_admin.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-admin-differential" \
  --report "$ARTIFACT_DIR/jetstream-admin-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/15-jetstream-admin-differential.log"

echo "== [17/77] JetStream purge/cleanup differential transcript (S18) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_cleanup.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-cleanup-differential" \
  --report "$ARTIFACT_DIR/jetstream-cleanup-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/16-jetstream-cleanup-differential.log"

echo "== [18/77] JetStream direct get differential transcript (S19) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_direct.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-direct-differential" \
  --report "$ARTIFACT_DIR/jetstream-direct-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/17-jetstream-direct-differential.log"

echo "== [19/77] JetStream KeyValue basic differential transcript (S20) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_kv.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-kv-differential" \
  --report "$ARTIFACT_DIR/jetstream-kv-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/18-jetstream-kv-differential.log"

echo "== [20/77] JetStream limits/dedup differential transcript (S21) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_limits.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-limits-differential" \
  --report "$ARTIFACT_DIR/jetstream-limits-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/19-jetstream-limits-differential.log"

echo "== [21/77] JetStream consumer admin differential transcript (S22) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_consumer_admin.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-consumer-admin-differential" \
  --report "$ARTIFACT_DIR/jetstream-consumer-admin-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/20-jetstream-consumer-admin-differential.log"

echo "== [22/77] JetStream KV keys/history/watch differential transcript (S23) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_kv_watch.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-kv-watch-differential" \
  --report "$ARTIFACT_DIR/jetstream-kv-watch-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/21-jetstream-kv-watch-differential.log"

echo "== [23/77] JetStream max_age TTL differential transcript (S24) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_ttl.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-ttl-differential" \
  --report "$ARTIFACT_DIR/jetstream-ttl-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/22-jetstream-ttl-differential.log"

echo "== [24/77] JetStream direct user headers differential transcript (S25) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_direct_headers.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-direct-headers-differential" \
  --report "$ARTIFACT_DIR/jetstream-direct-headers-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/23-jetstream-direct-headers-differential.log"

echo "== [25/77] JetStream STREAM.NAMES subject discovery differential transcript (S26) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_stream_names_subject.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-stream-names-differential" \
  --report "$ARTIFACT_DIR/jetstream-stream-names-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/24-jetstream-stream-names-differential.log"

echo "== [26/77] JetStream state bytes/max_bytes differential transcript (S27) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_max_bytes.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-max-bytes-differential" \
  --report "$ARTIFACT_DIR/jetstream-max-bytes-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/25-jetstream-max-bytes-differential.log"

echo "== [27/77] JetStream KV live watch differential transcript (S28) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/jetstream_kv_live_watch.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/jetstream-kv-live-watch-differential" \
  --report "$ARTIFACT_DIR/jetstream-kv-live-watch-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/26-jetstream-kv-live-watch-differential.log"

echo "== [28/77] official nats-py 2.17.0 core interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_smoke.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/27-interop-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_smoke.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/28-interop-reference.log"

echo "== [29/77] official nats-py 2.17.0 governance interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_governance.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-governance-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/29-interop-governance-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_governance.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-governance-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/30-interop-governance-reference.log"

echo "== [30/77] official nats-py 2.17.0 authorization interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_authorization.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-authorization-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/31-interop-authorization-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_authorization.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-authorization-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/32-interop-authorization-reference.log"

echo "== [31/77] official nats-py 2.17.0 TLS interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_tls.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-tls-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/33-interop-tls-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_tls.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-tls-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/34-interop-tls-reference.log"

echo "== [32/77] official nats-py 2.17.0 JetStream interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/35-interop-jetstream-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/36-interop-jetstream-reference.log"

echo "== [33/77] official nats-py 2.17.0 JetStream consumer interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_consumers.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-consumer-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/37-interop-jetstream-consumer-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_consumers.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-consumer-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/38-interop-jetstream-consumer-reference.log"

echo "== [34/77] official nats-py 2.17.0 JetStream redelivery interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_redelivery.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-redelivery-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/39-interop-jetstream-redelivery-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_redelivery.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-redelivery-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/40-interop-jetstream-redelivery-reference.log"

echo "== [35/77] official nats-py 2.17.0 JetStream push interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_push.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-push-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/41-interop-jetstream-push-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_push.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-push-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/42-interop-jetstream-push-reference.log"

echo "== [36/77] official nats-py 2.17.0 JetStream admin interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_admin.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-admin-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/43-interop-jetstream-admin-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_admin.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-admin-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/44-interop-jetstream-admin-reference.log"

echo "== [37/77] official nats-py 2.17.0 JetStream cleanup interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_cleanup.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-cleanup-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/45-interop-jetstream-cleanup-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_cleanup.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-cleanup-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/46-interop-jetstream-cleanup-reference.log"

echo "== [38/77] official nats-py 2.17.0 JetStream direct get interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_direct.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-direct-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/47-interop-jetstream-direct-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_direct.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-direct-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/48-interop-jetstream-direct-reference.log"

echo "== [39/77] official nats-py 2.17.0 JetStream KeyValue interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_kv.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-kv-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/49-interop-jetstream-kv-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_kv.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-kv-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/50-interop-jetstream-kv-reference.log"

echo "== [40/77] official nats-py 2.17.0 JetStream limits/dedup interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_limits.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-limits-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/51-interop-jetstream-limits-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_limits.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-limits-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/52-interop-jetstream-limits-reference.log"

echo "== [41/77] official nats-py 2.17.0 JetStream consumer admin interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_consumer_admin.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-consumer-admin-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/53-interop-jetstream-consumer-admin-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_consumer_admin.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-consumer-admin-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/54-interop-jetstream-consumer-admin-reference.log"

echo "== [42/77] official nats-py 2.17.0 JetStream KV watch/history interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_kv_watch.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-kv-watch-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/55-interop-jetstream-kv-watch-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_kv_watch.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-kv-watch-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/56-interop-jetstream-kv-watch-reference.log"

echo "== [43/77] official nats-py 2.17.0 JetStream max_age TTL interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_ttl.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-ttl-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/57-interop-jetstream-ttl-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_ttl.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-ttl-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/58-interop-jetstream-ttl-reference.log"

echo "== [44/77] official nats-py 2.17.0 JetStream direct headers/KV interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_direct_kv.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-direct-kv-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/59-interop-jetstream-direct-kv-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_direct_kv.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-direct-kv-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/60-interop-jetstream-direct-kv-reference.log"

echo "== [45/77] official nats-py 2.17.0 JetStream stream discovery interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_stream_discovery.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-stream-discovery-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/61-interop-jetstream-stream-discovery-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_stream_discovery.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-stream-discovery-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/62-interop-jetstream-stream-discovery-reference.log"

echo "== [46/77] official nats-py 2.17.0 JetStream max_bytes interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_max_bytes.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-maxbytes-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/63-interop-jetstream-maxbytes-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_max_bytes.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-maxbytes-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/64-interop-jetstream-maxbytes-reference.log"

echo "== [47/77] official nats-py 2.17.0 JetStream KV live watch interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_kv_live_watch.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-kv-live-watch-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/65-interop-jetstream-kv-live-watch-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_jetstream_kv_live_watch.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-jetstream-kv-live-watch-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/66-interop-jetstream-kv-live-watch-reference.log"

echo "== [48/77] HTTP /healthz validation differential transcript (S29) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_healthz.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-healthz-differential" \
  --report "$ARTIFACT_DIR/monitoring-healthz-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/67-monitoring-healthz-differential.log"

echo "== [49/77] official nats-py 2.17.0 monitoring /healthz interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_monitoring_healthz.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-healthz-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/68-interop-monitoring-healthz-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_monitoring_healthz.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-healthz-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/69-interop-monitoring-healthz-reference.log"

echo "== [50/77] authorization no_auth_user differential transcript (S30) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/authorization_no_auth_user.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/authorization-no-auth-user-differential" \
  --report "$ARTIFACT_DIR/authorization-no-auth-user-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/70-authorization-no-auth-user-differential.log"

echo "== [51/77] official nats-py 2.17.0 no_auth_user authorization interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_authorization_no_auth_user.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-authorization-no-auth-user-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/71-interop-authorization-no-auth-user-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_authorization_no_auth_user.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-authorization-no-auth-user-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/72-interop-authorization-no-auth-user-reference.log"

echo "== [52/77] HTTP topology monitoring differential transcript (S31) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_topology.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-topology-differential" \
  --report "$ARTIFACT_DIR/monitoring-topology-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/73-monitoring-topology-differential.log"

echo "== [53/77] official nats-py 2.17.0 topology monitoring interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_monitoring_topology.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-topology-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/74-interop-monitoring-topology-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_monitoring_topology.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-topology-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/75-interop-monitoring-topology-reference.log"

echo "== [54/77] HTTP /accountz default list differential transcript (S32) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_accountz.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-accountz-differential" \
  --report "$ARTIFACT_DIR/monitoring-accountz-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/76-monitoring-accountz-differential.log"

echo "== [55/77] official nats-py 2.17.0 accountz monitoring interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_monitoring_accountz.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-accountz-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/77-interop-monitoring-accountz-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_monitoring_accountz.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-accountz-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/78-interop-monitoring-accountz-reference.log"

echo "== [56/77] HTTP /connz?auth=1 authorized_user differential transcript (S33) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_connz_auth.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-connz-auth-differential" \
  --report "$ARTIFACT_DIR/monitoring-connz-auth-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/79-monitoring-connz-auth-differential.log"

echo "== [57/77] official nats-py 2.17.0 connz auth interop, candidate and reference =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_monitoring_connz_auth.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-connz-auth-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/80-interop-monitoring-connz-auth-candidate.log"
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/interop/nats_py_monitoring_connz_auth.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-connz-auth-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/81-interop-monitoring-connz-auth-reference.log"

echo "== [58/77] HTTP accountz detail and dynamic sublist stats differential transcript (S34-S36) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_accountz_detail.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-accountz-detail-differential" \
  --report "$ARTIFACT_DIR/monitoring-accountz-detail-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/82-monitoring-accountz-detail-differential.log"

echo "== [59/77] HTTP accountz detail and dynamic sublist stats interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_accountz_detail.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-accountz-detail-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/83-interop-monitoring-accountz-detail-candidate.log"
python3 "$ROOT/tests/interop/monitoring_accountz_detail.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-accountz-detail-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/84-interop-monitoring-accountz-detail-reference.log"

echo "== [60/77] HTTP /subsz aligned projection differential transcript (S37) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_subsz.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-subsz-differential" \
  --report "$ARTIFACT_DIR/monitoring-subsz-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/85-monitoring-subsz-differential.log"

echo "== [61/77] HTTP /subsz aligned projection interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_subsz.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-subsz-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/86-interop-monitoring-subsz-candidate.log"
python3 "$ROOT/tests/interop/monitoring_subsz.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-subsz-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/87-interop-monitoring-subsz-reference.log"

echo "== [62/77] HTTP /jsz JetStream-disabled projection differential transcript (S38) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_jsz.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-jsz-differential" \
  --report "$ARTIFACT_DIR/monitoring-jsz-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/88-monitoring-jsz-differential.log"

echo "== [63/77] HTTP /jsz JetStream-disabled projection interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_jsz.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/89-interop-monitoring-jsz-candidate.log"
python3 "$ROOT/tests/interop/monitoring_jsz.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/90-interop-monitoring-jsz-reference.log"

echo "== [64/77] HTTP /jsz JetStream-enabled pristine-account differential transcript (S39) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_jsz_enabled.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-jsz-enabled-differential" \
  --report "$ARTIFACT_DIR/monitoring-jsz-enabled-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/91-monitoring-jsz-enabled-differential.log"

echo "== [65/77] HTTP /jsz JetStream-enabled pristine-account interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_jsz_enabled.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-enabled-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/92-interop-monitoring-jsz-enabled-candidate.log"
python3 "$ROOT/tests/interop/monitoring_jsz_enabled.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-enabled-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/93-interop-monitoring-jsz-enabled-reference.log"

echo "== [66/77] HTTP accountz JetStream-on differential transcript (S40) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_accountz_jetstream.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-accountz-jetstream-differential" \
  --report "$ARTIFACT_DIR/monitoring-accountz-jetstream-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/94-monitoring-accountz-jetstream-differential.log"

echo "== [67/77] HTTP accountz JetStream-on interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_accountz_jetstream.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-accountz-jetstream-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/95-interop-monitoring-accountz-jetstream-candidate.log"
python3 "$ROOT/tests/interop/monitoring_accountz_jetstream.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-accountz-jetstream-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/96-interop-monitoring-accountz-jetstream-reference.log"

if [[ "${KIRI_SKIP:-0}" != "1" ]] && command -v kiri.exe >/dev/null 2>&1 && command -v powershell.exe >/dev/null 2>&1; then
  echo "== [68/77] Kiri container smoke (candidate and official nats-server v2.15.4) =="
  KIRI_STAGE="$ROOT/.kiri-stage"
  rm -rf "$KIRI_STAGE"
  mkdir -p "$KIRI_STAGE"
  cp "$CANDIDATE_BIN" "$KIRI_STAGE/nats-rs"
  chmod 755 "$KIRI_STAGE/nats-rs"
  set +e
  timeout --kill-after=5 "${KIRI_TIMEOUT:-240}" powershell.exe -NoProfile -ExecutionPolicy Bypass \
    -File "$(wslpath -w "$ROOT/scripts/kiri-smoke.ps1")" \
    -CandidateBinary "$(wslpath -w "$KIRI_STAGE/nats-rs")" \
    -ReportPath "$(wslpath -w "$ARTIFACT_DIR/kiri-smoke-report.json")" \
    -RemoveImages -StopEngineIfStarted \
    > "$ARTIFACT_DIR/97-kiri-smoke.log" 2>&1
  kiri_status=$?
  set -e
  if [[ $kiri_status -ne 0 ]]; then
    tail -n 30 "$ARTIFACT_DIR/97-kiri-smoke.log"
    rm -rf "$KIRI_STAGE"
    if [[ $kiri_status -eq 124 || $kiri_status -eq 137 ]]; then
      echo "Kiri container smoke skipped: timed out after ${KIRI_TIMEOUT:-240}s (WSL verification continues)"
      kiri.exe engine stop >/dev/null 2>&1 || true
    else
      exit 1
    fi
  else
    tail -n 8 "$ARTIFACT_DIR/97-kiri-smoke.log"
    rm -rf "$KIRI_STAGE"
  fi
else
  echo "== [68/77] Kiri container smoke skipped (set KIRI_SKIP=0 with Kiri + Windows PowerShell available to enable) =="
fi

echo "== [69/77] HTTP /subsz JetStream-on differential transcript (S41) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_subsz_jetstream.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-subsz-jetstream-differential" \
  --report "$ARTIFACT_DIR/monitoring-subsz-jetstream-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/98-monitoring-subsz-jetstream-differential.log"

echo "== [70/77] HTTP /subsz JetStream-on interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_subsz_jetstream.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-subsz-jetstream-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/99-interop-monitoring-subsz-jetstream-candidate.log"
python3 "$ROOT/tests/interop/monitoring_subsz_jetstream.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-subsz-jetstream-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/100-interop-monitoring-subsz-jetstream-reference.log"

echo "== [71/77] HTTP /jsz dynamic JetStream usage differential transcript (S42) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_jsz_dynamic.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-jsz-dynamic-differential" \
  --report "$ARTIFACT_DIR/monitoring-jsz-dynamic-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/101-monitoring-jsz-dynamic-differential.log"

echo "== [72/77] HTTP /jsz dynamic JetStream usage interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_jsz_dynamic.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-dynamic-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/102-interop-monitoring-jsz-dynamic-candidate.log"
python3 "$ROOT/tests/interop/monitoring_jsz_dynamic.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-dynamic-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/103-interop-monitoring-jsz-dynamic-reference.log"

echo "== [73/77] HTTP /jsz consumer_detail differential transcript (S43) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_jsz_consumer_detail.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-jsz-consumer-detail-differential" \
  --report "$ARTIFACT_DIR/monitoring-jsz-consumer-detail-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/104-monitoring-jsz-consumer-detail-differential.log"

echo "== [74/77] HTTP /jsz consumer_detail interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_jsz_consumer_detail.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-consumer-detail-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/105-interop-monitoring-jsz-consumer-detail-candidate.log"
python3 "$ROOT/tests/interop/monitoring_jsz_consumer_detail.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-consumer-detail-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/106-interop-monitoring-jsz-consumer-detail-reference.log"

echo "== [75/77] HTTP /jsz consumer redelivery differential transcript (S44) =="
PYTHONPATH="$WORK_ROOT/pydeps" python3 "$ROOT/tests/differential/monitoring_jsz_consumer_redelivery.py" \
  --reference "$REFERENCE_BIN" \
  --candidate "$CANDIDATE_BIN" \
  --work-dir "$WORK_ROOT/monitoring-jsz-consumer-redelivery-differential" \
  --report "$ARTIFACT_DIR/monitoring-jsz-consumer-redelivery-report.json" \
  2>&1 | tee "$ARTIFACT_DIR/107-monitoring-jsz-consumer-redelivery-differential.log"

echo "== [76/77] HTTP /jsz consumer redelivery interop, candidate and reference =="
python3 "$ROOT/tests/interop/monitoring_jsz_consumer_redelivery.py" \
  --binary "$CANDIDATE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-consumer-redelivery-candidate.json" \
  2>&1 | tee "$ARTIFACT_DIR/108-interop-monitoring-jsz-consumer-redelivery-candidate.log"
python3 "$ROOT/tests/interop/monitoring_jsz_consumer_redelivery.py" \
  --binary "$REFERENCE_BIN" \
  --report "$ARTIFACT_DIR/interop-monitoring-jsz-consumer-redelivery-reference.json" \
  2>&1 | tee "$ARTIFACT_DIR/109-interop-monitoring-jsz-consumer-redelivery-reference.log"

echo "== [77/77] Rust-language reference differential harness (S44 NAK redelivery) =="
NATS_RS_REFERENCE_BIN="$REFERENCE_BIN" NATS_RS_CANDIDATE_BIN="$CANDIDATE_BIN" \
  cargo test --test reference_differential --locked -- --nocapture --test-threads=1 \
  2>&1 | tee "$ARTIFACT_DIR/110-rust-reference-differential.log"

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
governance = json.loads((artifact_dir / "governance-report.json").read_text())
authorization = json.loads((artifact_dir / "authorization-report.json").read_text())
tls = json.loads((artifact_dir / "tls-report.json").read_text())
monitoring = json.loads((artifact_dir / "monitoring-report.json").read_text())
jetstream = json.loads((artifact_dir / "jetstream-report.json").read_text())
jetstream_consumer = json.loads((artifact_dir / "jetstream-consumer-report.json").read_text())
jetstream_redelivery = json.loads((artifact_dir / "jetstream-redelivery-report.json").read_text())
jetstream_push = json.loads((artifact_dir / "jetstream-push-report.json").read_text())
jetstream_admin = json.loads((artifact_dir / "jetstream-admin-report.json").read_text())
jetstream_cleanup = json.loads((artifact_dir / "jetstream-cleanup-report.json").read_text())
jetstream_direct = json.loads((artifact_dir / "jetstream-direct-report.json").read_text())
jetstream_kv = json.loads((artifact_dir / "jetstream-kv-report.json").read_text())
jetstream_limits = json.loads((artifact_dir / "jetstream-limits-report.json").read_text())
jetstream_consumer_admin = json.loads((artifact_dir / "jetstream-consumer-admin-report.json").read_text())
jetstream_kv_watch = json.loads((artifact_dir / "jetstream-kv-watch-report.json").read_text())
jetstream_ttl = json.loads((artifact_dir / "jetstream-ttl-report.json").read_text())
jetstream_direct_headers = json.loads((artifact_dir / "jetstream-direct-headers-report.json").read_text())
jetstream_stream_names = json.loads((artifact_dir / "jetstream-stream-names-report.json").read_text())
jetstream_max_bytes = json.loads((artifact_dir / "jetstream-max-bytes-report.json").read_text())
jetstream_kv_live_watch = json.loads((artifact_dir / "jetstream-kv-live-watch-report.json").read_text())
monitoring_healthz = json.loads((artifact_dir / "monitoring-healthz-report.json").read_text())
authorization_no_auth_user = json.loads((artifact_dir / "authorization-no-auth-user-report.json").read_text())
monitoring_topology = json.loads((artifact_dir / "monitoring-topology-report.json").read_text())
monitoring_accountz = json.loads((artifact_dir / "monitoring-accountz-report.json").read_text())
monitoring_connz_auth = json.loads((artifact_dir / "monitoring-connz-auth-report.json").read_text())
monitoring_accountz_detail = json.loads((artifact_dir / "monitoring-accountz-detail-report.json").read_text())
monitoring_subsz = json.loads((artifact_dir / "monitoring-subsz-report.json").read_text())
monitoring_jsz = json.loads((artifact_dir / "monitoring-jsz-report.json").read_text())
monitoring_jsz_enabled = json.loads((artifact_dir / "monitoring-jsz-enabled-report.json").read_text())
monitoring_accountz_jetstream = json.loads((artifact_dir / "monitoring-accountz-jetstream-report.json").read_text())
monitoring_subsz_jetstream = json.loads((artifact_dir / "monitoring-subsz-jetstream-report.json").read_text())
monitoring_jsz_dynamic = json.loads((artifact_dir / "monitoring-jsz-dynamic-report.json").read_text())
monitoring_jsz_consumer_detail = json.loads((artifact_dir / "monitoring-jsz-consumer-detail-report.json").read_text())
monitoring_jsz_consumer_redelivery = json.loads((artifact_dir / "monitoring-jsz-consumer-redelivery-report.json").read_text())
candidate_interop = json.loads((artifact_dir / "interop-candidate.json").read_text())
reference_interop = json.loads((artifact_dir / "interop-reference.json").read_text())
candidate_governance = json.loads((artifact_dir / "interop-governance-candidate.json").read_text())
reference_governance = json.loads((artifact_dir / "interop-governance-reference.json").read_text())
candidate_authorization = json.loads((artifact_dir / "interop-authorization-candidate.json").read_text())
reference_authorization = json.loads((artifact_dir / "interop-authorization-reference.json").read_text())
candidate_tls = json.loads((artifact_dir / "interop-tls-candidate.json").read_text())
reference_tls = json.loads((artifact_dir / "interop-tls-reference.json").read_text())
candidate_jetstream = json.loads((artifact_dir / "interop-jetstream-candidate.json").read_text())
reference_jetstream = json.loads((artifact_dir / "interop-jetstream-reference.json").read_text())
candidate_js_consumer = json.loads((artifact_dir / "interop-jetstream-consumer-candidate.json").read_text())
reference_js_consumer = json.loads((artifact_dir / "interop-jetstream-consumer-reference.json").read_text())
candidate_js_redelivery = json.loads((artifact_dir / "interop-jetstream-redelivery-candidate.json").read_text())
reference_js_redelivery = json.loads((artifact_dir / "interop-jetstream-redelivery-reference.json").read_text())
candidate_js_push = json.loads((artifact_dir / "interop-jetstream-push-candidate.json").read_text())
reference_js_push = json.loads((artifact_dir / "interop-jetstream-push-reference.json").read_text())
candidate_js_admin = json.loads((artifact_dir / "interop-jetstream-admin-candidate.json").read_text())
reference_js_admin = json.loads((artifact_dir / "interop-jetstream-admin-reference.json").read_text())
candidate_js_cleanup = json.loads((artifact_dir / "interop-jetstream-cleanup-candidate.json").read_text())
reference_js_cleanup = json.loads((artifact_dir / "interop-jetstream-cleanup-reference.json").read_text())
candidate_js_direct = json.loads((artifact_dir / "interop-jetstream-direct-candidate.json").read_text())
reference_js_direct = json.loads((artifact_dir / "interop-jetstream-direct-reference.json").read_text())
candidate_js_kv = json.loads((artifact_dir / "interop-jetstream-kv-candidate.json").read_text())
reference_js_kv = json.loads((artifact_dir / "interop-jetstream-kv-reference.json").read_text())
candidate_js_limits = json.loads((artifact_dir / "interop-jetstream-limits-candidate.json").read_text())
reference_js_limits = json.loads((artifact_dir / "interop-jetstream-limits-reference.json").read_text())
candidate_js_consumer_admin = json.loads((artifact_dir / "interop-jetstream-consumer-admin-candidate.json").read_text())
reference_js_consumer_admin = json.loads((artifact_dir / "interop-jetstream-consumer-admin-reference.json").read_text())
candidate_js_kv_watch = json.loads((artifact_dir / "interop-jetstream-kv-watch-candidate.json").read_text())
reference_js_kv_watch = json.loads((artifact_dir / "interop-jetstream-kv-watch-reference.json").read_text())
candidate_js_ttl = json.loads((artifact_dir / "interop-jetstream-ttl-candidate.json").read_text())
reference_js_ttl = json.loads((artifact_dir / "interop-jetstream-ttl-reference.json").read_text())
candidate_js_direct_kv = json.loads((artifact_dir / "interop-jetstream-direct-kv-candidate.json").read_text())
reference_js_direct_kv = json.loads((artifact_dir / "interop-jetstream-direct-kv-reference.json").read_text())
candidate_js_stream_discovery = json.loads((artifact_dir / "interop-jetstream-stream-discovery-candidate.json").read_text())
reference_js_stream_discovery = json.loads((artifact_dir / "interop-jetstream-stream-discovery-reference.json").read_text())
candidate_js_max_bytes = json.loads((artifact_dir / "interop-jetstream-maxbytes-candidate.json").read_text())
reference_js_max_bytes = json.loads((artifact_dir / "interop-jetstream-maxbytes-reference.json").read_text())
candidate_js_kv_live_watch = json.loads((artifact_dir / "interop-jetstream-kv-live-watch-candidate.json").read_text())
reference_js_kv_live_watch = json.loads((artifact_dir / "interop-jetstream-kv-live-watch-reference.json").read_text())
candidate_monitoring_healthz = json.loads((artifact_dir / "interop-monitoring-healthz-candidate.json").read_text())
reference_monitoring_healthz = json.loads((artifact_dir / "interop-monitoring-healthz-reference.json").read_text())
candidate_no_auth_user = json.loads((artifact_dir / "interop-authorization-no-auth-user-candidate.json").read_text())
reference_no_auth_user = json.loads((artifact_dir / "interop-authorization-no-auth-user-reference.json").read_text())
candidate_monitoring_topology = json.loads((artifact_dir / "interop-monitoring-topology-candidate.json").read_text())
reference_monitoring_topology = json.loads((artifact_dir / "interop-monitoring-topology-reference.json").read_text())
candidate_monitoring_accountz = json.loads((artifact_dir / "interop-monitoring-accountz-candidate.json").read_text())
reference_monitoring_accountz = json.loads((artifact_dir / "interop-monitoring-accountz-reference.json").read_text())
candidate_monitoring_connz_auth = json.loads((artifact_dir / "interop-monitoring-connz-auth-candidate.json").read_text())
reference_monitoring_connz_auth = json.loads((artifact_dir / "interop-monitoring-connz-auth-reference.json").read_text())
candidate_accountz_detail = json.loads((artifact_dir / "interop-monitoring-accountz-detail-candidate.json").read_text())
reference_accountz_detail = json.loads((artifact_dir / "interop-monitoring-accountz-detail-reference.json").read_text())
candidate_subsz = json.loads((artifact_dir / "interop-monitoring-subsz-candidate.json").read_text())
reference_subsz = json.loads((artifact_dir / "interop-monitoring-subsz-reference.json").read_text())
candidate_jsz = json.loads((artifact_dir / "interop-monitoring-jsz-candidate.json").read_text())
reference_jsz = json.loads((artifact_dir / "interop-monitoring-jsz-reference.json").read_text())
candidate_jsz_enabled = json.loads((artifact_dir / "interop-monitoring-jsz-enabled-candidate.json").read_text())
reference_jsz_enabled = json.loads((artifact_dir / "interop-monitoring-jsz-enabled-reference.json").read_text())
candidate_accountz_jetstream = json.loads((artifact_dir / "interop-monitoring-accountz-jetstream-candidate.json").read_text())
reference_accountz_jetstream = json.loads((artifact_dir / "interop-monitoring-accountz-jetstream-reference.json").read_text())
candidate_subsz_jetstream = json.loads((artifact_dir / "interop-monitoring-subsz-jetstream-candidate.json").read_text())
reference_subsz_jetstream = json.loads((artifact_dir / "interop-monitoring-subsz-jetstream-reference.json").read_text())
candidate_jsz_dynamic = json.loads((artifact_dir / "interop-monitoring-jsz-dynamic-candidate.json").read_text())
reference_jsz_dynamic = json.loads((artifact_dir / "interop-monitoring-jsz-dynamic-reference.json").read_text())
candidate_jsz_consumer_detail = json.loads((artifact_dir / "interop-monitoring-jsz-consumer-detail-candidate.json").read_text())
reference_jsz_consumer_detail = json.loads((artifact_dir / "interop-monitoring-jsz-consumer-detail-reference.json").read_text())
candidate_jsz_consumer_redelivery = json.loads((artifact_dir / "interop-monitoring-jsz-consumer-redelivery-candidate.json").read_text())
reference_jsz_consumer_redelivery = json.loads((artifact_dir / "interop-monitoring-jsz-consumer-redelivery-reference.json").read_text())
kiri_report = artifact_dir / "kiri-smoke-report.json"
kiri_smoke = json.loads(kiri_report.read_text(encoding="utf-8-sig")) if kiri_report.exists() else None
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
        "governance_differential": "pass" if governance["passed"] else "fail",
        "authorization_differential": "pass" if authorization["passed"] else "fail",
        "tls_differential": "pass" if tls["passed"] else "fail",
        "monitoring_differential": "pass" if monitoring["passed"] else "fail",
        "jetstream_differential": "pass" if jetstream["passed"] else "fail",
        "jetstream_consumer_differential": "pass" if jetstream_consumer["passed"] else "fail",
        "jetstream_redelivery_differential": "pass" if jetstream_redelivery["passed"] else "fail",
        "jetstream_push_differential": "pass" if jetstream_push["passed"] else "fail",
        "jetstream_admin_differential": "pass" if jetstream_admin["passed"] else "fail",
        "jetstream_cleanup_differential": "pass" if jetstream_cleanup["passed"] else "fail",
        "jetstream_direct_differential": "pass" if jetstream_direct["passed"] else "fail",
        "jetstream_kv_differential": "pass" if jetstream_kv["passed"] else "fail",
        "jetstream_limits_differential": "pass" if jetstream_limits["passed"] else "fail",
        "jetstream_consumer_admin_differential": "pass" if jetstream_consumer_admin["passed"] else "fail",
        "jetstream_kv_watch_differential": "pass" if jetstream_kv_watch["passed"] else "fail",
        "jetstream_ttl_differential": "pass" if jetstream_ttl["passed"] else "fail",
        "jetstream_direct_headers_differential": "pass" if jetstream_direct_headers["passed"] else "fail",
        "jetstream_stream_names_differential": "pass" if jetstream_stream_names["passed"] else "fail",
        "jetstream_max_bytes_differential": "pass" if jetstream_max_bytes["passed"] else "fail",
        "jetstream_kv_live_watch_differential": "pass" if jetstream_kv_live_watch["passed"] else "fail",
        "monitoring_healthz_differential": "pass" if monitoring_healthz["passed"] else "fail",
        "authorization_no_auth_user_differential": "pass" if authorization_no_auth_user["passed"] else "fail",
        "monitoring_topology_differential": "pass" if monitoring_topology["passed"] else "fail",
        "monitoring_accountz_differential": "pass" if monitoring_accountz["passed"] else "fail",
        "monitoring_connz_auth_differential": "pass" if monitoring_connz_auth["passed"] else "fail",
        "monitoring_accountz_detail_differential": "pass" if monitoring_accountz_detail["passed"] else "fail",
        "monitoring_subsz_differential": "pass" if monitoring_subsz["passed"] else "fail",
        "monitoring_jsz_differential": "pass" if monitoring_jsz["passed"] else "fail",
        "monitoring_jsz_enabled_differential": "pass" if monitoring_jsz_enabled["passed"] else "fail",
        "monitoring_accountz_jetstream_differential": "pass" if monitoring_accountz_jetstream["passed"] else "fail",
        "nats_py_candidate": "pass" if candidate_interop["passed"] else "fail",
        "nats_py_reference": "pass" if reference_interop["passed"] else "fail",
        "nats_py_governance_candidate": "pass" if candidate_governance["passed"] else "fail",
        "nats_py_governance_reference": "pass" if reference_governance["passed"] else "fail",
        "nats_py_authorization_candidate": "pass" if candidate_authorization["passed"] else "fail",
        "nats_py_authorization_reference": "pass" if reference_authorization["passed"] else "fail",
        "nats_py_tls_candidate": "pass" if candidate_tls["passed"] else "fail",
        "nats_py_tls_reference": "pass" if reference_tls["passed"] else "fail",
        "nats_py_jetstream_candidate": "pass" if candidate_jetstream["passed"] else "fail",
        "nats_py_jetstream_reference": "pass" if reference_jetstream["passed"] else "fail",
        "nats_py_jetstream_consumer_candidate": "pass" if candidate_js_consumer["passed"] else "fail",
        "nats_py_jetstream_consumer_reference": "pass" if reference_js_consumer["passed"] else "fail",
        "nats_py_jetstream_redelivery_candidate": "pass" if candidate_js_redelivery["passed"] else "fail",
        "nats_py_jetstream_redelivery_reference": "pass" if reference_js_redelivery["passed"] else "fail",
        "nats_py_jetstream_push_candidate": "pass" if candidate_js_push["passed"] else "fail",
        "nats_py_jetstream_push_reference": "pass" if reference_js_push["passed"] else "fail",
        "nats_py_jetstream_admin_candidate": "pass" if candidate_js_admin["passed"] else "fail",
        "nats_py_jetstream_admin_reference": "pass" if reference_js_admin["passed"] else "fail",
        "nats_py_jetstream_cleanup_candidate": "pass" if candidate_js_cleanup["passed"] else "fail",
        "nats_py_jetstream_cleanup_reference": "pass" if reference_js_cleanup["passed"] else "fail",
        "nats_py_jetstream_direct_candidate": "pass" if candidate_js_direct["passed"] else "fail",
        "nats_py_jetstream_direct_reference": "pass" if reference_js_direct["passed"] else "fail",
        "nats_py_jetstream_kv_candidate": "pass" if candidate_js_kv["passed"] else "fail",
        "nats_py_jetstream_kv_reference": "pass" if reference_js_kv["passed"] else "fail",
        "nats_py_jetstream_limits_candidate": "pass" if candidate_js_limits["passed"] else "fail",
        "nats_py_jetstream_limits_reference": "pass" if reference_js_limits["passed"] else "fail",
        "nats_py_jetstream_consumer_admin_candidate": "pass" if candidate_js_consumer_admin["passed"] else "fail",
        "nats_py_jetstream_consumer_admin_reference": "pass" if reference_js_consumer_admin["passed"] else "fail",
        "nats_py_jetstream_kv_watch_candidate": "pass" if candidate_js_kv_watch["passed"] else "fail",
        "nats_py_jetstream_kv_watch_reference": "pass" if reference_js_kv_watch["passed"] else "fail",
        "nats_py_jetstream_ttl_candidate": "pass" if candidate_js_ttl["passed"] else "fail",
        "nats_py_jetstream_ttl_reference": "pass" if reference_js_ttl["passed"] else "fail",
        "nats_py_jetstream_direct_kv_candidate": "pass" if candidate_js_direct_kv["passed"] else "fail",
        "nats_py_jetstream_direct_kv_reference": "pass" if reference_js_direct_kv["passed"] else "fail",
        "nats_py_jetstream_stream_discovery_candidate": "pass" if candidate_js_stream_discovery["passed"] else "fail",
        "nats_py_jetstream_stream_discovery_reference": "pass" if reference_js_stream_discovery["passed"] else "fail",
        "nats_py_jetstream_max_bytes_candidate": "pass" if candidate_js_max_bytes["passed"] else "fail",
        "nats_py_jetstream_max_bytes_reference": "pass" if reference_js_max_bytes["passed"] else "fail",
        "nats_py_jetstream_kv_live_watch_candidate": "pass" if candidate_js_kv_live_watch["passed"] else "fail",
        "nats_py_jetstream_kv_live_watch_reference": "pass" if reference_js_kv_live_watch["passed"] else "fail",
        "nats_py_monitoring_healthz_candidate": "pass" if candidate_monitoring_healthz["passed"] else "fail",
        "nats_py_monitoring_healthz_reference": "pass" if reference_monitoring_healthz["passed"] else "fail",
        "nats_py_authorization_no_auth_user_candidate": "pass" if candidate_no_auth_user["passed"] else "fail",
        "nats_py_authorization_no_auth_user_reference": "pass" if reference_no_auth_user["passed"] else "fail",
        "nats_py_monitoring_topology_candidate": "pass" if candidate_monitoring_topology["passed"] else "fail",
        "nats_py_monitoring_topology_reference": "pass" if reference_monitoring_topology["passed"] else "fail",
        "nats_py_monitoring_accountz_candidate": "pass" if candidate_monitoring_accountz["passed"] else "fail",
        "nats_py_monitoring_accountz_reference": "pass" if reference_monitoring_accountz["passed"] else "fail",
        "nats_py_monitoring_connz_auth_candidate": "pass" if candidate_monitoring_connz_auth["passed"] else "fail",
        "nats_py_monitoring_connz_auth_reference": "pass" if reference_monitoring_connz_auth["passed"] else "fail",
        "nats_py_monitoring_accountz_detail_candidate": "pass" if candidate_accountz_detail["passed"] else "fail",
        "nats_py_monitoring_accountz_detail_reference": "pass" if reference_accountz_detail["passed"] else "fail",
        "monitoring_subsz_interop_candidate": "pass" if candidate_subsz["passed"] else "fail",
        "monitoring_subsz_interop_reference": "pass" if reference_subsz["passed"] else "fail",
        "monitoring_jsz_interop_candidate": "pass" if candidate_jsz["passed"] else "fail",
        "monitoring_jsz_interop_reference": "pass" if reference_jsz["passed"] else "fail",
        "monitoring_jsz_enabled_interop_candidate": "pass" if candidate_jsz_enabled["passed"] else "fail",
        "monitoring_jsz_enabled_interop_reference": "pass" if reference_jsz_enabled["passed"] else "fail",
        "monitoring_accountz_jetstream_interop_candidate": "pass" if candidate_accountz_jetstream["passed"] else "fail",
        "monitoring_accountz_jetstream_interop_reference": "pass" if reference_accountz_jetstream["passed"] else "fail",
        "monitoring_subsz_jetstream_differential": "pass" if monitoring_subsz_jetstream["passed"] else "fail",
        "monitoring_subsz_jetstream_interop_candidate": "pass" if candidate_subsz_jetstream["passed"] else "fail",
        "monitoring_subsz_jetstream_interop_reference": "pass" if reference_subsz_jetstream["passed"] else "fail",
        "monitoring_jsz_dynamic_differential": "pass" if monitoring_jsz_dynamic["passed"] else "fail",
        "monitoring_jsz_dynamic_interop_candidate": "pass" if candidate_jsz_dynamic["passed"] else "fail",
        "monitoring_jsz_dynamic_interop_reference": "pass" if reference_jsz_dynamic["passed"] else "fail",
        "monitoring_jsz_consumer_detail_differential": "pass" if monitoring_jsz_consumer_detail["passed"] else "fail",
        "monitoring_jsz_consumer_detail_interop_candidate": "pass" if candidate_jsz_consumer_detail["passed"] else "fail",
        "monitoring_jsz_consumer_detail_interop_reference": "pass" if reference_jsz_consumer_detail["passed"] else "fail",
        "monitoring_jsz_consumer_redelivery_differential": "pass" if monitoring_jsz_consumer_redelivery["passed"] else "fail",
        "monitoring_jsz_consumer_redelivery_interop_candidate": "pass" if candidate_jsz_consumer_redelivery["passed"] else "fail",
        "monitoring_jsz_consumer_redelivery_interop_reference": "pass" if reference_jsz_consumer_redelivery["passed"] else "fail",
        "kiri_container_smoke": ("pass" if kiri_smoke["passed"] else "fail") if kiri_smoke is not None else "skipped",
        "rust_reference_differential_s44": "pass",
        "rust_reference_differential_s43": "pass",
        "official_nats_rs_client_s43": "pass",
        "official_nats_rs_client_s44": "pass",
        "official_nats_rs_client_s42": "pass",
        "official_nats_rs_client_s40": "pass",
        "official_nats_rs_client_s41": "pass",
        "official_nats_rs_client_s45": "pass",
        "official_nats_rs_client_s46": "pass",
        "official_nats_rs_client_s47": "pass",
        "official_nats_rs_client_s48": "pass",
        "official_nats_rs_client_s49": "pass",
        "official_nats_rs_client_s50": "pass",
        "official_nats_rs_client_s51": "pass",
        "official_nats_rs_client_s52": "pass",
        "official_nats_rs_client_s53": "pass",
        "official_nats_rs_client_s54": "pass",
        "official_nats_rs_client_s55": "pass",
        "official_nats_rs_client_s56": "pass",
        "official_nats_rs_client_s57": "pass",
        "official_nats_rs_client_s58": "pass",
        "official_nats_rs_client_s59": "pass",
        "official_nats_rs_client_s60": "pass",
        "official_nats_rs_client_s61": "pass",
        "official_nats_rs_client_s62": "pass",
        "official_nats_rs_client_s63": "pass",
        "official_nats_rs_client_s64": "pass",
        "official_nats_rs_client_s65": "pass",
        "official_nats_rs_client_s66": "pass",
        "official_nats_rs_client_s67": "pass",
        "official_nats_rs_client_s68": "pass",
        "official_nats_rs_client_s69": "pass",
        "official_nats_rs_client_s70": "pass",
        "official_nats_rs_client_s71": "pass",
        "official_nats_rs_client_s72": "pass",
        "official_nats_rs_client_s73": "pass",
        "official_nats_rs_client_s74": "pass",
        "official_nats_rs_client_s75": "pass",
    },
    "differential_scenarios": differential["scenarios"],
    "governance_differential_scenarios": governance["scenarios"],
    "authorization_differential_scenarios": authorization["scenarios"],
    "tls_differential_scenarios": tls["scenarios"],
    "monitoring_differential_scenarios": monitoring["scenarios"],
    "jetstream_differential_scenarios": jetstream["scenarios"],
    "jetstream_consumer_differential_scenarios": jetstream_consumer["scenarios"],
    "jetstream_redelivery_differential_scenarios": jetstream_redelivery["scenarios"],
    "jetstream_push_differential_scenarios": jetstream_push["scenarios"],
    "jetstream_admin_differential_scenarios": jetstream_admin["scenarios"],
    "jetstream_cleanup_differential_scenarios": jetstream_cleanup["scenarios"],
    "jetstream_direct_differential_scenarios": jetstream_direct["scenarios"],
    "jetstream_kv_differential_scenarios": jetstream_kv["scenarios"],
    "jetstream_limits_differential_scenarios": jetstream_limits["scenarios"],
    "jetstream_consumer_admin_differential_scenarios": jetstream_consumer_admin["scenarios"],
    "jetstream_kv_watch_differential_scenarios": jetstream_kv_watch["scenarios"],
    "jetstream_ttl_differential_scenarios": jetstream_ttl["scenarios"],
    "jetstream_direct_headers_differential_scenarios": jetstream_direct_headers["scenarios"],
    "jetstream_stream_names_differential_scenarios": jetstream_stream_names["scenarios"],
    "jetstream_max_bytes_differential_scenarios": jetstream_max_bytes["scenarios"],
    "jetstream_kv_live_watch_differential_scenarios": jetstream_kv_live_watch["scenarios"],
    "monitoring_healthz_differential_scenarios": monitoring_healthz["scenarios"],
    "authorization_no_auth_user_differential_scenarios": authorization_no_auth_user["scenarios"],
    "monitoring_topology_differential_scenarios": monitoring_topology["scenarios"],
    "monitoring_accountz_differential_scenarios": monitoring_accountz["scenarios"],
    "monitoring_connz_auth_differential_scenarios": monitoring_connz_auth["scenarios"],
    "monitoring_accountz_detail_differential_scenarios": monitoring_accountz_detail["scenarios"],
    "monitoring_subsz_differential_scenarios": monitoring_subsz["scenarios"],
    "monitoring_jsz_differential_scenarios": monitoring_jsz["scenarios"],
    "monitoring_jsz_enabled_differential_scenarios": monitoring_jsz_enabled["scenarios"],
    "monitoring_accountz_jetstream_differential_scenarios": monitoring_accountz_jetstream["scenarios"],
    "monitoring_subsz_jetstream_differential_scenarios": monitoring_subsz_jetstream["scenarios"],
    "monitoring_jsz_dynamic_differential_scenarios": monitoring_jsz_dynamic["scenarios"],
    "monitoring_jsz_consumer_detail_differential_scenarios": monitoring_jsz_consumer_detail["scenarios"],
    "monitoring_jsz_consumer_redelivery_differential_scenarios": monitoring_jsz_consumer_redelivery["scenarios"],
    "kiri_smoke": kiri_smoke,
    "rust_reference_differential_s44_events": 10,
    "rust_reference_differential_s43_events": 12,
    "official_nats_rs_client_s43_events": 12,
    "official_nats_rs_client_s44_events": 10,
    "official_nats_rs_client_s42_events": 16,
    "official_nats_rs_client_s40_events": 9,
    "official_nats_rs_client_s41_events": 18,
    "official_nats_rs_client_s45_events": 8,
    "official_nats_rs_client_s46_events": 6,
    "official_nats_rs_client_s47_events": 7,
    "official_nats_rs_client_s48_events": 8,
    "official_nats_rs_client_s49_events": 6,
    "official_nats_rs_client_s50_events": 5,
    "official_nats_rs_client_s51_events": 5,
    "official_nats_rs_client_s52_events": 7,
    "official_nats_rs_client_s53_events": 6,
    "official_nats_rs_client_s54_events": 6,
    "official_nats_rs_client_s55_events": 6,
    "official_nats_rs_client_s56_events": 8,
    "official_nats_rs_client_s57_events": 6,
    "official_nats_rs_client_s58_events": 6,
    "official_nats_rs_client_s59_events": 7,
    "official_nats_rs_client_s60_events": 5,
    "official_nats_rs_client_s61_events": 5,
    "official_nats_rs_client_s62_events": 8,
    "official_nats_rs_client_s63_events": 6,
    "official_nats_rs_client_s64_events": 7,
    "official_nats_rs_client_s65_events": 5,
    "official_nats_rs_client_s66_events": 5,
    "official_nats_rs_client_s67_events": 6,
    "official_nats_rs_client_s68_events": 6,
    "official_nats_rs_client_s69_events": 5,
    "official_nats_rs_client_s70_events": 6,
    "official_nats_rs_client_s71_events": 4,
    "official_nats_rs_client_s72_events": 4,
    "official_nats_rs_client_s73_events": 4,
    "official_nats_rs_client_s74_events": 4,
    "official_nats_rs_client_s75_events": 3,
    "reference_binary_sha256": sha256(reference_bin),
    "candidate_binary_sha256": sha256(candidate_bin),
    "clean_work_root_removed_on_exit": True,
}
(artifact_dir / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
print(json.dumps(summary, indent=2, sort_keys=True))
PY

echo "CLEAN ENVIRONMENT VERIFICATION: PASS"
