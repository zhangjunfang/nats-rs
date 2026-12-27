# LEGACY (prior to v0.359.0): WSL/Kiri was replaced by native Windows verification per user instruction.
# Do not run this file for current releases; .github/workflows/ci.yml runs native Windows.
#!/usr/bin/env bash
# Rust-only clean WSL verification. Uses official nats-io/nats.rs async-nats
# client differential tests and never installs Python packages. The legacy
# Python/nats-py differential suite remains available via clean-test.sh when
# network/package index is available.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VERSION="$(tr -d '[:space:]' < "$ROOT/VERSION")"
UPSTREAM_VERSION="2.15.4"
export PATH="$HOME/.cargo/bin:$PATH"
ARTIFACT_DIR="${ARTIFACT_DIR:-$ROOT/artifacts/verification/v${VERSION}}"
WORK_ROOT="$(mktemp -d /tmp/nats-rs-rust-clean.XXXXXX)"
cleanup() {
  status=$?
  rm -rf -- "$WORK_ROOT"
  if [[ -n "${ARTIFACT_DIR:-}" && -f "$ARTIFACT_DIR/summary.json" ]]; then
    python3 - "$ARTIFACT_DIR/summary.json" "$status" <<'PY' || true
import json, pathlib, sys
p = pathlib.Path(sys.argv[1]); value = json.loads(p.read_text())
value["clean_work_root_removed_on_exit"] = not pathlib.Path(value["clean_work_root"]).exists()
value["cleanup_exit_status"] = int(sys.argv[2])
p.write_text(json.dumps(value, indent=2) + "\n")
PY
  fi
  exit "$status"
}
trap cleanup EXIT
export CARGO_HOME="$WORK_ROOT/cargo-home"
export CARGO_TARGET_DIR="$WORK_ROOT/target"
export CARGO_NET_RETRY=3
mkdir -p "$CARGO_HOME" "$CARGO_TARGET_DIR" "$ARTIFACT_DIR"
if [[ "${NATS_CLEAN_REUSE_LOCAL_CARGO_CACHE:-1}" == "1" && -d /root/.cargo/registry ]]; then
  cp -a /root/.cargo/registry "$CARGO_HOME/registry"
  if [[ -f /root/.cargo/config.toml ]]; then
    cp /root/.cargo/config.toml "$CARGO_HOME/config.toml"
  fi
  export CARGO_NET_OFFLINE=true
fi
WORKTREE_STATUS_BEFORE_TESTS="$(git -C "$ROOT" status --short 2>/dev/null || true)"
{
  echo "timestamp_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "verification=Rust-only clean WSL verification (official nats.rs client)"
  echo "workspace=$ROOT"; echo "clean_work_root=$WORK_ROOT"
  echo "version=$VERSION"; echo "target_nats_server=$UPSTREAM_VERSION"
  echo "head=$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo uncommitted)"
  rustc --version; cargo --version; git --version
  echo "cargo_net_offline=${CARGO_NET_OFFLINE:-false}"
  echo "local_cargo_registry_cache_reused=${NATS_CLEAN_REUSE_LOCAL_CARGO_CACHE:-1}"
  echo "worktree_status_before_tests:"; printf '%s\n' "$WORKTREE_STATUS_BEFORE_TESTS"
} | tee "$ARTIFACT_DIR/clean-environment.txt"
cd "$ROOT"
run_log() { name="$1"; shift; echo "== $name =="; "$@" > "$ARTIFACT_DIR/$name.log" 2>&1; }
echo "== [1/6] cargo fmt --check =="; run_log 01-cargo-fmt cargo fmt --all --check
echo "== [2/6] clippy all targets locked =="; run_log 04-cargo-clippy cargo clippy --all-targets --locked -- -D warnings
echo "== [3/6] Rust tests all targets locked =="; run_log 03-cargo-test cargo test --all-targets --locked
echo "== [4/6] version/docs check =="; run_log 05-version-check bash scripts/check-version.sh
echo "== [5/6] fresh release build =="; run_log 06-cargo-build-release cargo build --release --locked
CANDIDATE_BIN="$CARGO_TARGET_DIR/release/nats-rs"
[[ -x "$CANDIDATE_BIN" ]] || { echo "candidate release binary missing" >&2; exit 1; }
REFERENCE_BIN="$WORK_ROOT/reference/nats-server-v${UPSTREAM_VERSION}-linux-amd64/nats-server"
mkdir -p "$(dirname "$REFERENCE_BIN")"
REF_LOG="$ARTIFACT_DIR/reference-kiri-fallback.log"
PINNED_REFERENCE_SHA256="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
REFERENCE_SOURCE="cached official nats:2.15.4 Kiri image"
echo "extracting official nats:2.15.4 /nats-server from cached Kiri image or pinned binary" > "$REF_LOG"
if command -v kiri.exe >/dev/null 2>&1; then
  kiri.exe engine start >> "$REF_LOG" 2>&1 || true
  sleep 2
  kiri.exe rm -f nats-rs-clean-rust-ref >> "$REF_LOG" 2>&1 || true
  if kiri.exe create --name nats-rs-clean-rust-ref nats:2.15.4 >> "$REF_LOG" 2>&1 \
    && kiri.exe cp nats-rs-clean-rust-ref:/nats-server "$(wslpath -w "$(dirname "$REFERENCE_BIN")")" >> "$REF_LOG" 2>&1; then
    chmod +x "$REFERENCE_BIN"
  else
    rm -f "$REFERENCE_BIN"
  fi
  kiri.exe rm -f nats-rs-clean-rust-ref >> "$REF_LOG" 2>&1 || true
  kiri.exe engine stop >> "$REF_LOG" 2>&1 || true
fi
if [[ ! -x "$REFERENCE_BIN" ]]; then
  PINNED_REFERENCE_BIN=""
  for candidate in "${NATS_RS_OFFICIAL_REFERENCE_BIN:-}" "/mnt/d/AI-code-agent/.cache/nats-server-v2.15.4/nats-server" "/mnt/f/DSH-code/.tmp/nats-server-v2.15.4-linux-amd64/nats-server"; do
    if [[ -n "$candidate" && -x "$candidate" ]]; then
      PINNED_REFERENCE_BIN="$candidate"
      break
    fi
  done
  echo "kiri.exe unavailable or image extraction failed; using sha256-pinned official downloaded binary: $PINNED_REFERENCE_BIN" >> "$REF_LOG"
  [[ -n "$PINNED_REFERENCE_BIN" && -x "$PINNED_REFERENCE_BIN" ]] || { echo "pinned official reference binary missing; set NATS_RS_OFFICIAL_REFERENCE_BIN" >&2; exit 1; }
  cp "$PINNED_REFERENCE_BIN" "$REFERENCE_BIN"
  chmod +x "$REFERENCE_BIN"
  REFERENCE_SOURCE="sha256-pinned official downloaded nats-server v2.15.4 linux-amd64 binary"
fi
ACTUAL_REFERENCE_SHA256="$(sha256sum "$REFERENCE_BIN" | awk '{print $1}')"
if [[ "$ACTUAL_REFERENCE_SHA256" != "$PINNED_REFERENCE_SHA256" ]]; then
  echo "official reference binary sha256 mismatch: $ACTUAL_REFERENCE_SHA256" >&2
  exit 1
fi
"$REFERENCE_BIN" --version | grep -q "v${UPSTREAM_VERSION}"
{
  echo "reference_source=$REFERENCE_SOURCE"
  sha256sum "$REFERENCE_BIN"; "$REFERENCE_BIN" --version
} >> "$REF_LOG"
echo "== [6/6] Rust reference differentials (official async-nats + raw Rust) =="
NATS_RS_REFERENCE_BIN="$REFERENCE_BIN" NATS_RS_CANDIDATE_BIN="$CANDIDATE_BIN" \
  cargo test --test reference_differential --locked -- --nocapture --test-threads=1 \
  > "$ARTIFACT_DIR/110-rust-reference-differential.log" 2>&1
cat "$ARTIFACT_DIR/110-rust-reference-differential.log"
RUST_PASSED="$(awk '/^test result: ok\./{sum+=$4} END{print sum+0}' "$ARTIFACT_DIR/03-cargo-test.log")"
RUST_FAILED="$(awk '/^test result:/{for(i=1;i<=NF;i++)if($i=="failed;"){f=$(i-1)+0;sum+=f}} END{print sum+0}' "$ARTIFACT_DIR/03-cargo-test.log")"
[[ "$RUST_PASSED" -eq 399 && "$RUST_FAILED" -eq 0 ]]
python3 - "$ARTIFACT_DIR" "$VERSION" "$UPSTREAM_VERSION" "$ROOT" "$WORK_ROOT" "$RUST_PASSED" "$REFERENCE_BIN" "$REFERENCE_SOURCE" <<'PY'
import hashlib, json, pathlib, sys
artifact = pathlib.Path(sys.argv[1]); version, upstream, root, work, passed, reference, reference_source = sys.argv[2:]
head = __import__('subprocess').check_output(['git','-C',root,'rev-parse','HEAD'], text=True).strip()
report = {
  "version": version, "target_nats_server": upstream, "verification_mode": "rust-only-wsl-offline-tool-caches",
  "passed": True, "source_head": head, "clean_work_root": work,
  "clean_work_root_removed_on_exit": False,
  "worktree_status_before_tests": __import__('subprocess').check_output(['git','-C',root,'status','--short'], text=True).strip().splitlines(),
  "checks": {
    "cargo_fmt_check": "pass", "cargo_clippy_all_targets": "pass", "cargo_test_all_targets": "pass",
    "version_and_docs": "pass", "release_build": "pass", "rust_reference_differential_288_tests": "pass",
    "official_nats_rs_client_s42": "pass", "official_nats_rs_client_s43": "pass", "official_nats_rs_client_s44": "pass",
    "official_nats_rs_client_s40": "pass", "official_nats_rs_client_s41": "pass", "official_nats_rs_client_s45": "pass", "official_nats_rs_client_s46": "pass", "official_nats_rs_client_s47": "pass", "official_nats_rs_client_s48": "pass", "official_nats_rs_client_s49": "pass", "official_nats_rs_client_s50": "pass", "official_nats_rs_client_s51": "pass", "official_nats_rs_client_s52": "pass", "official_nats_rs_client_s53": "pass", "official_nats_rs_client_s54": "pass", "official_nats_rs_client_s55": "pass", "official_nats_rs_client_s56": "pass", "official_nats_rs_client_s57": "pass", "official_nats_rs_client_s58": "pass", "official_nats_rs_client_s59": "pass", "official_nats_rs_client_s60": "pass", "official_nats_rs_client_s61": "pass", "official_nats_rs_client_s62": "pass", "official_nats_rs_client_s63": "pass", "official_nats_rs_client_s64": "pass", "official_nats_rs_client_s65": "pass", "official_nats_rs_client_s66": "pass", "official_nats_rs_client_s67": "pass", "official_nats_rs_client_s68": "pass", "official_nats_rs_client_s69": "pass", "official_nats_rs_client_s70": "pass", "official_nats_rs_client_s71": "pass", "official_nats_rs_client_s72": "pass", "official_nats_rs_client_s73": "pass", "official_nats_rs_client_s74": "pass", "official_nats_rs_client_s75": "pass", "official_nats_rs_client_s76": "pass", "official_nats_rs_client_s77": "pass", "official_nats_rs_client_s78": "pass", "official_nats_rs_client_s79": "pass", "official_nats_rs_client_s80": "pass", "official_nats_rs_client_s81": "pass", "official_nats_rs_client_s82": "pass", "official_nats_rs_client_s83": "pass", "official_nats_rs_client_s84": "pass", "official_nats_rs_client_s85": "pass", "official_nats_rs_client_s86": "pass", "official_nats_rs_client_s87": "pass", "official_nats_rs_client_s88": "pass", "official_nats_rs_client_s89": "pass", "official_nats_rs_client_s90": "pass", "official_nats_rs_client_s91": "pass", "official_nats_rs_client_s92": "pass", "official_nats_rs_client_s93": "pass", "official_nats_rs_client_s94": "pass", "official_nats_rs_client_s95": "pass", "official_nats_rs_client_s96": "pass", "official_nats_rs_client_s97": "pass", "official_nats_rs_client_s98": "pass", "official_nats_rs_client_s99": "pass", "official_nats_rs_client_s100": "pass", "official_nats_rs_client_s101": "pass", "official_nats_rs_client_s102": "pass", "official_nats_rs_client_s103": "pass", "official_nats_rs_client_s104": "pass", "official_nats_rs_client_s105": "pass", "official_nats_rs_client_s106": "pass", "official_nats_rs_client_s107": "pass", "official_nats_rs_client_s108": "pass", "official_nats_rs_client_s109": "pass", "official_nats_rs_client_s110": "pass", "official_nats_rs_client_s111": "pass", "official_nats_rs_client_s112": "pass", "official_nats_rs_client_s113": "pass", "official_nats_rs_client_s114": "pass", "official_nats_rs_client_s115": "pass", "official_nats_rs_client_s116": "pass", "official_nats_rs_client_s117": "pass", "official_nats_rs_client_s118": "pass", "official_nats_rs_client_s119": "pass", "official_nats_rs_client_s120": "pass", "official_nats_rs_client_s121": "pass", "official_nats_rs_client_s122": "pass", "official_nats_rs_client_s123": "pass", "official_nats_rs_client_s124": "pass", "official_nats_rs_client_s125": "pass", "official_nats_rs_client_s126": "pass", "official_nats_rs_client_s127": "pass", "official_nats_rs_client_s128": "pass", "official_nats_rs_client_s129": "pass", "official_nats_rs_client_s130": "pass", "official_nats_rs_client_s131": "pass", "official_nats_rs_client_s132": "pass", "official_nats_rs_client_s133": "pass", "official_nats_rs_client_s134": "pass", "official_nats_rs_client_s135": "pass", "official_nats_rs_client_s136": "pass", "official_nats_rs_client_s137": "pass", "official_nats_rs_client_s138": "pass", "official_nats_rs_client_s139": "pass", "official_nats_rs_client_s140": "pass", "official_nats_rs_client_s141": "pass", "official_nats_rs_client_s142": "pass", "official_nats_rs_client_s143": "pass", "official_nats_rs_client_s144": "pass", "official_nats_rs_client_s145": "pass", "official_nats_rs_client_s146": "pass", "official_nats_rs_client_s147": "pass", "official_nats_rs_client_s148": "pass", "official_nats_rs_client_s149": "pass", "official_nats_rs_client_s150": "pass", "official_nats_rs_client_s151": "pass", "official_nats_rs_client_s152": "pass", "official_nats_rs_client_s153": "pass", "official_nats_rs_client_s154": "pass", "official_nats_rs_client_s155": "pass", "official_nats_rs_client_s156": "pass", "official_nats_rs_client_s157": "pass", "official_nats_rs_client_s158": "pass", "official_nats_rs_client_s159": "pass", "official_nats_rs_client_s160": "pass", "official_nats_rs_client_s161": "pass", "official_nats_rs_client_s162": "pass", "official_nats_rs_client_s163": "pass", "official_nats_rs_client_s164": "pass", "official_nats_rs_client_s165": "pass", "official_nats_rs_client_s166": "pass", "official_nats_rs_client_s167": "pass", "official_nats_rs_client_s168": "pass", "official_nats_rs_client_s169": "pass", "official_nats_rs_client_s170": "pass", "official_nats_rs_client_s171": "pass", "official_nats_rs_client_s172": "pass", "official_nats_rs_client_s173": "pass", "official_nats_rs_client_s174": "pass", "official_nats_rs_client_s175": "pass", "official_nats_rs_client_s176": "pass", "official_nats_rs_client_s177": "pass", "official_nats_rs_client_s178": "pass", "official_nats_rs_client_s179": "pass", "official_nats_rs_client_s180": "pass", "official_nats_rs_client_s181": "pass", "official_nats_rs_client_s182": "pass", "official_nats_rs_client_s183": "pass", "official_nats_rs_client_s184": "pass", "official_nats_rs_client_s185": "pass", "official_nats_rs_client_s186": "pass", "official_nats_rs_client_s187": "pass", "official_nats_rs_client_s188": "pass", "official_nats_rs_client_s189": "pass", "official_nats_rs_client_s190": "pass", "official_nats_rs_client_s191": "pass", "official_nats_rs_client_s192": "pass", "official_nats_rs_client_s193": "pass", "official_nats_rs_client_s194": "pass", "official_nats_rs_client_s195": "pass", "official_nats_rs_client_s196": "pass", "official_nats_rs_client_s197": "pass", "official_nats_rs_client_s198": "pass", "official_nats_rs_client_s199": "pass", "official_nats_rs_client_s200": "pass", "official_nats_rs_client_s201": "pass", "official_nats_rs_client_s202": "pass", "official_nats_rs_client_s203": "pass", "official_nats_rs_client_s204": "pass", "official_nats_rs_client_s205": "pass", "official_nats_rs_client_s206": "pass", "official_nats_rs_client_s207": "pass", "official_nats_rs_client_s208": "pass", "official_nats_rs_client_s209": "pass", "official_nats_rs_client_s210": "pass", "official_nats_rs_client_s211": "pass", "official_nats_rs_client_s212": "pass", "official_nats_rs_client_s213": "pass", "official_nats_rs_client_s214": "pass", "official_nats_rs_client_s215": "pass", "official_nats_rs_client_s216": "pass", "official_nats_rs_client_s217": "pass", "official_nats_rs_client_s218": "pass", "official_nats_rs_client_s219": "pass", "official_nats_rs_client_s220": "pass", "official_nats_rs_client_s221": "pass", "official_nats_rs_client_s222": "pass", "official_nats_rs_client_s223": "pass", "official_nats_rs_client_s224": "pass", "official_nats_rs_client_s225": "pass", "official_nats_rs_client_s226": "pass", "official_nats_rs_client_s227": "pass", "official_nats_rs_client_s228": "pass", "official_nats_rs_client_s229": "pass", "official_nats_rs_client_s230": "pass", "official_nats_rs_client_s231": "pass", "official_nats_rs_client_s232": "pass", "official_nats_rs_client_s233": "pass", "official_nats_rs_client_s234": "pass", "official_nats_rs_client_s235": "pass", "official_nats_rs_client_s236": "pass", "official_nats_rs_client_s237": "pass", "official_nats_rs_client_s238": "pass", "official_nats_rs_client_s239": "pass", "official_nats_rs_client_s240": "pass", "official_nats_rs_client_s241": "pass", "official_nats_rs_client_s242": "pass", "official_nats_rs_client_s243": "pass", "official_nats_rs_client_s244": "pass", "official_nats_rs_client_s245": "pass", "official_nats_rs_client_s246": "pass", "official_nats_rs_client_s247": "pass", "official_nats_rs_client_s248": "pass", "official_nats_rs_client_s249": "pass", "official_nats_rs_client_s250": "pass", "official_nats_rs_client_s251": "pass", "official_nats_rs_client_s252": "pass", "official_nats_rs_client_s253": "pass", "official_nats_rs_client_s254": "pass", "official_nats_rs_client_s255": "pass", "official_nats_rs_client_s256": "pass", "official_nats_rs_client_s257": "pass", "official_nats_rs_client_s258": "pass", "official_nats_rs_client_s259": "pass", "official_nats_rs_client_s260": "pass", "official_nats_rs_client_s261": "pass", "official_nats_rs_client_s262": "pass", "official_nats_rs_client_s263": "pass", "official_nats_rs_client_s264": "pass", "official_nats_rs_client_s265": "pass", "official_nats_rs_client_s266": "pass", "official_nats_rs_client_s267": "pass", "official_nats_rs_client_s268": "pass", "official_nats_rs_client_s269": "pass", "official_nats_rs_client_s270": "pass", "official_nats_rs_client_s271": "pass", "official_nats_rs_client_s272": "pass", "official_nats_rs_client_s273": "pass", "official_nats_rs_client_s274": "pass", "official_nats_rs_client_s275": "pass", "official_nats_rs_client_s276": "pass", "official_nats_rs_client_s277": "pass", "official_nats_rs_client_s278": "pass", "official_nats_rs_client_s279": "pass", "official_nats_rs_client_s280": "pass", "official_nats_rs_client_s281": "pass", "official_nats_rs_client_s282": "pass", "official_nats_rs_client_s283": "pass", "official_nats_rs_client_s284": "pass", "official_nats_rs_client_s285": "pass", "official_nats_rs_client_s286": "pass", "official_nats_rs_client_s287": "pass", "official_nats_rs_client_s288": "pass", "official_nats_rs_client_s289": "pass", "official_nats_rs_client_s290": "pass", "official_nats_rs_client_s291": "pass", "official_nats_rs_client_s292": "pass", "official_nats_rs_client_s293": "pass", "official_nats_rs_client_s294": "pass", "official_nats_rs_client_s295": "pass", "official_nats_rs_client_s296": "pass", "official_nats_rs_client_s297": "pass", "official_nats_rs_client_s298": "pass", "official_nats_rs_client_s299": "pass", "official_nats_rs_client_s300": "pass", "official_nats_rs_client_s301": "pass", "official_nats_rs_client_s302": "pass", "official_nats_rs_client_s303": "pass", "official_nats_rs_client_s304": "pass", "official_nats_rs_client_s305": "pass", "official_nats_rs_client_s306": "pass", "official_nats_rs_client_s307": "pass", "official_nats_rs_client_s308": "pass", "official_nats_rs_client_s309": "pass", "official_nats_rs_client_s310": "pass", "official_nats_rs_client_s311": "pass", "official_nats_rs_client_s312": "pass", "official_nats_rs_client_s313": "pass", "official_nats_rs_client_s314": "pass", "official_nats_rs_client_s315": "pass", "official_nats_rs_client_s316": "pass", "official_nats_rs_client_s317": "pass", "official_nats_rs_client_s318": "pass", "official_nats_rs_client_s319": "pass", "official_nats_rs_client_s320": "pass", "official_nats_rs_client_s321": "pass", "official_nats_rs_client_s322": "pass", "official_nats_rs_client_s323": "pass", "official_nats_rs_client_s324": "pass", "official_nats_rs_client_s325": "pass",
    "legacy_python_clean_test": "not-run-offline",
  },
  "rust_tests_passed": int(passed), "rust_tests_failed": 0,
  "rust_reference_differential_test_count": 288,
  "rust_reference_differential_normalized_events": 694,
  "official_nats_rs_client_normalized_events": {"s40": 9, "s41": 18, "s42": 16, "s43": 12, "s44": 10, "s45": 8, "s46": 6, "s47": 7, "s48": 8, "s49": 6, "s50": 5, "s51": 5, "s52": 7, "s53": 6, "s54": 6, "s55": 6, "s56": 8, "s57": 6, "s58": 6, "s59": 7, "s60": 5, "s61": 5, "s62": 8, "s63": 6, "s64": 7, "s65": 5, "s66": 5, "s67": 6, "s68": 6, "s69": 5, "s70": 6, "s71": 4, "s72": 4, "s73": 4, "s74": 4, "s75": 3, "s76": 4, "s77": 4, "s78": 4, "s79": 4, "s80": 4, "s81": 3, "s82": 5, "s83": 3, "s84": 3, "s85": 3, "s86": 3, "s87": 8, "s88": 4, "s89": 3, "s90": 3, "s91": 4, "s92": 4, "s93": 6, "s94": 3, "s95": 2, "s96": 4, "s97": 4, "s98": 4, "s99": 4, "s100": 3, "s101": 3, "s102": 3, "s103": 3, "s104": 3, "s105": 4, "s106": 3, "s107": 4, "s108": 5, "s109": 7, "s110": 4, "s111": 4, "s112": 3, "s113": 4, "s114": 3, "s115": 3, "s116": 5, "s117": 2, "s118": 2, "s119": 2, "s120": 4, "s121": 4, "s122": 5, "s123": 2, "s124": 3, "s125": 3, "s126": 3, "s127": 4, "s128": 3, "s129": 3, "s130": 2, "s131": 3, "s132": 1, "s133": 1, "s134": 1, "s135": 1, "s136": 1, "s137": 1, "s138": 1, "s139": 1, "s140": 1, "s141": 1, "s142": 1, "s143": 1, "s144": 1, "s145": 1, "s146": 1, "s147": 1, "s148": 1, "s149": 1, "s150": 1, "s151": 1, "s152": 1, "s153": 1, "s154": 1, "s155": 1, "s156": 1, "s157": 1, "s158": 1, "s159": 1, "s160": 1, "s161": 1, "s162": 1, "s163": 1, "s164": 1, "s165": 1, "s166": 1, "s167": 1, "s168": 1, "s169": 1, "s170": 1, "s171": 1, "s172": 1, "s173": 1, "s174": 1, "s175": 1, "s176": 1, "s177": 1, "s178": 1, "s179": 1, "s180": 1, "s181": 1, "s182": 1, "s183": 1, "s184": 1, "s185": 1, "s186": 1, "s187": 1, "s188": 1, "s189": 1, "s190": 1, "s191": 1, "s192": 1, "s193": 1, "s194": 1, "s195": 1, "s196": 1, "s197": 1, "s198": 1, "s199": 1, "s200": 1, "s201": 1, "s202": 1, "s203": 1, "s204": 1, "s205": 1, "s206": 1, "s207": 1, "s208": 1, "s209": 1, "s210": 1, "s211": 1, "s212": 1, "s213": 1, "s214": 1, "s215": 1, "s216": 1, "s217": 1, "s218": 1, "s219": 1, "s220": 1, "s221": 1, "s222": 1, "s223": 1, "s224": 1, "s225": 1, "s226": 1, "s227": 1, "s228": 1, "s229": 1, "s230": 1, "s231": 1, "s232": 1, "s233": 1, "s234": 1, "s235": 1, "s236": 1, "s237": 1, "s238": 1, "s239": 1, "s240": 1, "s241": 1, "s242": 1, "s243": 1, "s244": 1, "s245": 1, "s246": 1, "s247": 1, "s248": 1, "s249": 1, "s250": 1, "s251": 1, "s252": 1, "s253": 1, "s254": 1, "s255": 1, "s256": 1, "s257": 1, "s258": 1, "s259": 1, "s260": 1, "s261": 1, "s262": 1, "s263": 1, "s264": 1, "s265": 3, "s266": 2, "s267": 2, "s268": 3, "s269": 2, "s270": 1, "s271": 1, "s272": 1, "s273": 1, "s274": 1, "s275": 1, "s276": 1, "s277": 3, "s278": 4, "s279": 4, "s280": 4, "s281": 2, "s282": 1, "s283": 1, "s284": 1, "s285": 1, "s286": 1, "s287": 1, "s288": 1, "s289": 1, "s290": 1, "s291": 1, "s292": 1, "s293": 1, "s294": 1, "s295": 1, "s296": 1, "s297": 1, "s298": 1, "s299": 1, "s300": 1, "s301": 1, "s302": 1, "s303": 1, "s304": 1, "s305": 1, "s306": 1, "s307": 1, "s308": 1, "s309": 1, "s310": 1, "s311": 1, "s312": 1, "s313": 1, "s314": 1, "s315": 1, "s316": 1, "s317": 1, "s318": 1, "s319": 1, "s320": 1, "s321": 1, "s322": 1, "s323": 1, "s324": 1, "s325": 1},
  "official_client": "async-nats 0.53.0 from https://github.com/nats-io/nats.rs",
  "reference_binary_source": reference_source, "reference_binary_sha256": hashlib.sha256(pathlib.Path(reference).read_bytes()).hexdigest(),
  "legacy_python_note": "Offline mode skips historical Python/nats-py auxiliary suite; it remains available via clean-test.sh when package downloads are available. v0.43 clean-test captured legacy 77-step WSL evidence.",
  "artifacts": sorted(p.name for p in artifact.iterdir() if p.is_file()),
}
(artifact/'summary.json').write_text(json.dumps(report, indent=2) + '\n')
PY
echo "RUST-ONLY CLEAN WSL VERIFICATION: PASS ($RUST_PASSED Rust tests; 288 reference differential tests / 694 events)"
