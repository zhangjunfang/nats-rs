#!/usr/bin/env python3
"""Differential tests for v0.2.0 governance scenarios (S07-S09).

Reuses the raw NATS frame client from core_protocol.py. Launches each server
with either simple-auth CLI flags or a small upstream-compatible config file.
"""

from __future__ import annotations

import argparse
import json
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

import core_protocol as cp

WireClient = cp.WireClient
WireEof = cp.WireEof
free_port = cp.free_port


def quiet_connect(verbose: bool = False, extra: dict[str, Any] | None = None) -> str:
    options: dict[str, Any] = {
        "verbose": verbose,
        "pedantic": False,
        "headers": True,
        "protocol": 0,
        "echo": True,
    }
    if extra:
        options.update(extra)
    return "CONNECT " + json.dumps(options, separators=(",", ":")) + "\r\n"


def record_eof(client: WireClient, timeout: float = 2.5) -> None:
    try:
        frame = client.read_one(timeout)
    except WireEof:
        client.transcript.append([client.name, "eof"])
        return
    raise AssertionError(f"{client.name}: expected EOF, got {frame!r}")


@contextmanager
def launch(
    binary: Path,
    port: int,
    log_path: Path,
    *,
    extra_args: list[str] | None = None,
    config_text: str | None = None,
    probe_info: bool = True,
) -> Iterator[subprocess.Popen[bytes]]:
    extra_args = extra_args or []
    if config_text is not None:
        config_path = log_path.with_suffix(".conf")
        config_path.write_text(config_text, encoding="utf-8")
        args = [str(binary), "-c", str(config_path)]
    else:
        args = [
            str(binary),
            "-a",
            "127.0.0.1",
            "-p",
            str(port),
            "-n",
            "governance-probe",
            *extra_args,
        ]
    with log_path.open("wb") as log:
        process = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 8.0
            last_error: Exception | None = None
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(
                        f"server exited early ({process.returncode}): "
                        f"{log_path.read_text(errors='replace')[-2000:]}"
                    )
                try:
                    if probe_info:
                        probe = WireClient("readiness", port, [])
                        info = probe.read_one(0.2)
                        assert info[0] == "info"
                        probe.close()
                    else:
                        # TLS-handshake-first servers send no plaintext INFO;
                        # only the TCP listener is observable without TLS.
                        probe = socket.create_connection(("127.0.0.1", port), timeout=0.2)
                        probe.close()
                    break
                except (OSError, cp.WireTimeout, WireEof, AssertionError) as error:
                    last_error = error
                    time.sleep(0.04)
            else:
                raise RuntimeError(f"server did not become ready: {last_error!r}")
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=4.0)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2.0)


def scenario_userpass(port: int, transcript: list[Any], binary: Path, log_path: Path) -> None:
    config = (
        f'host: "127.0.0.1"\nport: {port}\nserver_name: "governance-probe"\n'
    )
    # Use CLI flags for auth, upstream's documented Authorization Options.
    with launch(binary, port, log_path, extra_args=["--user", "alice", "--pass", "s3cret"]):
        good = WireClient("auth-good", port, transcript)
        good.connect_and_record_info()
        good.send(
            'CONNECT {"verbose":true,"pedantic":false,"headers":true,"protocol":0,'
            '"user":"alice","pass":"s3cret"}\r\n'
        )
        good.barrier()
        good.send_and_barrier("SUB secure 1\r\n")
        good.send_bytes(b"PUB secure 2\r\nok\r\n")
        good.barrier()

        bad_pass = WireClient("auth-bad-pass", port, transcript)
        bad_pass.connect_and_record_info()
        bad_pass.send(
            'CONNECT {"verbose":true,"user":"alice","pass":"wrong"}\r\n'
        )
        bad_pass.record_one()
        record_eof(bad_pass)

        bad_user = WireClient("auth-bad-user", port, transcript)
        bad_user.connect_and_record_info()
        bad_user.send(
            'CONNECT {"verbose":true,"user":"mallory","pass":"s3cret"}\r\n'
        )
        bad_user.record_one()
        record_eof(bad_user)

        missing = WireClient("auth-missing", port, transcript)
        missing.connect_and_record_info()
        missing.send("CONNECT {}\r\n")
        missing.record_one()
        record_eof(missing)

        ping_first = WireClient("auth-ping-first", port, transcript)
        ping_first.connect_and_record_info()
        ping_first.send("PING\r\n")
        ping_first.record_one()
        record_eof(ping_first)

        # A second CONNECT is re-authenticated and its missing credential
        # fields retain the previously accepted options.
        good.send('CONNECT {"verbose":false}\r\nPING\r\n')
        good.barrier()
        good.send(
            'CONNECT {"verbose":false,"user":"alice","pass":"wrong"}\r\n'
        )
        good.record_one()
        record_eof(good)

        # Keep the 2-second auth-timeout wait last: otherwise the upstream
        # short first client PING (capped at 2s) can race this transcript's
        # PING/PONG ordering while other clients are still open.
        timeout = WireClient("auth-timeout", port, transcript)
        timeout.connect_and_record_info()
        timeout.record_one(4.0)
        record_eof(timeout, 2.0)
        _ = config


def scenario_token(port: int, transcript: list[Any], binary: Path, log_path: Path) -> None:
    with launch(binary, port, log_path, extra_args=["--auth", "topsecret"]):
        good = WireClient("token-good", port, transcript)
        info = good.connect_and_record_info()
        assert info[1].get("auth_required") is True
        good.send(
            'CONNECT {"verbose":true,"pedantic":false,"headers":true,"protocol":0,'
            '"auth_token":"topsecret"}\r\nPING\r\n'
        )
        good.barrier()
        good.close()

        bad = WireClient("token-bad", port, transcript)
        bad.connect_and_record_info()
        bad.send('CONNECT {"verbose":true,"auth_token":"nope"}\r\n')
        bad.record_one()
        record_eof(bad)

        userpass = WireClient("token-but-userpass", port, transcript)
        userpass.connect_and_record_info()
        userpass.send(
            'CONNECT {"verbose":true,"user":"alice","pass":"topsecret"}\r\n'
        )
        userpass.record_one()
        record_eof(userpass)


def scenario_precedence(port: int, transcript: list[Any], binary: Path, log_path: Path) -> None:
    with launch(
        binary,
        port,
        log_path,
        extra_args=["--user", "alice", "--pass", "s3cret", "--auth", "topsecret"],
    ):
        token = WireClient("precedence-token", port, transcript)
        token.connect_and_record_info()
        token.send(
            'CONNECT {"verbose":true,"pedantic":false,"headers":true,"protocol":0,'
            '"auth_token":"topsecret"}\r\nPING\r\n'
        )
        token.barrier()
        token.close()

        password = WireClient("precedence-password", port, transcript)
        password.connect_and_record_info()
        password.send(
            'CONNECT {"verbose":true,"user":"alice","pass":"s3cret"}\r\n'
        )
        password.record_one()
        record_eof(password)


def scenario_password_only(port: int, transcript: list[Any], binary: Path, log_path: Path) -> None:
    with launch(binary, port, log_path, extra_args=["--pass", "onlypass"]):
        client = WireClient("password-only", port, transcript)
        info = client.connect_and_record_info()
        assert "auth_required" not in info[1]
        client.send(quiet_connect(verbose=True) + "PING\r\n")
        client.barrier()
        client.close()


def scenario_keepalive(port: int, transcript: list[Any], binary: Path, log_path: Path) -> None:
    config = (
        f'host: "127.0.0.1"\nport: {port}\nserver_name: "governance-probe"\n'
        'ping_interval: "120ms"\nping_max: 2\n'
    )
    with launch(binary, port, log_path, config_text=config):
        stale = WireClient("keepalive-stale", port, transcript)
        stale.connect_and_record_info()
        stale.send(quiet_connect())
        # First timer is capped at min(interval, 2s) and randomized by <=20%;
        # with 120ms interval the stale sequence completes well under 2s.
        for _ in range(3):
            stale.record_one(2.5)
        record_eof(stale, 1.0)
        stale.close()

        responsive = WireClient("keepalive-responsive", port, transcript)
        responsive.connect_and_record_info()
        responsive.send(quiet_connect())
        answered = 0
        deadline = time.monotonic() + 4.0
        while answered < 3 and time.monotonic() < deadline:
            frame = responsive.read_one(2.5)
            if frame == ["ping"]:
                responsive.send("PONG\r\n")
                answered += 1
            else:
                raise AssertionError(f"responsive client got unexpected frame {frame!r}")
        if answered != 3:
            raise AssertionError("did not receive three server PINGs")
        # A client-initiated PING after the PONG cycles must still be answered;
        # answer any server PING that races with the client PING.
        responsive.send("PING\r\n")
        client_pong_seen = False
        deadline = time.monotonic() + 2.0
        while not client_pong_seen and time.monotonic() < deadline:
            frame = responsive.read_one(1.5)
            if frame == ["pong"]:
                client_pong_seen = True
            elif frame == ["ping"]:
                responsive.send("PONG\r\n")
            else:
                raise AssertionError(f"unexpected frame while checking liveness: {frame!r}")
        assert client_pong_seen
        transcript.append(
            ["keepalive-responsive", "invariant", {"pings_answered": answered, "still_alive": True}]
        )
        responsive.close()


def scenario_connection_limit(port: int, transcript: list[Any], binary: Path, log_path: Path) -> None:
    config = (
        f'host: "127.0.0.1"\nport: {port}\nserver_name: "governance-probe"\n'
        "max_connections: 2\n"
    )
    with launch(binary, port, log_path, config_text=config):
        first = WireClient("conn-limit-1", port, transcript)
        first.connect_and_record_info()
        first.send(quiet_connect(verbose=True) + "PING\r\n")
        first.barrier()
        second = WireClient("conn-limit-2", port, transcript)
        second.connect_and_record_info()
        second.send(quiet_connect(verbose=False) + "PING\r\n")
        second.barrier()

        rejected = WireClient("conn-limit-3", port, transcript)
        rejected.connect_and_record_info()
        rejected.record_one()
        record_eof(rejected)

        first.close()
        time.sleep(0.2)
        replacement = WireClient("conn-limit-replacement", port, transcript)
        replacement.connect_and_record_info()
        replacement.send(quiet_connect(verbose=False) + "PING\r\n")
        replacement.barrier()

        second.close()
        replacement.close()


def scenario_subscription_limit(
    port: int, transcript: list[Any], binary: Path, log_path: Path
) -> None:
    config = (
        f'host: "127.0.0.1"\nport: {port}\nserver_name: "governance-probe"\n'
        "max_connections: 10\nmax_subscriptions: 2\n"
    )
    with launch(binary, port, log_path, config_text=config):
        client = WireClient("sub-limit", port, transcript)
        client.connect_and_record_info()
        client.send(quiet_connect(verbose=True) + "PING\r\n")
        client.barrier()
        client.send_and_barrier("SUB one a\r\nSUB two b\r\n")
        client.send_and_barrier("SUB three c\r\n")
        # Upstream checks max subscriptions before the duplicate-sid check.
        client.send_and_barrier("SUB ignored a\r\n")
        client.send_and_barrier("UNSUB a\r\n")
        client.send_and_barrier("SUB three c\r\n")
        client.send_and_barrier("UNSUB b 1\r\n")
        client.send_bytes(b"PUB two 1\r\nx\r\n")
        client.barrier()
        # The auto-unsubscribe freed a slot.
        client.send_and_barrier("SUB four d\r\n")
        client.send_and_barrier("SUB five e\r\n")
        client.close()


Scenario = Callable[[int, list[Any], Path, Path], None]
SCENARIOS: list[tuple[str, Scenario]] = [
    ("S07-userpass-auth", scenario_userpass),
    ("S07-token-auth", scenario_token),
    ("S07-token-precedence", scenario_precedence),
    ("S07-password-only-not-auth", scenario_password_only),
    ("S08-keepalive", scenario_keepalive),
    ("S09-connection-limit", scenario_connection_limit),
    ("S09-subscription-limit", scenario_subscription_limit),
]


def run_suite(binary: Path, work_dir: Path, label: str) -> dict[str, list[Any]]:
    results: dict[str, list[Any]] = {}
    for name, scenario in SCENARIOS:
        port = free_port()
        transcript: list[Any] = []
        log_path = work_dir / f"{label}-{name}.log"
        scenario(port, transcript, binary, log_path)
        results[name] = transcript
    return results


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args()
    reference = args.reference.resolve()
    candidate = args.candidate.resolve()
    for path in (reference, candidate):
        if not path.is_file():
            parser.error(f"server binary does not exist: {path}")
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-governance-"))
    work_dir.mkdir(parents=True, exist_ok=True)

    reference_results = run_suite(reference, work_dir, "reference")
    candidate_results = run_suite(candidate, work_dir, "candidate")
    reports = []
    all_passed = True
    for name, _ in SCENARIOS:
        same = reference_results[name] == candidate_results[name]
        all_passed = all_passed and same
        reports.append(
            {
                "scenario": name,
                "equal": same,
                "reference_events": len(reference_results[name]),
                "candidate_events": len(candidate_results[name]),
            }
        )
        if same:
            print(f"[PASS] {name}: {len(reference_results[name])} normalized events")
        else:
            print(f"[DIFF] {name}", file=sys.stderr)
            left_all, right_all = reference_results[name], candidate_results[name]
            for index in range(max(len(left_all), len(right_all))):
                left = left_all[index] if index < len(left_all) else "<missing>"
                right = right_all[index] if index < len(right_all) else "<missing>"
                if left != right:
                    print(f"  at {index}: reference={left!r}", file=sys.stderr)
                    print(f"             candidate={right!r}", file=sys.stderr)
                    break

    report = {
        "reference": str(reference),
        "candidate": str(candidate),
        "target_nats_server": "v2.15.4",
        "passed": all_passed,
        "scenarios": reports,
        "reference_transcripts": reference_results,
        "candidate_transcripts": candidate_results,
    }
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"report: {args.report}")
    print(f"governance differential result: {'PASS' if all_passed else 'FAIL'}")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
