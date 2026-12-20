#!/usr/bin/env python3
"""Differential tests for S10 multi-user auth and publish/subscribe permissions."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any, Callable

import core_protocol as cp
from governance import launch, quiet_connect, record_eof

WireClient = cp.WireClient
free_port = cp.free_port


def connect_as(
    name: str,
    port: int,
    transcript: list[Any],
    user: str,
    password: str,
    *,
    verbose: bool = True,
) -> WireClient:
    client = WireClient(name, port, transcript)
    info = client.connect_and_record_info()
    assert info[1].get("auth_required") is True
    options = {
        "verbose": verbose,
        "pedantic": False,
        "headers": True,
        "protocol": 0,
        "echo": True,
        "user": user,
        "pass": password,
    }
    client.send("CONNECT " + json.dumps(options, separators=(",", ":")) + "\r\n")
    client.barrier()
    return client


def config_header(port: int) -> str:
    return (
        f'host: "127.0.0.1"\nport: {port}\nserver_name: "authz-probe"\n'
        'ping_interval: "120s"\n'
    )


MULTI_USER_CONFIG = r'''
authorization {
    timeout: 0.2
    users: [
        {
            user: "alice"
            password: "alicepw"
            permissions: {
                publish: { allow: ["pub.*", "req.>"], deny: ["pub.secret"] }
                subscribe: { allow: ["sub.*", "pub.*", "inbox.>"], deny: ["sub.secret"] }
            }
        }
        {
            user: "bob"
            password: "bobpw"
            permissions: { publish: ">", subscribe: ">" }
        }
        {
            user: "carol"
            password: "carolpw"
            permissions: { publish: ["only.pub"] }
        }
    ]
}
'''


def scenario_multiuser(port: int, transcript: list[Any], binary: Path, log_path: Path) -> None:
    with launch(binary, port, log_path, config_text=config_header(port) + MULTI_USER_CONFIG):
        # Subscription permission checks, including allow matching and queue error text.
        alice = connect_as("authz-alice-sub", port, transcript, "alice", "alicepw")
        alice.send(
            "SUB sub.ok 1\r\nSUB sub.* 2\r\nSUB inbox.abc 3\r\nSUB pub.* 4\r\n"
        )
        alice.barrier()
        alice.send(
            "SUB sub.> 9\r\n"
            "SUB sub.secret 10\r\n"
            "SUB other 11\r\n"
            "SUB other workers 13\r\n"
            "SUB sub.ok workers 12\r\n"
            "SUB sub.* workers 14\r\n"
        )
        alice.barrier()
        alice.close()
        time_sleep_brief()

        # Delivery-time deny filter on a wildcard subscription that was itself allowed.
        alice_delivery = connect_as(
            "authz-alice-delivery", port, transcript, "alice", "alicepw", verbose=False
        )
        alice_delivery.send(
            "SUB sub.* d1\r\nSUB pub.* d2\r\nSUB inbox.* d3\r\n"
        )
        alice_delivery.barrier()
        bob = connect_as("authz-bob", port, transcript, "bob", "bobpw", verbose=True)

        bob.send_bytes(b"PUB sub.ok 2\r\nhi\r\n")
        bob.barrier()
        alice_delivery.record_one()
        alice_delivery.barrier()

        bob.send_bytes(b"PUB sub.secret 3\r\nbad\r\n")
        bob.barrier()
        alice_delivery.barrier()  # denied delivery: only client PING's PONG

        bob.send_bytes(b"PUB pub.ok 2\r\npb\r\n")
        bob.barrier()
        alice_delivery.record_one()
        alice_delivery.barrier()

        alice_publisher = connect_as(
            "authz-alice-publisher", port, transcript, "alice", "alicepw", verbose=True
        )
        alice_publisher.send_bytes(b"PUB pub.ok 2\r\nok\r\n")
        alice_publisher.barrier()
        alice_delivery.record_one()
        alice_delivery.barrier()

        alice_publisher.send_bytes(b"PUB pub.secret 3\r\nbad\r\n")
        alice_publisher.barrier()
        alice_delivery.barrier()

        alice_publisher.send_bytes(b"PUB other 1\r\nx\r\n")
        alice_publisher.barrier()

        alice_publisher.send_bytes(b"PUB req.anything 0\r\n\r\n")
        alice_publisher.barrier()

        header = b"NATS/1.0\r\n\r\n"
        denied_hpub = (
            f"HPUB pub.secret {len(header)} {len(header) + 3}\r\n".encode()
            + header
            + b"abc\r\n"
        )
        alice_publisher.send_bytes(denied_hpub)
        alice_publisher.barrier()

        allowed_hpub = (
            f"HPUB pub.ok {len(header)} {len(header) + 3}\r\n".encode()
            + header
            + b"abc\r\n"
        )
        alice_publisher.send_bytes(allowed_hpub)
        alice_publisher.barrier()
        alice_delivery.record_one()
        alice_delivery.barrier()
        alice_delivery.close()
        alice_publisher.close()

        # carol only configured publish; omitted subscribe section allows all.
        carol = connect_as("authz-carol", port, transcript, "carol", "carolpw", verbose=True)
        carol.send("SUB > c1\r\n")
        carol.barrier()
        carol.send_bytes(b"PUB only.pub 1\r\nz\r\n")
        carol.barrier()
        carol.send_bytes(b"PUB other 1\r\nz\r\n")
        carol.barrier()
        carol.send_bytes(b"PUB only.pub 1\r\ny\r\n")
        carol.barrier()
        carol.close()

        # Second CONNECT re-authenticates and replaces permissions atomically
        # with the new user's permissions; old subscriptions are cleared.
        switch = connect_as("authz-switch", port, transcript, "alice", "alicepw", verbose=True)
        switch.send("SUB sub.ok s1\r\n")
        switch.barrier()
        switch.send("SUB other s2\r\n")
        switch.barrier()
        switch.send(
            'CONNECT {"verbose":true,"pedantic":false,"headers":true,"protocol":0,'
            '"user":"carol","pass":"carolpw"}\r\n'
        )
        switch.barrier()
        switch.send("SUB other s2\r\nSUB sub.ok s3\r\n")
        switch.barrier()
        switch.send('CONNECT {"verbose":true,"user":"carol","pass":"wrong"}\r\n')
        switch.record_one()
        record_eof(switch)

        # Wrong password, unknown user and token-only all fail with the same visible error.
        wrong = WireClient("authz-wrong-password", port, transcript)
        wrong.connect_and_record_info()
        wrong.send('CONNECT {"verbose":true,"user":"alice","pass":"wrong"}\r\n')
        wrong.record_one()
        record_eof(wrong)

        unknown = WireClient("authz-unknown-user", port, transcript)
        unknown.connect_and_record_info()
        unknown.send('CONNECT {"verbose":true,"user":"nobody","pass":"alicepw"}\r\n')
        unknown.record_one()
        record_eof(unknown)

        token_only = WireClient("authz-token-only", port, transcript)
        token_only.connect_and_record_info()
        token_only.send('CONNECT {"verbose":true,"auth_token":"alicepw"}\r\n')
        token_only.record_one()
        record_eof(token_only)

        # Keep the silent auth-timeout probe last (configured 0.2s).
        silent = WireClient("authz-auth-timeout", port, transcript)
        silent.connect_and_record_info()
        silent.record_one(2.0)
        record_eof(silent, 1.0)


def time_sleep_brief() -> None:
    # Give the server a moment to process the closed socket before opening
    # unrelated follow-up clients.
    import time

    time.sleep(0.05)


DEFAULT_PERMISSIONS_CONFIG = r'''
authorization {
    timeout: 0.2
    default_permissions: { publish: ["def.>"], subscribe: ["def.>"] }
    users: [
        { user: "a", password: "1" }
        { user: "b", password: "2", permissions: { publish: "own.>" } }
    ]
}
'''


def scenario_default_permissions(
    port: int, transcript: list[Any], binary: Path, log_path: Path
) -> None:
    with launch(
        binary, port, log_path, config_text=config_header(port) + DEFAULT_PERMISSIONS_CONFIG
    ):
        a = connect_as("authz-default-a", port, transcript, "a", "1", verbose=True)
        a.send("SUB def.ok s1\r\n")
        a.barrier()
        a.send_bytes(b"PUB def.ok 1\r\nx\r\n")
        a.barrier()
        a.send("SUB own.x s2\r\n")
        a.barrier()
        a.send_bytes(b"PUB own.x 1\r\nx\r\n")
        a.barrier()
        a.close()

        b = connect_as("authz-default-b", port, transcript, "b", "2", verbose=True)
        b.send("SUB > b1\r\n")
        b.barrier()
        b.send_bytes(b"PUB own.x 1\r\ny\r\n")
        b.barrier()
        b.send_bytes(b"PUB def.x 1\r\ny\r\n")
        b.barrier()
        b.send("SUB def.x b2\r\n")
        b.barrier()
        b.close()


SIMPLE_BLOCK_CONFIG = r'''
authorization {
    user: "root"
    password: "pw"
    timeout: "250ms"
}
'''


def scenario_simple_block(port: int, transcript: list[Any], binary: Path, log_path: Path) -> None:
    with launch(binary, port, log_path, config_text=config_header(port) + SIMPLE_BLOCK_CONFIG):
        good = connect_as("authz-block-good", port, transcript, "root", "pw", verbose=True)
        good.send("SUB secure 1\r\n")
        good.barrier()
        good.close()

        bad = WireClient("authz-block-wrong", port, transcript)
        info = bad.connect_and_record_info()
        assert info[1].get("auth_required") is True
        bad.send('CONNECT {"verbose":true,"user":"root","pass":"bad"}\r\n')
        bad.record_one()
        record_eof(bad)

        ping_first = WireClient("authz-block-ping-first", port, transcript)
        ping_first.connect_and_record_info()
        ping_first.send("PING\r\n")
        ping_first.record_one()
        record_eof(ping_first)

        silent = WireClient("authz-block-timeout", port, transcript)
        silent.connect_and_record_info()
        silent.record_one(2.0)
        record_eof(silent, 1.0)


Scenario = Callable[[int, list[Any], Path, Path], None]
SCENARIOS: list[tuple[str, Scenario]] = [
    ("S10-multiuser-permissions", scenario_multiuser),
    ("S10-default-permissions", scenario_default_permissions),
    ("S10-authorization-simple-block", scenario_simple_block),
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-authorization-"))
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
    print(f"authorization differential result: {'PASS' if all_passed else 'FAIL'}")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
