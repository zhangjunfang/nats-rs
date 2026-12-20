#!/usr/bin/env python3
"""Differential tests for S11 TLS, mTLS and TLS-handshake-first."""

from __future__ import annotations

import argparse
import json
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable

import core_protocol as cp
from governance import launch, quiet_connect

WireClient = cp.WireClient
free_port = cp.free_port


def openssl(*args: str) -> None:
    subprocess.run(
        ["openssl", *args],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def generate_certificates(directory: Path) -> dict[str, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    ca_key = directory / "ca.key"
    ca_pem = directory / "ca.pem"
    openssl(
        "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(ca_key), "-out", str(ca_pem), "-days", "2",
        "-subj", "/CN=NATS Test CA",
    )
    server_key = directory / "server.key"
    server_csr = directory / "server.csr"
    server_pem = directory / "server.pem"
    openssl(
        "req", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(server_key), "-out", str(server_csr),
        "-subj", "/CN=localhost",
    )
    server_ext = directory / "server.ext"
    server_ext.write_text(
        "subjectAltName=IP:127.0.0.1,DNS:localhost\n"
        "extendedKeyUsage=serverAuth\n",
        encoding="ascii",
    )
    openssl(
        "x509", "-req", "-in", str(server_csr), "-CA", str(ca_pem),
        "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(server_pem),
        "-days", "2", "-extfile", str(server_ext),
    )
    client_key = directory / "client.key"
    client_csr = directory / "client.csr"
    client_pem = directory / "client.pem"
    openssl(
        "req", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(client_key), "-out", str(client_csr),
        "-subj", "/CN=nats-client",
    )
    client_ext = directory / "client.ext"
    client_ext.write_text("extendedKeyUsage=clientAuth\n", encoding="ascii")
    openssl(
        "x509", "-req", "-in", str(client_csr), "-CA", str(ca_pem),
        "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(client_pem),
        "-days", "2", "-extfile", str(client_ext),
    )
    rogue_key = directory / "rogue.key"
    rogue_pem = directory / "rogue.pem"
    openssl(
        "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(rogue_key), "-out", str(rogue_pem), "-days", "2",
        "-subj", "/CN=rogue",
    )
    return {
        "ca_pem": ca_pem,
        "ca_key": ca_key,
        "server_pem": server_pem,
        "server_key": server_key,
        "client_pem": client_pem,
        "client_key": client_key,
        "rogue_pem": rogue_pem,
        "rogue_key": rogue_key,
    }


def ssl_context(
    ca_pem: Path,
    identity: tuple[Path, Path] | None = None,
) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=str(ca_pem))
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    if identity is not None:
        cert, key = identity
        context.load_cert_chain(certfile=str(cert), keyfile=str(key))
    return context


class TlsWireClient(WireClient):
    """WireClient over TLS.

    In normal TLS mode the server first sends INFO over the raw TCP socket;
    in handshake-first mode TLS is established before any INFO bytes arrive.
    """

    def __init__(
        self,
        name: str,
        port: int,
        transcript: list[Any],
        context: ssl.SSLContext,
        *,
        handshake_first: bool = False,
    ):
        self.name = name
        self.transcript = transcript
        self.pending = bytearray()
        self.prefetched_info = None
        raw = socket.create_connection(("127.0.0.1", port), timeout=3.0)
        raw.settimeout(3.0)
        if not handshake_first:
            line = bytearray()
            while not line.endswith(b"\r\n"):
                chunk = raw.recv(1)
                if not chunk:
                    raw.close()
                    raise cp.WireEof
                line.extend(chunk)
            frame = cp.parse_frame(bytes(line))
            assert frame[0] == "info", frame
            self.transcript.append([name, "recv", frame])
            self.prefetched_info = frame
        self.sock = context.wrap_socket(raw, server_hostname="127.0.0.1")

    def connect_and_record_info(self) -> Any:
        if self.prefetched_info is not None:
            frame = self.prefetched_info
            self.prefetched_info = None
            return frame
        return super().connect_and_record_info()

    def send_bytes(self, data: bytes) -> None:
        self.sock.sendall(data)

    def _receive_more(self, timeout: float) -> None:
        self.sock.settimeout(timeout)
        try:
            data = self.sock.recv(65536)
        except (socket.timeout, TimeoutError):
            raise cp.WireTimeout from None
        except (ssl.SSLError, ConnectionResetError, BrokenPipeError, OSError):
            raise cp.WireEof from None
        if not data:
            raise cp.WireEof
        self.pending.extend(data)


def tls_rejected(
    port: int,
    context: ssl.SSLContext,
    *,
    handshake_first: bool = False,
) -> bool:
    """True when TLS handshake or the first NATS exchange is rejected."""
    raw = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    raw.settimeout(3.0)
    try:
        if not handshake_first:
            line = bytearray()
            while not line.endswith(b"\r\n"):
                chunk = raw.recv(1)
                if not chunk:
                    return True
                line.extend(chunk)
        try:
            tls = context.wrap_socket(raw, server_hostname="127.0.0.1")
        except (ssl.SSLError, OSError, EOFError):
            return True
        try:
            tls.settimeout(2.0)
            tls.sendall(b"PING\r\n")
            try:
                data = tls.recv(1)
            except (ssl.SSLError, OSError, EOFError):
                return True
            return len(data) == 0
        finally:
            try:
                tls.close()
            except OSError:
                pass
    finally:
        try:
            raw.close()
        except OSError:
            pass


def plaintext_after_info_rejected(port: int) -> bool:
    raw = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    raw.settimeout(2.0)
    try:
        line = bytearray()
        while not line.endswith(b"\r\n"):
            chunk = raw.recv(1)
            if not chunk:
                return True
            line.extend(chunk)
        assert line.startswith(b"INFO ")
        raw.sendall(b"PING\r\n")
        try:
            raw.settimeout(0.35)
            data = raw.recv(256)
        except (OSError, EOFError, socket.timeout, TimeoutError):
            return True
        if not data:
            return True
        # Rustls may emit a TLS alert in cleartext when the peer speaks NATS
        # instead of TLS. That is still a rejection; a real NATS response
        # would contain a protocol frame.
        return not any(
            marker in data for marker in (b"PONG", b"+OK", b"-ERR", b"MSG ", b"HMSG ", b"INFO ")
        )
    finally:
        raw.close()


def plaintext_waits_for_tls(port: int) -> bool:
    raw = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    raw.settimeout(0.15)
    try:
        try:
            data = raw.recv(1)
            return len(data) == 0
        except (socket.timeout, TimeoutError):
            return True
    finally:
        raw.close()


def scenario_tls_basic(
    port: int,
    transcript: list[Any],
    binary: Path,
    log_path: Path,
    pki: dict[str, Path],
    work_dir: Path,
) -> None:
    _ = work_dir
    args = [
        "--tls", "--tlscert", str(pki["server_pem"]), "--tlskey", str(pki["server_key"])
    ]
    with launch(binary, port, log_path, extra_args=args):
        context = ssl_context(pki["ca_pem"])
        client = TlsWireClient("tls-basic", port, transcript, context)
        info = client.connect_and_record_info()
        assert info[1].get("tls_required") is True
        assert "tls_verify" not in info[1]
        client.send(quiet_connect(verbose=True) + "PING\r\n")
        client.barrier()
        client.send("SUB tls.foo 1\r\n")
        client.barrier()
        client.send_bytes(b"PUB tls.foo 5\r\nhello\r\n")
        client.barrier()
        client.close()

        assert plaintext_after_info_rejected(port), "plaintext PING was accepted on TLS port"
        assert tls_rejected(port, ssl_context(pki["rogue_pem"])), "untrusted server cert accepted"
        transcript.append(
            ["tls-basic-invariants", "check", {"plaintext_rejected": True, "bad_ca_rejected": True}]
        )


def scenario_mtls(
    port: int,
    transcript: list[Any],
    binary: Path,
    log_path: Path,
    pki: dict[str, Path],
    work_dir: Path,
) -> None:
    _ = work_dir
    args = [
        "--tls", "--tlscert", str(pki["server_pem"]), "--tlskey", str(pki["server_key"]),
        "--tlsverify", "--tlscacert", str(pki["ca_pem"]),
    ]
    with launch(binary, port, log_path, extra_args=args):
        trusted = ssl_context(pki["ca_pem"], (pki["client_pem"], pki["client_key"]))
        client = TlsWireClient("mtls-valid", port, transcript, trusted)
        info = client.connect_and_record_info()
        assert info[1].get("tls_required") is True
        assert info[1].get("tls_verify") is True
        client.send(quiet_connect(verbose=True) + "PING\r\n")
        client.barrier()
        client.send("SUB mtls.foo 1\r\n")
        client.barrier()
        client.send_bytes(b"PUB mtls.foo 3\r\nabc\r\n")
        client.barrier()
        client.close()

        no_cert = ssl_context(pki["ca_pem"])
        assert tls_rejected(port, no_cert), "mTLS accepted a client without a certificate"
        rogue = ssl_context(pki["ca_pem"], (pki["rogue_pem"], pki["rogue_key"]))
        assert tls_rejected(port, rogue), "mTLS accepted an untrusted client certificate"
        transcript.append(
            [
                "mtls-invariants",
                "check",
                {"missing_client_cert_rejected": True, "untrusted_client_cert_rejected": True},
            ]
        )


def scenario_handshake_first(
    port: int,
    transcript: list[Any],
    binary: Path,
    log_path: Path,
    pki: dict[str, Path],
    work_dir: Path,
) -> None:
    _ = work_dir
    config = (
        f'host: "127.0.0.1"\nport: {port}\nserver_name: "tls-probe"\n'
        "tls {\n"
        f'  cert_file: "{pki["server_pem"].as_posix()}"\n'
        f'  key_file: "{pki["server_key"].as_posix()}"\n'
        "  timeout: \"2s\"\n"
        "  handshake_first: true\n"
        "}\n"
    )
    with launch(binary, port, log_path, config_text=config, probe_info=False):
        assert plaintext_waits_for_tls(port), "handshake-first server sent plaintext before TLS"
        context = ssl_context(pki["ca_pem"])
        client = TlsWireClient(
            "tls-first", port, transcript, context, handshake_first=True
        )
        info = client.connect_and_record_info()
        assert info[1].get("tls_required") is True
        client.send(quiet_connect(verbose=True) + "PING\r\n")
        client.barrier()
        client.send("SUB tls.first 1\r\n")
        client.barrier()
        client.send_bytes(b"PUB tls.first 2\r\nok\r\n")
        client.barrier()
        client.close()
        transcript.append(
            ["tls-first-invariants", "check", {"plaintext_info_before_tls": False}]
        )


Scenario = Callable[[int, list[Any], Path, Path, dict[str, Path], Path], None]
SCENARIOS: list[tuple[str, Scenario]] = [
    ("S11-tls-basic", scenario_tls_basic),
    ("S11-mtls-client-certificates", scenario_mtls),
    ("S11-tls-handshake-first", scenario_handshake_first),
]


def run_suite(binary: Path, work_dir: Path, label: str, pki: dict[str, Path]) -> dict[str, list[Any]]:
    results: dict[str, list[Any]] = {}
    for name, scenario in SCENARIOS:
        port = free_port()
        transcript: list[Any] = []
        log_path = work_dir / f"{label}-{name}.log"
        scenario(port, transcript, binary, log_path, pki, work_dir)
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
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-tls-"))
    work_dir.mkdir(parents=True, exist_ok=True)
    pki = generate_certificates(work_dir / "certificates")

    reference_results = run_suite(reference, work_dir, "reference", pki)
    candidate_results = run_suite(candidate, work_dir, "candidate", pki)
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
    print(f"TLS differential result: {'PASS' if all_passed else 'FAIL'}")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
