#!/usr/bin/env python3
"""Official nats-py interop for S11 TLS, mTLS and TLS-handshake-first."""

from __future__ import annotations

import argparse
import asyncio
import importlib.metadata
import json
import logging
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import nats

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "differential"))
import tls as tls_harness  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


async def wait_port(port: int, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited early with {process.returncode}")
        try:
            probe = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            probe.close()
            await asyncio.sleep(0.05)
            return
        except OSError:
            await asyncio.sleep(0.04)
    raise RuntimeError("server did not become ready")


async def launch(binary: Path, port: int, args: list[str]):
    log = tempfile.TemporaryFile()
    process = subprocess.Popen(
        [str(binary), *args], stdout=log, stderr=subprocess.STDOUT
    )
    try:
        await wait_port(port, process)
        return process, log
    except Exception:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=4)
        log.close()
        raise


def stop(process: subprocess.Popen[bytes], log) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=4)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=2)
    log.close()


async def connect(port: int, context: ssl.SSLContext, **options):
    return await nats.connect(
        servers=[f"nats://127.0.0.1:{port}"],
        tls=context,
        allow_reconnect=False,
        connect_timeout=3,
        max_reconnect_attempts=0,
        **options,
    )


async def round_trip(nc) -> str:
    received = asyncio.get_running_loop().create_future()

    async def on_message(message) -> None:
        if not received.done():
            received.set_result(message.data)

    await nc.subscribe("tls.py", cb=on_message)
    await nc.flush()
    await nc.publish("tls.py", b"encrypted")
    data = await asyncio.wait_for(received, 2)
    await nc.close()
    return data.decode()


def tls_args(pki: dict[str, Path], *, verify: bool = False) -> list[str]:
    args = [
        "-a", "127.0.0.1", "-p", "{PORT}", "-n", "interop-tls",
        "--tls", "--tlscert", str(pki["server_pem"]), "--tlskey", str(pki["server_key"]),
    ]
    if verify:
        args += ["--tlsverify", "--tlscacert", str(pki["ca_pem"])]
    return args


async def with_server(binary: Path, port: int, args: list[str], action):
    process, log = await launch(binary, port, args)
    try:
        return await action()
    finally:
        stop(process, log)


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-tls-") as temp_dir:
        work = Path(temp_dir)
        pki = tls_harness.generate_certificates(work / "certs")

        def cli_args(port: int, *, verify: bool = False) -> list[str]:
            args = tls_args(pki, verify=verify)
            index = args.index("{PORT}")
            args[index] = str(port)
            return args

        # Normal TLS: plaintext INFO, then TLS handshake, then NATS pub/sub.
        port = free_port()
        context = tls_harness.ssl_context(pki["ca_pem"])

        async def normal_action():
            nc = await connect(port, context)
            data = await round_trip(nc)
            untrusted = tls_harness.ssl_context(pki["rogue_pem"])
            try:
                bad = await connect(port, untrusted)
                await bad.close()
                return data, False
            except Exception:
                return data, True

        normal_data, untrusted_rejected = await with_server(
            binary, port, cli_args(port), normal_action
        )

        # mTLS: valid identity succeeds; no client certificate is rejected.
        port = free_port()
        mtls_context = tls_harness.ssl_context(
            pki["ca_pem"], (pki["client_pem"], pki["client_key"])
        )
        no_cert_context = tls_harness.ssl_context(pki["ca_pem"])

        async def mtls_action():
            nc = await connect(port, mtls_context)
            data = await round_trip(nc)
            try:
                bad = await connect(port, no_cert_context)
                await bad.close()
                missing_rejected = False
            except Exception:
                missing_rejected = True
            return data, missing_rejected

        mtls_data, missing_rejected = await with_server(
            binary, port, cli_args(port, verify=True), mtls_action
        )

        # TLS-first via config block; nats-py supports tls_handshake_first.
        port = free_port()
        config = work / f"tls-first-{port}.conf"
        config.write_text(
            f'host: "127.0.0.1"\nport: {port}\nserver_name: "interop-tls"\n'
            "tls {\n"
            f'  cert_file: "{pki["server_pem"].as_posix()}"\n'
            f'  key_file: "{pki["server_key"].as_posix()}"\n'
            '  handshake_first: true\n'
            "}\n",
            encoding="utf-8",
        )

        async def first_action():
            nc = await connect(port, context, tls_handshake_first=True)
            return await round_trip(nc)

        first_data = await with_server(binary, port, ["-c", str(config)], first_action)

        if normal_data != "encrypted" or mtls_data != "encrypted" or first_data != "encrypted":
            raise AssertionError((normal_data, mtls_data, first_data))
        if not untrusted_rejected or not missing_rejected:
            raise AssertionError(
                {"untrusted_server_rejected": untrusted_rejected, "missing_client_cert_rejected": missing_rejected}
            )
        return {
            "nats_py_version": importlib.metadata.version("nats-py"),
            "normal_tls_round_trip": normal_data,
            "untrusted_server_rejected": untrusted_rejected,
            "mtls_round_trip": mtls_data,
            "missing_client_cert_rejected": missing_rejected,
            "handshake_first_round_trip": first_data,
        }


async def main() -> int:
    logging.getLogger("nats").setLevel(logging.CRITICAL)
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    summary = await exercise(binary)
    report = {"binary": str(binary), "passed": True, "summary": summary}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(summary, sort_keys=True))
    print(f"nats-py TLS interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py TLS interop result: FAIL: {error}", file=sys.stderr)
        raise
