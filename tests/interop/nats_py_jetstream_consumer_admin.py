#!/usr/bin/env python3
"""Official nats-py interop for v0.15 CONSUMER.LIST and CONSUMER.NAMES."""

from __future__ import annotations

import argparse
import asyncio
import importlib.metadata
import json
import logging
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import nats


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


async def wait_port(port: int, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 10.0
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


async def exercise(binary: Path) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="nats-py-js-consumer-admin-") as temp_dir:
        port = free_port()
        log = tempfile.TemporaryFile()
        process = subprocess.Popen(
            [
                str(binary), "-a", "127.0.0.1", "-p", str(port), "-n",
                "interop-js-consumer-admin", "--jetstream",
                "--store_dir", str(Path(temp_dir) / "jetstream"),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            await wait_port(port, process)
            nc = await nats.connect(
                servers=[f"nats://127.0.0.1:{port}"],
                allow_reconnect=False,
                connect_timeout=3,
                max_reconnect_attempts=0,
            )
            try:
                js = nc.jetstream()
                await js.add_stream(
                    name="ORDERS", subjects=["orders.*"], storage="memory"
                )
                for subject, payload in [
                    ("orders.a", b"one"), ("orders.b", b"two"), ("orders.a", b"three")
                ]:
                    await js.publish(subject, payload)

                await js.add_consumer(
                    "ORDERS",
                    name="alpha",
                    durable_name="alpha",
                    filter_subject="orders.*",
                    ack_policy="explicit",
                    deliver_policy="all",
                )
                await js.add_consumer(
                    "ORDERS",
                    name="beta",
                    durable_name="beta",
                    filter_subject="orders.b",
                    ack_policy="explicit",
                    deliver_policy="new",
                )
                await js.add_consumer(
                    "ORDERS",
                    name="zeta",
                    durable_name="zeta",
                    filter_subject="orders.*",
                    deliver_subject="_INBOX.zeta",
                    ack_policy="explicit",
                    deliver_policy="all",
                )

                infos = await js.consumers_info("ORDERS")
                names = [info.name for info in infos]
                assert names == ["alpha", "beta", "zeta"], names
                assert [info.num_pending for info in infos] == [3, 0, 3], infos
                assert infos[1].delivered.stream_seq == 3, infos[1]
                assert infos[1].ack_floor.stream_seq == 3, infos[1]
                assert infos[1].config.deliver_policy.lower().endswith("new"), infos[1]
                assert infos[0].config.metadata == {"_nats.req.level": "0"}, infos[0]
                assert infos[1].config.metadata == {"_nats.req.level": "0"}, infos[1]
                offset_one = await js.consumers_info("ORDERS", offset=1)
                assert [info.name for info in offset_one] == ["beta", "zeta"], offset_one
                offset_ten = await js.consumers_info("ORDERS", offset=10)
                assert offset_ten == [], offset_ten

                async def names_request(offset: int | None = None) -> dict[str, object]:
                    payload = b"" if offset is None else json.dumps({"offset": offset}).encode()
                    message = await nc.request(
                        "$JS.API.CONSUMER.NAMES.ORDERS", payload, timeout=3
                    )
                    return json.loads(message.data)

                names_response = await names_request()
                assert names_response == {
                    "type": "io.nats.jetstream.api.v1.consumer_names_response",
                    "total": 3,
                    "offset": 0,
                    "limit": 1024,
                    "consumers": ["alpha", "beta", "zeta"],
                }, names_response
                names_offset_one = await names_request(1)
                assert names_offset_one["offset"] == 1
                assert names_offset_one["consumers"] == ["beta", "zeta"]
                names_offset_ten = await names_request(10)
                assert names_offset_ten["offset"] == 3, names_offset_ten
                assert names_offset_ten["consumers"] == []

                missing_message = await nc.request(
                    "$JS.API.CONSUMER.LIST.MISSING", b"{}", timeout=3
                )
                missing = json.loads(missing_message.data)
                assert missing == {
                    "type": "io.nats.jetstream.api.v1.consumer_list_response",
                    "error": {
                        "code": 404,
                        "err_code": 10059,
                        "description": "stream not found",
                    },
                    "total": 0,
                    "offset": 0,
                    "limit": 0,
                    "consumers": [],
                }, missing
                await nc.close()
                return {
                    "nats_py_version": importlib.metadata.version("nats-py"),
                    "consumers_info_names": names,
                    "num_pending": [3, 0, 3],
                    "beta_delivered_stream_seq": 3,
                    "beta_ack_floor_stream_seq": 3,
                    "list_config_metadata": {"_nats.req.level": "0"},
                    "consumers_info_offset_1": ["beta", "zeta"],
                    "consumers_info_offset_10": [],
                    "consumer_names": ["alpha", "beta", "zeta"],
                    "consumer_names_offset_1": ["beta", "zeta"],
                    "consumer_names_offset_10": {"offset": 3, "consumers": []},
                    "missing_stream_error": missing["error"],
                }
            finally:
                try:
                    await nc.close()
                except Exception:
                    pass
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
            log.close()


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
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(json.dumps(summary, sort_keys=True))
    print(f"nats-py JetStream consumer admin interop result: PASS ({binary})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(f"nats-py JetStream consumer admin interop result: FAIL: {error}", file=sys.stderr)
        raise
