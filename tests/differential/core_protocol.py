#!/usr/bin/env python3
"""Black-box differential tests for nats-rs against nats-server v2.15.4.

Only Python's standard library is used. Each scenario launches a fresh server
process, records complete protocol frames after the exchange is quiescent,
normalizes connection-specific INFO fields, and compares the resulting event
transcripts between the upstream binary and the candidate binary.
"""

from __future__ import annotations

import argparse
import json
import os
import select
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable


class WireTimeout(Exception):
    pass


class WireEof(Exception):
    pass


DYNAMIC_INFO_FIELDS = {
    "server_id",
    "port",
    "client_id",
    "git_commit",
    "go",
    "api_lvl",
    "xkey",
}


def normalize_info(info: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in info.items() if key not in DYNAMIC_INFO_FIELDS}


def frame_complete(buffer: bytearray) -> int | None:
    """Return the byte length of one complete server frame, or None."""
    newline = buffer.find(b"\n")
    if newline < 0:
        return None
    header = bytes(buffer[: newline + 1])
    if header.endswith(b"\r\n"):
        header = header[:-2]
    else:
        header = header[:-1]
    parts = header.split()
    if not parts:
        raise AssertionError(f"empty protocol line: {bytes(buffer)!r}")
    op = parts[0].upper()
    body = 0
    if op == b"MSG":
        # MSG subject sid [reply] size
        body = int(parts[-1])
    elif op == b"HMSG":
        # HMSG subject sid [reply] hdr_len total_len
        body = int(parts[-1])
    if op in (b"MSG", b"HMSG"):
        total = newline + 1 + body + 2
        return total if len(buffer) >= total else None
    return newline + 1


def parse_frame(frame: bytes) -> Any:
    newline = frame.find(b"\n")
    header = frame[:newline].rstrip(b"\r")
    text = header.decode("utf-8")
    if text == "+OK":
        return ["ok"]
    if text == "PONG":
        return ["pong"]
    if text == "PING":
        return ["ping"]
    if text.startswith("-ERR '"):
        assert text.endswith("'")
        return ["err", text[len("-ERR '") : -1]]
    if text.startswith("INFO "):
        info = json.loads(text[len("INFO ") :].strip())
        return ["info", normalize_info(info)]
    if text.startswith("MSG "):
        parts = text.split()
        if len(parts) == 4:
            _, subject, sid, size_text = parts
            reply = None
        else:
            assert len(parts) == 5, text
            _, subject, sid, reply, size_text = parts
        size = int(size_text)
        payload = frame[newline + 1 : newline + 1 + size]
        assert frame[newline + 1 + size :] == b"\r\n"
        return ["msg", subject, sid, reply, payload.hex()]
    if text.startswith("HMSG "):
        parts = text.split()
        if len(parts) == 5:
            _, subject, sid, header_text, total_text = parts
            reply = None
        else:
            assert len(parts) == 6, text
            _, subject, sid, reply, header_text, total_text = parts
        header_len = int(header_text)
        total_len = int(total_text)
        data = frame[newline + 1 : newline + 1 + total_len]
        assert frame[newline + 1 + total_len :] == b"\r\n"
        return [
            "hmsg",
            subject,
            sid,
            reply,
            data[:header_len].hex(),
            data[header_len:].hex(),
        ]
    raise AssertionError(f"unrecognised frame: {frame!r}")


class WireClient:
    def __init__(self, name: str, port: int, transcript: list[Any]):
        self.name = name
        self.transcript = transcript
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        self.sock.setblocking(False)
        self.pending = bytearray()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def send_bytes(self, data: bytes) -> None:
        view = memoryview(data)
        while view:
            _, writable, _ = select.select([], [self.sock], [], 2.0)
            if not writable:
                raise WireTimeout("socket not writable")
            try:
                count = self.sock.send(view)
            except BlockingIOError:
                continue
            view = view[count:]

    def send(self, text: str) -> None:
        self.send_bytes(text.encode("utf-8"))

    def _receive_more(self, timeout: float) -> None:
        readable, _, _ = select.select([self.sock], [], [], timeout)
        if not readable:
            raise WireTimeout("waiting for server bytes")
        try:
            data = self.sock.recv(65536)
        except (ConnectionResetError, ConnectionAbortedError):
            raise WireEof from None
        if not data:
            raise WireEof
        self.pending.extend(data)

    def read_one(self, timeout: float = 2.0) -> Any:
        deadline = time.monotonic() + timeout
        while True:
            complete = frame_complete(self.pending)
            if complete is not None:
                frame = bytes(self.pending[:complete])
                del self.pending[:complete]
                return parse_frame(frame)
            left = deadline - time.monotonic()
            if left <= 0:
                raise WireTimeout("incomplete server frame")
            self._receive_more(left)

    def record_one(self, timeout: float = 2.0) -> Any:
        frame = self.read_one(timeout)
        self.transcript.append([self.name, "recv", frame])
        return frame

    def connect_and_record_info(self) -> Any:
        frame = self.record_one()
        assert frame[0] == "info", frame
        return frame

    def barrier(self, drain_after_pong: float = 0.04) -> list[Any]:
        """Send PING and record every frame through PONG, plus immediate INFO."""
        self.send("PING\r\n")
        frames: list[Any] = []
        while True:
            frame = self.record_one()
            frames.append(frame)
            if frame == ["pong"]:
                break
        deadline = time.monotonic() + drain_after_pong
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                break
            try:
                frames.append(self.record_one(left))
            except WireTimeout:
                break
        return frames

    def send_and_barrier(self, text: str | bytes) -> list[Any]:
        if isinstance(text, str):
            self.send(text)
        else:
            self.send_bytes(text)
        return self.barrier()

    def expect_messages(self, count: int, timeout: float = 2.0) -> list[Any]:
        """Collect `count` queued frames, then confirm quiescence with PING."""
        frames = []
        for _ in range(count):
            frames.append(self.record_one(timeout))
        # The caller's next barrier proves no additional delivery was queued.
        ping_frames = self.barrier()
        assert ping_frames == [["pong"]], (self.name, ping_frames)
        return frames

    def read_until_pong_unrecorded(self, timeout: float = 2.0) -> list[Any]:
        frames = []
        while True:
            frame = self.read_one(timeout)
            if frame == ["pong"]:
                return frames
            frames.append(frame)

    def expect_eof(self) -> None:
        try:
            frame = self.read_one(2.0)
        except WireEof:
            self.transcript.append([self.name, "eof"])
            return
        raise AssertionError(f"{self.name}: expected EOF, received {frame!r}")


def connect(
    name: str,
    port: int,
    transcript: list[Any],
    *,
    verbose: bool = False,
    pedantic: bool = False,
    headers: bool = True,
    protocol: int = 0,
    echo: bool = True,
    no_responders: bool = False,
) -> WireClient:
    client = WireClient(name, port, transcript)
    client.connect_and_record_info()
    opts = {
        "verbose": verbose,
        "pedantic": pedantic,
        "headers": headers,
        "protocol": protocol,
        "echo": echo,
        "no_responders": no_responders,
    }
    client.send("CONNECT " + json.dumps(opts, separators=(",", ":")) + "\r\n")
    # The first PING both flushes any verbose +OK and, for protocol:1, pulls
    # the async connect INFO. protocol:0 clients used by subscribe helpers
    # never get that extra frame.
    client.barrier()
    return client


def setup(port: int, transcript: list[Any]) -> dict[str, WireClient]:
    """Clients shared by the protocol-ordering scenarios."""
    clients: dict[str, WireClient] = {}

    # S01: handshake, defaults, protocol:1 connect INFO, CONNECT error cases.
    c1 = WireClient("s01-c1", port, transcript)
    c1.connect_and_record_info()
    c1.send_and_barrier(
        'CONNECT {"verbose":true,"pedantic":true,"headers":true,"protocol":1,"echo":true}\r\n'
        "SUB foo 1\r\n"
    )
    c1.barrier()
    clients["s01-c1"] = c1

    c2 = WireClient("s01-c2", port, transcript)
    c2.connect_and_record_info()
    c2.send_and_barrier(
        'CONNECT {"verbose":false,"pedantic":false,"headers":true,"protocol":1}\r\n'
    )
    clients["s01-c2"] = c2
    c3 = WireClient("s01-c3", port, transcript)
    c3.connect_and_record_info()
    c3.send_and_barrier("CONNECT {}\r\n")
    c3.send_and_barrier(
        'CONNECT {"protocol":1,"verbose":false}\r\n'
    )
    clients["s01-c3"] = c3
    c4 = WireClient("s01-c4", port, transcript)
    c4.connect_and_record_info()
    c4.send(
        'CONNECT {"verbose":false,"protocol":0}\r\n'
        "PING trailing bytes are ignored until LF\r\n"
        "PONG trailing bytes are consumed silently\r\n"
        "PING\r\n"
    )
    assert c4.read_one() == ["pong"]
    transcript.append([c4.name, "recv", ["pong"]])
    assert c4.read_one() == ["pong"]
    transcript.append([c4.name, "recv", ["pong"]])
    clients["s01-c4"] = c4

    # S02: wildcard routing, reply propagation, binary and empty payloads.
    # Using protocol:0 here avoids async INFO frames in PING barriers.
    c1 = connect("s02-c1", port, transcript, headers=True, protocol=0, echo=True, verbose=False)
    c1.send(
        "SUB foo.bar exact\r\nSUB foo.* one\r\nSUB foo.> rest\r\n"
        "SUB *.bar suffix\r\nSUB other nope\r\n"
    )
    c2 = connect("s02-c2", port, transcript, headers=True, protocol=0, echo=True, verbose=True)
    c1.barrier()
    clients["s02-c1"] = c1
    clients["s02-c2"] = c2

    # S03: auto-unsubscribe, duplicate sid, second CONNECT clears interest.
    c1 = connect("s03-c1", port, transcript, headers=True, protocol=0, echo=True, verbose=True)
    c2 = connect("s03-c2", port, transcript, headers=True, protocol=0, echo=True, verbose=True)
    clients["s03-c1"] = c1
    clients["s03-c2"] = c2

    return clients


def take_sorted_messages(client: WireClient, expected: int) -> None:
    frames = [client.read_one() for _ in range(expected)]
    client.send("PING\r\n")
    assert client.read_until_pong_unrecorded() == []
    frames.sort(key=lambda item: (item[2] if len(item) > 2 else "", json.dumps(item, sort_keys=True)))
    for frame in frames:
        client.transcript.append([client.name, "sorted-message", frame])


def scenario_protocol(port: int, transcript: list[Any]) -> None:
    """S01-S05: ordered, exact transcript compared with nats-server."""
    clients = setup(port, transcript)

    # S02 publications and matching fanout.
    pub = clients["s02-c2"]
    subscriber = clients["s02-c1"]
    payload = b"hello\x00world"
    pub.send_bytes(b"PUB foo.bar _INBOX.r 11\r\n" + payload + b"\r\n")
    pub.barrier()
    take_sorted_messages(subscriber, 4)
    pub.send_bytes(b"PUB foo.bar.baz 1\r\nx\r\n")
    pub.barrier()
    subscriber.expect_messages(1)
    subscriber.barrier()
    pub.send_bytes(b"PUB foo 0\r\n\r\n")
    pub.barrier()
    subscriber.barrier()  # foo.> must not match zero trailing tokens; no delivery
    # Reply-less and empty payload fanout to an exact match.
    pub.send_bytes(b"PUB other 0\r\n\r\n")
    pub.barrier()
    take_sorted_messages(subscriber, 1)
    # S02 subscribers must be gone before S03 publishes to `foo`.
    subscriber.close()
    pub.close()

    # S03 auto-unsubscribe at exactly two deliveries and duplicate sid handling.
    c1 = clients["s03-c1"]
    c2 = clients["s03-c2"]
    c1.send("SUB foo a\r\nUNSUB a 2\r\n")
    c2.barrier()  # unrelated; no event
    c1.barrier()
    for suffix in (b"0", b"1", b"2"):
        c2.send_bytes(b"PUB foo 1\r\n" + suffix + b"\r\n")
    c2.barrier()
    c1.expect_messages(2)
    c1.barrier()
    c1.send("SUB foo b\r\nSUB bar b\r\n")
    c1.barrier()
    c2.send_bytes(b"PUB bar 1\r\na\r\nPUB foo 1\r\nb\r\n")
    c2.barrier()
    c1.expect_messages(1)
    c1.barrier()
    # Second CONNECT clears interest even though JSON omits most options.
    c1.send('CONNECT {"verbose":false}\r\n')
    c1.barrier()
    c2.send_bytes(b"PUB foo 1\r\nc\r\n")
    c2.barrier()
    c1.barrier()
    c1.send("UNSUB missing\r\n")  # verbose:false now, so no +OK
    c1.barrier()

    # S04 HPUB fanout, stripping for headers:false peers, no responders.
    c1 = connect(
        "s04-c1", port, transcript, headers=True, protocol=0, echo=True, verbose=False,
        no_responders=True,
    )
    c1.send("SUB foo 1\r\nSUB _INBOX.r 9\r\nSUB _INBOX.n 10\r\n")
    c2 = connect("s04-c2", port, transcript, headers=True, protocol=0, echo=True, verbose=False)
    c3 = connect("s04-c3", port, transcript, headers=False, protocol=0, echo=True, verbose=False)
    c4 = connect(
        "s04-c4", port, transcript, headers=True, protocol=0, echo=False, verbose=False,
        no_responders=True,
    )
    c2.send("SUB foo 2\r\n")
    c3.send("SUB foo 3\r\n")
    c4.send("SUB foo own\r\nSUB _INBOX.e reply\r\n")
    c1.barrier()
    c2.barrier()
    c3.barrier()
    c4.barrier()
    header = b"NATS/1.0\r\nX-Test: yes\r\n\r\n"
    frame = (
        f"HPUB foo _INBOX.x {len(header)} {len(header) + 3}\r\n".encode()
        + header
        + b"xyz\r\n"
    )
    c1.send_bytes(frame)
    c1.expect_messages(1)
    c1.barrier()
    c2.expect_messages(1)
    c2.barrier()
    c3.expect_messages(1)
    c3.barrier()
    c4.expect_messages(1)
    c4.barrier()
    c1.send_bytes(b"PUB missing _INBOX.r 3\r\nabc\r\n")
    c1.expect_messages(1)
    c1.barrier()
    c1.send_bytes(b"PUB missing _INBOX.absent 0\r\n\r\n")
    c1.barrier()
    c4.send_bytes(b"PUB foo 1\r\nx\r\n")
    c4.barrier()
    c1.expect_messages(1)
    c1.barrier()
    c2.expect_messages(1)
    c2.barrier()
    c3.expect_messages(1)
    c3.barrier()
    c4.send_bytes(b"PUB missing _INBOX.e 0\r\n\r\n")
    c4.expect_messages(1)
    c4.barrier()
    for client in (c1, c2, c3, c4):
        client.close()

    # S05 subscription validation and pedantic/non-pedantic publication checks.
    c1 = connect("s05-c1", port, transcript, headers=True, protocol=0, echo=True, verbose=True, pedantic=True)
    c2 = connect("s05-c2", port, transcript, headers=True, protocol=0, echo=True, verbose=False)
    c3 = connect("s05-c3", port, transcript, headers=True, protocol=0, echo=False, verbose=False)
    c2.send("SUB > all\r\n")
    c3.send("SUB > everything\r\n")
    c1.barrier()
    c2.barrier()
    c3.barrier()
    c1.send("SUB foo..bar 1\r\n")
    c1.barrier()
    c1.send_bytes(b"PUB foo..bar 3\r\nabc\r\n")
    c1.barrier()
    c2.barrier()
    c3.send_bytes(b"PUB foo..bar 3\r\nabc\r\n")
    c3.barrier()
    c2.barrier()
    c1.send_bytes(b"PUB foo.bar 2\r\nok\r\n")
    c1.barrier()
    c2.expect_messages(1)
    c2.barrier()
    c3.expect_messages(1)
    c3.barrier()

    # S05 connect validation and malformed parser paths on separate sockets.
    bad_protocol = WireClient("s05-bad-protocol", port, transcript)
    bad_protocol.connect_and_record_info()
    bad_protocol.send('CONNECT {"protocol":2}\r\n')
    bad_protocol.record_one()
    bad_protocol.expect_eof()

    bad_headers = WireClient("s05-bad-headers", port, transcript)
    bad_headers.connect_and_record_info()
    bad_headers.send('CONNECT {"no_responders":true,"headers":false}\r\n')
    bad_headers.record_one()
    bad_headers.expect_eof()

    bad_json = WireClient("s05-bad-json", port, transcript)
    bad_json.connect_and_record_info()
    bad_json.send("CONNECT {broken}\r\n")
    bad_json.expect_eof()

    hpub_off = WireClient("s05-hpub-off", port, transcript)
    hpub_off.connect_and_record_info()
    hpub_off.send('CONNECT {"verbose":false,"pedantic":false}\r\n')
    hpub_off.send("HPUB foo 12 15\r\nNATS/1.0\r\n\r\nabc\r\n")
    hpub_off.expect_eof()

    unknown = WireClient("s05-unknown", port, transcript)
    unknown.connect_and_record_info()
    unknown.send("BOGUS\r\n")
    unknown.record_one()
    unknown.expect_eof()

    wrong_arity = WireClient("s05-wrong-arity", port, transcript)
    wrong_arity.connect_and_record_info()
    wrong_arity.send("PUB foo only-two\r\n")
    wrong_arity.expect_eof()

    bad_terminator = WireClient("s05-bad-terminator", port, transcript)
    bad_terminator.connect_and_record_info()
    bad_terminator.send(
        'CONNECT {"verbose":false,"pedantic":false,"headers":true,"protocol":0}\r\n'
    )
    bad_terminator.barrier()
    bad_terminator.send_bytes(b"PUB foo 3\r\nabcXX")
    bad_terminator.record_one()
    bad_terminator.expect_eof()

    oversized = WireClient("s05-oversized", port, transcript)
    oversized.connect_and_record_info()
    oversized.send(
        'CONNECT {"verbose":false,"pedantic":false,"headers":true,"protocol":0}\r\n'
    )
    oversized.barrier()
    oversized.send("PUB foo 1048577\r\n")  # reject before payload is consumed
    oversized.record_one()
    oversized.expect_eof()

    giant_line = WireClient("s05-giant-control-line", port, transcript)
    giant_line.connect_and_record_info()
    giant_line.send("SUB " + ("a" * 4100) + " 1\r\n")
    giant_line.record_one()
    giant_line.expect_eof()

    for client in (c1, c2, c3):
        client.close()
    for client in clients.values():
        client.close()


def scenario_queue_clean(port: int, transcript: list[Any]) -> None:
    """S06 invariants: one delivery per queue group per publication."""
    worker_a = connect("q-worker-a", port, transcript, verbose=False, headers=True, protocol=0)
    worker_b = connect("q-worker-b", port, transcript, verbose=False, headers=True, protocol=0)
    other = connect("q-other", port, transcript, verbose=False, headers=True, protocol=0)
    publisher = connect("q-publisher", port, transcript, verbose=True, headers=True, protocol=0)
    worker_a.send("SUB jobs.* workers a1\r\nSUB jobs.run workers a2\r\n")
    worker_b.send("SUB jobs.run workers b1\r\n")
    other.send("SUB jobs.run other o1\r\n")
    worker_b.send("SUB unrelated workers b1\r\n")
    worker_a.barrier()
    worker_b.barrier()
    other.barrier()

    expected = [f"job-{index:02}" for index in range(60)]
    for index, payload in enumerate(expected):
        data = payload.encode()
        publisher.send_bytes(
            b"PUB jobs.run " + str(len(data)).encode() + b"\r\n" + data + b"\r\n"
        )
        if index % 15 == 14:
            time.sleep(0.002)
    publisher.send("PING\r\n")
    assert publisher.read_until_pong_unrecorded() == [["ok"]] * 60

    for client in (worker_a, worker_b, other):
        client.send("PING\r\n")
    worker_a_frames = worker_a.read_until_pong_unrecorded()
    worker_b_frames = worker_b.read_until_pong_unrecorded()
    other_frames = other.read_until_pong_unrecorded()

    workers = worker_a_frames + worker_b_frames
    assert all(frame[0] == "msg" and frame[1] == "jobs.run" for frame in workers)
    assert all(frame[2] in {"a1", "a2", "b1"} for frame in workers)
    worker_payloads = sorted(bytes.fromhex(frame[4]).decode() for frame in workers)
    assert worker_payloads == expected, (len(worker_payloads), worker_payloads[:10])
    assert all(frame[0] == "msg" and frame[1] == "jobs.run" and frame[2] == "o1" for frame in other_frames)
    other_payloads = [bytes.fromhex(frame[4]).decode() for frame in other_frames]
    assert other_payloads == expected

    # The duplicate sid `b1` did not add `unrelated` interest.
    publisher.send_bytes(b"PUB unrelated 1\r\nx\r\nPING\r\n")
    assert publisher.read_until_pong_unrecorded() == [["ok"]]
    for client in (worker_a, worker_b, other):
        client.send("PING\r\n")
    assert worker_a.read_until_pong_unrecorded() == []
    assert worker_b.read_until_pong_unrecorded() == []
    assert other.read_until_pong_unrecorded() == []

    transcript.append(
        [
            "queue-invariants",
            "check",
            {
                "publications": 60,
                "worker_deliveries": len(workers),
                "worker_unique_payloads": len(set(worker_payloads)),
                "other_deliveries": len(other_frames),
                "duplicate_unrelated_deliveries": 0,
            },
        ]
    )
    for client in (worker_a, worker_b, other, publisher):
        client.close()


SCENARIOS: list[tuple[str, Callable[[int, list[Any]], None]]] = [
    ("S01-S05-protocol-transcript", scenario_protocol),
    ("S06-queue-invariants", scenario_queue_clean),
]


@contextmanager
def server_process(binary: Path, port: int, log_path: Path):
    log = log_path.open("wb")
    process = subprocess.Popen(
        [str(binary), "-a", "127.0.0.1", "-p", str(port), "-n", "differential-probe"],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.monotonic() + 8.0
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(
                    f"server exited early ({process.returncode}); log={log_path.read_text(errors='replace')[-2000:]}"
                )
            try:
                probe = WireClient("readiness", port, [])
                info = probe.read_one(0.2)
                assert info[0] == "info"
                probe.close()
                break
            except (OSError, WireTimeout, WireEof, AssertionError) as error:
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
        log.close()


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def run_suite(binary: Path, work_dir: Path, label: str) -> dict[str, list[Any]]:
    results: dict[str, list[Any]] = {}
    for name, scenario in SCENARIOS:
        port = free_port()
        transcript: list[Any] = []
        log_path = work_dir / f"{label}-{name}.log"
        with server_process(binary, port, log_path):
            scenario(port, transcript)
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

    work_dir_arg = args.work_dir or Path(tempfile.mkdtemp(prefix="nats-rs-differential-"))
    work_dir = Path(work_dir_arg)
    work_dir.mkdir(parents=True, exist_ok=True)

    reference_results = run_suite(reference, work_dir, "reference")
    candidate_results = run_suite(candidate, work_dir, "candidate")
    scenario_reports = []
    all_passed = True
    for name, _ in SCENARIOS:
        same = reference_results[name] == candidate_results[name]
        all_passed = all_passed and same
        scenario_reports.append(
            {
                "scenario": name,
                "equal": same,
                "reference_events": len(reference_results[name]),
                "candidate_events": len(candidate_results[name]),
            }
        )
        if not same:
            print(f"[DIFF] {name}", file=sys.stderr)
            ref = reference_results[name]
            cand = candidate_results[name]
            for index in range(max(len(ref), len(cand))):
                left = ref[index] if index < len(ref) else "<missing>"
                right = cand[index] if index < len(cand) else "<missing>"
                if left != right:
                    print(f"  at {index}: reference={left!r}", file=sys.stderr)
                    print(f"             candidate={right!r}", file=sys.stderr)
                    break
        else:
            print(f"[PASS] {name}: {len(reference_results[name])} normalized events")

    report = {
        "reference": str(reference),
        "candidate": str(candidate),
        "target_nats_server": "v2.15.4",
        "passed": all_passed,
        "scenarios": scenario_reports,
        "normalized_info_fields_removed": sorted(DYNAMIC_INFO_FIELDS),
        "reference_transcripts": reference_results,
        "candidate_transcripts": candidate_results,
    }
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"report: {args.report}")
    print(f"differential result: {'PASS' if all_passed else 'FAIL'}")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
