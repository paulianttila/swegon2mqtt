#!/usr/bin/env python3
"""Standalone UDP listener that records raw Swegon RS-485 frames to a log file."""

import argparse
import binascii
import signal
import socket
import sys
import time
from pathlib import Path

try:
    from src.app import RawRecorder
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from src.app import RawRecorder


def _extract_frame_key(frame: bytes) -> str | None:
    if len(frame) > 10 and frame[0] == 0xCC and frame[1] == 0x64:
        dst = frame[3]
        src = frame[4]
        msg_type = frame[6]
        bank = frame[7]
        return f"{msg_type:02X}:{bank:02X}:{src:02X}:{dst:02X}"
    return None


def split_frames(datagram: bytes) -> list[bytes]:
    if b"\xcc\x64" not in datagram:
        return [datagram] if datagram else []
    frames: list[bytes] = []
    for part in datagram.split(b"\xcc\x64"):
        if part:
            frames.append(b"\xcc\x64" + part)
    return frames


def record_udp(
    host: str,
    port: int,
    output: str,
    changes_only: bool = False,
    raw_datagrams: bool = False,
    max_bytes: int = 10 * 1024 * 1024,
    backup_count: int = 5,
    duration: float | None = None,
    echo: bool = False,
) -> int:
    stop_flag = False

    def _handle_signal(_signum, _frame):
        nonlocal stop_flag
        stop_flag = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    recorder = RawRecorder(
        file_path=output,
        changes_only=changes_only,
        max_bytes=max_bytes,
        backup_count=backup_count,
    )
    recorded = 0
    deadline = time.monotonic() + duration if duration is not None else None

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(0.5)
            sock.bind((host, port))  # nosec
            print(f"Listening on UDP {host}:{port} -> {output} (Ctrl+C to stop)")

            while not stop_flag:
                if deadline is not None and time.monotonic() >= deadline:
                    break
                try:
                    data, _addr = sock.recvfrom(4096)
                except socket.timeout:
                    continue

                if not data:
                    continue

                chunks = [data] if raw_datagrams else split_frames(data)
                for chunk in chunks:
                    key = None if raw_datagrams else _extract_frame_key(chunk)
                    if recorder.record(chunk, key):
                        recorded += 1
                        if echo:
                            hex_str = binascii.hexlify(chunk).upper().decode("ascii")
                            print(f"[{recorded}] {hex_str}", flush=True)
    finally:
        recorder.close()

    print(f"Stopped. Recorded {recorded} frame(s) to {output}.")
    return recorded


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Record raw Swegon RS-485 UDP messages to a timestamped hex log."
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",  # nosec
        help="Bind address (default: 0.0.0.0).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=9999,
        help="UDP port to listen on (default: 9999).",
    )
    parser.add_argument(
        "-o",
        "--output",
        default="swegon_raw.log",
        help="Output capture file path (default: swegon_raw.log).",
    )
    parser.add_argument(
        "--changes-only",
        action="store_true",
        help="Only write frames whose bytes changed for the same message key.",
    )
    parser.add_argument(
        "--raw-datagrams",
        action="store_true",
        help="Store raw UDP datagrams without splitting on CC 64.",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=10 * 1024 * 1024,
        help="Max size in bytes before log rotation (default: 10485760).",
    )
    parser.add_argument(
        "--backup-count",
        type=int,
        default=5,
        help="Number of rotated backup files to keep (default: 5).",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Optional recording duration in seconds.",
    )
    parser.add_argument(
        "-p",
        "--print",
        dest="echo",
        action="store_true",
        help="Also print recorded frames to stdout.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    record_udp(
        host=args.host,
        port=args.port,
        output=args.output,
        changes_only=args.changes_only,
        raw_datagrams=args.raw_datagrams,
        max_bytes=args.max_bytes,
        backup_count=args.backup_count,
        duration=args.duration,
        echo=args.echo,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
