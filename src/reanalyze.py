import argparse
import binascii
import gzip
import json
import logging
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterator, TextIO

from crccheck.crc import Crc16CcittFalse

try:
    from src.app import MyApp
    from src.parsers import decode_frame, unpack_frame
    from src.protocol import (
        describe_control_frame,
        format_bank,
        format_frame_header,
        format_msg_type,
    )
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from src.app import MyApp
    from src.parsers import decode_frame, unpack_frame
    from src.protocol import (
        describe_control_frame,
        format_bank,
        format_frame_header,
        format_msg_type,
    )


ANSI_RE = re.compile(r"\033\[[0-9;]*m")
ISO_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?$"
)
HEX_PAIR_RE = re.compile(r"^[0-9A-Fa-f]{2}$")
COMPACT_HEX_RE = re.compile(r"^[0-9A-Fa-f]+$")


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def parse_capture_line(line: str) -> tuple[str | None, bytes] | None:
    """Parse either '<ISO8601> <HEX>' or raw 'CC 64 ...' lines (like messages.txt)."""
    s = line.strip()
    if not s or s.startswith("#"):
        return None

    parts = s.split(None, 1)
    timestamp: str | None = None
    remainder = s
    if len(parts) == 2 and ISO_TS_RE.match(parts[0]):
        timestamp = parts[0]
        remainder = parts[1].strip()

    # Compact hex string (e.g. CC6485FD...)
    first_token = remainder.split(None, 1)[0]
    if (
        len(first_token) >= 22
        and len(first_token) % 2 == 0
        and COMPACT_HEX_RE.match(first_token)
        and first_token.upper().startswith("CC64")
    ):
        return timestamp, bytes.fromhex(first_token)

    # Space-separated hex bytes (e.g. 'CC 64 85 FD <- 0A 13 71 ... (comment)')
    if not remainder.upper().startswith("CC 64"):
        return None

    hex_bytes: list[int] = []
    for token in remainder.replace("<-", " ").split():
        if HEX_PAIR_RE.match(token):
            hex_bytes.append(int(token, 16))
        else:
            break

    if len(hex_bytes) < 9:
        return None
    return timestamp, bytes(hex_bytes)


def iter_capture_lines(file_path: str) -> Iterator[tuple[str | None, bytes]]:
    opener = gzip.open if file_path.endswith(".gz") else open
    with opener(file_path, "rt", encoding="utf-8", errors="ignore") as f:
        for line in f:
            parsed = parse_capture_line(line)
            if parsed is not None:
                yield parsed


def _create_decoder_app() -> MyApp:
    app = MyApp()
    app.logger = logging.getLogger("swegon_reanalyze")
    app.logger.addHandler(logging.NullHandler())
    app.messagesForDiff = {}
    app.decodedForDiff = {}
    return app


def reanalyze_file(
    file_path: str,
    types_filter: set[int] | None = None,
    changes_only: bool = False,
    unsupported_only: bool = False,
    output_format: str = "text",
    no_color: bool = False,
    show_summary: bool = False,
    out: TextIO = sys.stdout,
) -> dict[str, Any]:
    app = _create_decoder_app()
    stats: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "count": 0,
            "unique_payloads": set(),
            "supported": False,
            "broadcast": False,
        }
    )
    total_frames = 0
    crc_errors = 0
    first_ts: str | None = None
    last_ts: str | None = None

    for ts, raw in iter_capture_lines(file_path):
        if len(raw) < 9 or raw[0] != 0xCC or raw[1] != 0x64:
            continue

        total_frames += 1
        if ts is not None:
            if first_ts is None:
                first_ts = ts
            last_ts = ts

        data_len = raw[5]
        has_crc = len(raw) == 6 + data_len + 2
        crc_ok: bool | None = None
        if has_crc:
            msg = raw[1:-2]
            crc_from_msg = (raw[-2] << 8) + raw[-1]
            crc_ok = Crc16CcittFalse.calc(msg) == crc_from_msg
            if not crc_ok:
                crc_errors += 1
                continue
        elif len(raw) == 6 + data_len:
            msg = raw[1:]
        else:
            continue

        frame = unpack_frame(msg)
        if frame is None:
            continue

        is_broadcast = frame.is_broadcast
        values = decode_frame(frame)

        entry = stats[frame.key]
        entry["count"] += 1
        entry["unique_payloads"].add(
            frame.raw_body if frame.is_poll_response else frame.payload
        )
        entry["supported"] = values is not None
        entry["broadcast"] = is_broadcast or frame.is_poll_response

        if types_filter is not None and frame.msg_type not in types_filter:
            continue
        if unsupported_only and (not is_broadcast or values is not None):
            continue

        previous_msg = app.messagesForDiff.get(frame.key)
        changed = previous_msg != msg
        app.messagesForDiff[frame.key] = msg

        if changes_only and not changed:
            continue

        previous_values = app.decodedForDiff.get(frame.key)
        if values is not None:
            app.decodedForDiff[frame.key] = values

        if output_format == "json":
            record = {
                "timestamp": ts,
                "key": frame.key,
                "type": f"0x{frame.msg_type:02X}",
                "type_name": format_msg_type(frame.msg_type),
                "bank": f"0x{frame.bank:02X}",
                "bank_name": format_bank(frame),
                "src": f"0x{frame.src:02X}",
                "dst": f"0x{frame.dst:02X}",
                "ctrl": f"0x{frame.ctrl:02X}",
                "flag": f"0x{frame.flag:02X}",
                "crc_ok": crc_ok,
                "changed": changed,
                "hex": binascii.hexlify(raw).upper().decode("ascii"),
                "values": values,
            }
            out.write(json.dumps(record) + "\n")
        else:
            prefix = f"[{ts}] " if ts else ""
            header = format_frame_header(frame)
            prev_hex = (
                binascii.hexlify(previous_msg).upper().decode("ascii")
                if previous_msg is not None
                else ""
            )
            curr_hex = binascii.hexlify(msg).upper().decode("ascii")
            diff_str = app.inline_diff(prev_hex, curr_hex)
            diff_line = f"{prefix}Diff ({header}): {diff_str}"

            if values is not None:
                val_str = app._format_decoded_values(previous_values, values)
                val_line = f"{prefix}Values ({header}): {val_str}"
            elif is_broadcast:
                val_line = (
                    f"{prefix}Values ({header}): "
                    f"<unsupported> dec={list(frame.payload)}"
                )
            else:
                val_line = f"{prefix}Values ({header}): {describe_control_frame(frame)}"

            if no_color:
                diff_line = strip_ansi(diff_line)
                val_line = strip_ansi(val_line)

            out.write(diff_line + "\n")
            out.write(val_line + "\n")

    if show_summary:
        out.write("\n--- Summary ---\n")
        out.write(f"Total frames: {total_frames}, CRC errors: {crc_errors}\n")
        if first_ts and last_ts:
            out.write(f"Time span: {first_ts} -> {last_ts}\n")
        out.write(
            f"{'KEY (TYPE:BANK:SRC:DST)':<24} {'COUNT':>6} {'UNIQUE':>7} {'STATUS'}\n"
        )
        for key in sorted(stats):
            info = stats[key]
            if not info["broadcast"]:
                status = "non-broadcast"
            elif info["supported"]:
                status = "supported"
            else:
                status = "unsupported"
            out.write(
                f"{key:<24} {info['count']:>6} "
                f"{len(info['unique_payloads']):>7} {status}\n"
            )

    return {
        "total_frames": total_frames,
        "crc_errors": crc_errors,
        "first_ts": first_ts,
        "last_ts": last_ts,
        "keys": {
            k: {
                "count": v["count"],
                "unique_payloads": len(v["unique_payloads"]),
                "supported": v["supported"],
                "broadcast": v["broadcast"],
            }
            for k, v in stats.items()
        },
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Offline re-analyzer for recorded Swegon RS-485 raw data."
    )
    parser.add_argument(
        "file",
        help="Path to recorded capture file (.log, .gz, or messages.txt).",
    )
    parser.add_argument(
        "--type",
        dest="types",
        help="Comma-separated hex message type filter (e.g. 71,73,4D).",
    )
    parser.add_argument(
        "--changes-only",
        action="store_true",
        help="Only show frames whose bytes changed from the previous frame.",
    )
    parser.add_argument(
        "--unsupported-only",
        action="store_true",
        help="Only show unsupported broadcast frames.",
    )
    parser.add_argument(
        "--summary",
        action="store_true",
        help="Print a summary table of all message keys at the end.",
    )
    parser.add_argument(
        "--format",
        choices=["text", "json"],
        default="text",
        help="Output format (default: text).",
    )
    parser.add_argument(
        "--no-color",
        action="store_true",
        help="Disable ANSI colors in text output.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    types_filter: set[int] | None = None
    if args.types:
        types_filter = {int(t.strip(), 16) for t in args.types.split(",") if t.strip()}

    reanalyze_file(
        file_path=args.file,
        types_filter=types_filter,
        changes_only=args.changes_only,
        unsupported_only=args.unsupported_only,
        output_format=args.format,
        no_color=args.no_color,
        show_summary=args.summary,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
