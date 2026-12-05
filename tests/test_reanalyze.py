import gzip
import io
import json
import logging
from unittest.mock import MagicMock

from crccheck.crc import Crc16CcittFalse
from prometheus_client import CollectorRegistry

from src.app import MyApp
from src.reanalyze import parse_capture_line, reanalyze_file
from src.record import split_frames


def _with_crc(hex_without_crc: str) -> bytes:
    raw = bytes.fromhex(hex_without_crc)
    crc = Crc16CcittFalse.calc(raw[1:])
    return raw + crc.to_bytes(2, "big")


def _make_recording_app(
    record_file: str, changes_only: bool = False, enabled: bool = True
):
    callbacks = MagicMock()
    callbacks.get_logger.return_value = logging.getLogger("test_recording")
    callbacks.get_config.return_value = {
        "UDP_PORT": 0,
        "CACHE_TIME": 300,
        "MSG_THROTTLE_TIME": 5,
        "ANALYZER_MODE": False,
        "RECORD_RAW_DATA": enabled,
        "RECORD_FILE": record_file,
        "RECORD_CHANGES_ONLY": changes_only,
        "RECORD_MAX_BYTES": 1024 * 1024,
        "RECORD_BACKUP_COUNT": 2,
    }
    callbacks.get_metrics_registry.return_value = CollectorRegistry()
    app = MyApp()
    app.init(callbacks)
    return app


def test_raw_recorder_all_frames_and_reanalyze(tmp_path):
    log_path = tmp_path / "swegon_raw.log"
    app = _make_recording_app(str(log_path), changes_only=False)

    pkt21_a = bytes.fromhex("CC 64 85 FD 0A 0B 21 01 A0 01 00 00 03 0A 04 00 00 8C 17")
    pkt21_b = _with_crc("CC 64 85 FD 0A 0B 21 01 A0 02 00 00 05 0A 04 00 1E")
    pkt2b = bytes.fromhex("CC 64 85 FD 0A 07 2B 01 A0 46 5A 00 01 2B 51")

    app.handle_data(pkt21_a)
    app.handle_data(pkt21_a)  # duplicate
    app.handle_data(pkt21_b)
    app.handle_data(pkt2b)
    app.stop()

    lines = log_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 4
    assert lines[0].endswith(pkt21_a.hex().upper())

    # Re-analyze with --changes-only and --no-color
    buf = io.StringIO()
    summary = reanalyze_file(
        str(log_path),
        changes_only=True,
        no_color=True,
        show_summary=True,
        out=buf,
    )
    output = buf.getvalue()
    assert summary["total_frames"] == 4
    assert summary["crc_errors"] == 0
    assert "operatingMode={1(HOME) -> 2(BOOST)}" in output
    assert "fanSpeed={3 -> 5}" in output
    assert "<unsupported> dec=[70, 90, 0, 1]" in output
    assert "--- Summary ---" in output


def test_raw_recorder_changes_only_and_mqtt_toggle(tmp_path):
    log_path = tmp_path / "changes.log"
    app = _make_recording_app(str(log_path), changes_only=True, enabled=False)

    pkt21_a = bytes.fromhex("CC 64 85 FD 0A 0B 21 01 A0 01 00 00 03 0A 04 00 00 8C 17")
    pkt21_b = _with_crc("CC 64 85 FD 0A 0B 21 01 A0 02 00 00 05 0A 04 00 1E")

    # Disabled initially -> nothing recorded
    app.handle_data(pkt21_a)
    assert not log_path.exists()

    # Enable via MQTT toggle
    app.mqtt_message_received("recordRawData", "true")
    app.handle_data(pkt21_a)
    app.handle_data(pkt21_a)  # skipped by changes_only
    app.handle_data(pkt21_b)
    app.stop()

    lines = log_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2


def test_reanalyze_filters_json_and_gzip(tmp_path):
    gz_path = tmp_path / "capture.log.gz"
    pkt21 = bytes.fromhex("CC 64 85 FD 0A 0B 21 01 A0 01 00 00 03 0A 04 00 00 8C 17")
    pkt2b = bytes.fromhex("CC 64 85 FD 0A 07 2B 01 A0 46 5A 00 01 2B 51")
    with gzip.open(gz_path, "wt", encoding="utf-8") as f:
        f.write(f"2026-12-05T10:00:00.000Z {pkt21.hex().upper()}\n")
        f.write(f"2026-12-05T10:00:01.000Z {pkt2b.hex().upper()}\n")

    # JSON output filtered to type 0x21
    buf = io.StringIO()
    reanalyze_file(
        str(gz_path),
        types_filter={0x21},
        output_format="json",
        out=buf,
    )
    records = [json.loads(line) for line in buf.getvalue().strip().splitlines()]
    assert len(records) == 1
    assert records[0]["type"] == "0x21"
    assert records[0]["crc_ok"] is True
    assert records[0]["values"]["fanSpeed"] == 3

    # Unsupported-only filter
    buf_unsup = io.StringIO()
    reanalyze_file(
        str(gz_path),
        unsupported_only=True,
        output_format="json",
        out=buf_unsup,
    )
    unsup_records = [
        json.loads(line) for line in buf_unsup.getvalue().strip().splitlines()
    ]
    assert len(unsup_records) == 1
    assert unsup_records[0]["type"] == "0x2B"
    assert unsup_records[0]["values"] is None


def test_parse_capture_line_messages_txt_formats():
    ts, raw = parse_capture_line(
        "CC 64 85 FD <- 0A 07 55 00 A0 03 12 0A 0B (broadcast)"
    )
    assert ts is None
    assert raw == bytes.fromhex("CC 64 85 FD 0A 07 55 00 A0 03 12 0A 0B")
    assert parse_capture_line("plain comment line") is None


def test_split_frames_concatenated_datagram():
    pkt1 = bytes.fromhex("CC 64 85 FD 0A 04 6F 01 A0 01 B4 42")
    pkt2 = bytes.fromhex("CC 64 85 FD 0A 09 79 01 A0 02 07 02 F1 00 32 23 AE")
    assert split_frames(pkt1 + pkt2) == [pkt1, pkt2]
