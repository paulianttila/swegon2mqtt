import logging
import threading
import time
from unittest.mock import MagicMock

import pytest
from crccheck.crc import Crc16CcittFalse
from prometheus_client import CollectorRegistry

from src.app import MyApp


def _with_crc(hex_without_crc: str) -> bytes:
    raw = bytes.fromhex(hex_without_crc)
    crc = Crc16CcittFalse.calc(raw[1:])
    return raw + crc.to_bytes(2, "big")


@pytest.fixture
def app():
    published = {}
    callbacks = MagicMock()
    callbacks.get_logger.return_value = logging.getLogger("test_swegon2mqtt")
    callbacks.get_config.return_value = {
        "UDP_PORT": 0,
        "CACHE_TIME": 300,
        "MSG_THROTTLE_TIME": 5,
        "ANALYZER_MODE": False,
    }
    callbacks.get_metrics_registry.return_value = CollectorRegistry()
    callbacks.publish_value_to_mqtt_topic.side_effect = (
        lambda key, value, retain=False: published.__setitem__(key, value)
    )

    instance = MyApp()
    instance.init(callbacks)
    instance._published = published
    return instance


def test_init_accepts_bool_analyzer_mode(app):
    assert app.analyzer_mode is False


def test_health_check_before_start(app):
    assert app.do_healthy_check() is False


def test_stop_gracefully_terminates_receiver_thread(app):
    app.udp_receiver = threading.Thread(target=app.start, daemon=True)
    app.udp_receiver.start()
    time.sleep(0.05)
    assert app.do_healthy_check() is True

    app.stop()
    assert app.do_healthy_check() is False


def test_parse_msg21(app):
    # From messages.txt line 17
    pkt = bytes.fromhex("CC 64 85 FD 0A 0B 21 01 A0 01 00 00 03 0A 04 00 00 8C 17")
    app.handle_data(pkt)

    assert app._published["operatingMode"] == 1
    assert app._published["unitState"] == 0
    assert app._published["displayMode"] == 0
    assert app._published["fanSpeed"] == 3
    assert app._published["boostTimer"] == 0


def test_parse_msg4d_bank_filtering(app):
    # Bank 0x00 (messages.txt line 22) should be ignored
    pkt_bank0 = bytes.fromhex(
        "CC 64 85 FD 0A 0E 4D 00 A0 00 AA 00 00 01 01 FF 00 96 01 18 65 98"
    )
    app.handle_data(pkt_bank0)
    assert "reheatingSetpoint" not in app._published

    # Bank 0x01 (messages.txt line 45) should be parsed
    pkt_bank1 = bytes.fromhex(
        "CC 64 85 FD 0A 0E 4D 01 A0 00 AA 03 00 02 01 FF 00 96 01 18 D5 3D"
    )
    app.handle_data(pkt_bank1)
    assert app._published["reheatingSetpoint"] == 17.0
    assert app._published["reheatingEnabled"] is True


def test_parse_msg55(app):
    # From messages.txt line 301 (Thursday 18:10:11)
    pkt = _with_crc("CC 64 85 FD 0A 07 55 00 A0 03 12 0A 0B")
    app.handle_data(pkt)

    assert app._published["unitWeekday"] == 3
    assert app._published["unitTime"] == "18:10:11"


def test_parse_msg6f(app):
    # From messages.txt line 55
    pkt = bytes.fromhex("CC 64 85 FD 0A 04 6F 01 A0 01 B4 42")
    app.handle_data(pkt)

    assert app._published["weeklyClockEnabled"] is True


def test_parse_msg71(app):
    # From messages.txt line 57
    pkt = bytes.fromhex(
        "CC 64 85 FD 0A 13 71 00 A0 FD 09 15 09 0A 04 FB 09 "
        "00 00 9B A8 2D 00 00 00 04 97"
    )
    app.handle_data(pkt)

    assert app._published["outdoorTemp"] == -3
    assert app._published["supplyTemp"] == 9
    assert app._published["extractTemp"] == 21
    assert app._published["supplyTempHeated"] == 9
    assert app._published["t5"] == 10
    assert app._published["t6"] == 4
    assert app._published["t7"] == -5
    assert app._published["exhaustTemp"] == 9
    assert app._published["co2"] == 0
    assert app._published["humidity"] == 0
    assert app._published["supplyFanSpeed"] == 1550
    assert app._published["extractFanSpeed"] == 1680
    assert app._published["efficiency"] == 45
    assert app._published["calcSupplyEfficiency"] == 50
    assert app._published["calcExtractEfficiency"] == 50


def test_parse_msg73_states(app):
    # From messages.txt line 166: preheating + reheating active (0x90)
    pkt = _with_crc(
        "CC 64 85 FD 0A 18 73 00 A0 90 00 14 00 21 00 0A 00 00 01 "
        "E3 00 02 02 01 01 00 00 00 40 07"
    )
    app.handle_data(pkt)

    assert app._published["preheatingState"] is True
    assert app._published["reheatingState"] is True
    assert app._published["bypassState"] is False
    assert app._published["efficiencyAlarm"] is False
    assert app._published["supplyFanVirtualSpeed"] == 2
    assert app._published["extractFanVirtualSpeed"] == 2
    assert app._published["unitStatus"] == 1


def test_parse_msg75(app):
    # From messages.txt line 23
    pkt = bytes.fromhex(
        "CC 64 85 FD 0A 11 75 01 A0 01 01 29 04 85 01 45 00 00 00 00 00 00 00 0B 97"
    )
    app.handle_data(pkt)

    assert app._published["rcVersion"] == "1.41"
    assert app._published["fstVersion"] == "1.69"


def test_parse_msg79(app):
    # From messages.txt line 56
    pkt = bytes.fromhex("CC 64 85 FD 0A 09 79 01 A0 02 07 02 F1 00 32 23 AE")
    app.handle_data(pkt)

    assert app._published["preheatingSetpoint"] == -15


def test_parse_msg87(app):
    # From messages.txt line 46
    pkt = bytes.fromhex("CC 64 85 FD 0A 0B 87 01 A0 01 02 00 00 00 00 00 00 64 69")
    app.handle_data(pkt)

    assert app._published["serviceReminderEnabled"] is True


def test_parse_msg23_and_msg25(app):
    # From messages.txt lines 25-26
    pkt23 = bytes.fromhex("CC 64 85 FD 0A 08 23 01 A0 32 3A 46 55 64 CE 81")
    pkt25 = bytes.fromhex("CC 64 85 FD 0A 08 25 01 A0 32 3C 46 55 64 69 D3")
    app.handle_data(pkt23 + pkt25)

    assert app._published["supplyFanSpeedSteps"] == "50,58,70,85,100"
    assert app._published["extractFanSpeedSteps"] == "50,60,70,85,100"


def test_parse_msg33_and_msg37(app):
    # From messages.txt lines 32 and 34
    pkt33 = bytes.fromhex("CC 64 85 FD 0A 0B 33 01 A0 0A 02 00 00 00 01 01 00 91 6D")
    pkt37 = bytes.fromhex("CC 64 85 FD 0A 0B 37 01 A0 02 3C 02 02 0A 32 00 00 BD 59")
    app.handle_data(pkt33 + pkt37)

    assert app._published["boostEnabled"] is True
    assert app._published["clockEnabled"] is True


def test_parse_msg51(app):
    # From messages.txt line 48
    pkt = bytes.fromhex("CC 64 85 FD 0A 0B 51 01 A0 06 05 02 32 03 1E FF 3C 27 30")
    app.handle_data(pkt)

    assert app._published["serviceReminderIntervalMonths"] == 6
    assert app._published["sensorFaultMask"] == 0xFF


def test_parse_msg81(app):
    # From messages.txt line 40
    pkt = bytes.fromhex("CC 64 85 FD 0A 07 81 01 A0 0D 14 12 19 9D 17")
    app.handle_data(pkt)

    assert app._published["supplyTempMin"] == 13
    assert app._published["supplyTempMax"] == 20
    assert app._published["roomTempMin"] == 18
    assert app._published["roomTempMax"] == 25


def test_parse_msga3(app):
    # From messages.txt line 27
    pkt = bytes.fromhex("CC 64 85 FD 0A 09 A3 01 A0 01 03 05 03 03 03 97 7B")
    app.handle_data(pkt)

    assert app._published["awayFanSpeed"] == 1
    assert app._published["homeFanSpeed"] == 3
    assert app._published["boostFanSpeed"] == 5


def test_parse_msg97(app):
    # From messages.txt line 24
    pkt = bytes.fromhex(
        "CC 64 85 FD 0A 18 97 02 A0 57 31 30 30 20 45 43 00 16 00 "
        "00 00 F8 F0 41 00 00 00 00 00 08 42 E5"
    )
    app.handle_data(pkt)

    assert app._published["unitModel"] == "W100 EC"


def test_multiple_packets_in_single_udp_datagram(app):
    pkt1 = bytes.fromhex("CC 64 85 FD 0A 04 6F 01 A0 01 B4 42")
    pkt2 = bytes.fromhex("CC 64 85 FD 0A 09 79 01 A0 02 07 02 F1 00 32 23 AE")
    app.handle_data(pkt1 + pkt2)

    assert app._published["weeklyClockEnabled"] is True
    assert app._published["preheatingSetpoint"] == -15


def test_bad_crc_and_non_broadcast_ignored(app):
    bad_crc = bytes.fromhex("CC 64 85 FD 0A 04 6F 01 A0 01 00 00")
    app.handle_data(bad_crc)
    assert app._published == {}

    # Non-broadcast command frame (01 -> 0A)
    cmd = _with_crc("CC 64 45 0A 01 0B 20 00 08 00 00 01 03 00 00 00 00")
    app.handle_data(cmd)
    assert app._published == {}


def test_inline_diff_returns_clean_strings(app):
    diff = app.inline_diff("6485FD", "6445FD")
    assert "b'" not in diff
    assert "{8 -> 4}" in diff
