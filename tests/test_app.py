import logging
import threading
import time
from datetime import datetime
from unittest.mock import MagicMock

import pytest
from crccheck.crc import Crc16CcittFalse
from prometheus_client import CollectorRegistry

from src.protocol import (
    Addr,
    Bank,
    Ctrl,
    ModeFanField,
    MsgType,
    OperatingMode,
    PduBuilder,
    build_claim_address_frame,
    build_set_boost_frame,
    build_set_clock_frame,
    build_set_fan_speed_frame,
    build_set_fireplace_frame,
    build_set_operating_mode_frame,
    build_token_release_frame,
)
from src.app import MyApp, MyConfig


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


def test_config_defaults():
    cfg = MyConfig()
    assert cfg.APP_NAME == "swegon2mqtt"
    assert cfg.UDP_PORT == 9999
    assert cfg.CACHE_TIME == 300
    assert cfg.MSG_THROTTLE_TIME == 5
    assert cfg.ANALYZER_MODE is False


def test_init_accepts_bool_analyzer_mode(app):
    assert app.analyzer_mode is False
    assert app.get_version() == "3.0.0"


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
    assert app._published["boostActive"] is False
    assert app._published["boostTimeRemaining"] == 0


def test_parse_msg73_timed_boost(app):
    # From test.log line 1144: timed boost 30 min (0x1E) active
    pkt = _with_crc(
        "CC 64 85 FD 0A 18 73 00 A0 00 00 14 00 21 1E 0A 00 00 00 "
        "00 00 04 04 02 00 00 00 00 20 07"
    )
    app.handle_data(pkt)

    assert app._published["boostActive"] is True
    assert app._published["boostTimeRemaining"] == 30
    assert app._published["supplyFanVirtualSpeed"] == 4
    assert app._published["extractFanVirtualSpeed"] == 4
    assert app._published["unitStatus"] == 2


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


def test_analyzer_mode_logs_decoded_values_and_changes(app, caplog):
    app.analyzer_mode = True
    pkt1 = bytes.fromhex("CC 64 85 FD 0A 0B 21 01 A0 01 00 00 03 0A 04 00 00 8C 17")
    pkt2 = _with_crc("CC 64 85 FD 0A 0B 21 01 A0 02 00 00 05 0A 04 00 1E")

    with caplog.at_level(logging.ERROR, logger="test_swegon2mqtt"):
        app.handle_data(pkt1)
        app.handle_data(pkt2)

    messages = [r.getMessage() for r in caplog.records]
    value_logs = [
        m
        for m in messages
        if m.startswith("Values (MODE_FAN(21)/CONFIG: UNIT->BROADCAST):")
    ]
    assert len(value_logs) == 2
    assert "operatingMode=1(HOME)" in value_logs[0]
    assert "fanSpeed=3" in value_logs[0]
    assert "boostTimer=0min" in value_logs[0]
    assert "{1(HOME) -> 2(BOOST)}" in value_logs[1]
    assert "{3 -> 5}" in value_logs[1]
    assert "{0min -> 30min}" in value_logs[1]


def test_parse_msg10_precise_temps(app):
    # Live capture: T1=3.6, T2=19.5, T3=21.0, T4=19.1, T5=10.3, T6=20.0, T7=2.3, T8=11.6
    pkt = _with_crc(
        "CC 64 85 01 0A 13 10 00 24 00 C3 00 D2 00 BF 00 67 00 C8 00 17 00 74 00 00"
    )
    app.handle_data(pkt)

    assert app._published["outdoorTempPrecise"] == 3.6
    assert app._published["supplyTempPrecise"] == 19.5
    assert app._published["extractTempPrecise"] == 21.0
    assert app._published["supplyTempHeatedPrecise"] == 19.1
    assert app._published["t5Precise"] == 10.3
    assert app._published["t6Precise"] == 20.0
    assert app._published["t7Precise"] == 2.3
    assert app._published["t8Precise"] == 11.6


def test_parse_msg11_voltages_and_dcc_temp(app):
    pkt = _with_crc(
        "CC 64 85 01 0A 18 11 01 19 00 00 00 00 00 00 00 00 "
        "02 1C 00 00 00 64 00 00 AC AA 05 01 58"
    )
    app.handle_data(pkt)

    assert app._published["supply24V"] == 28.1
    assert app._published["supply5V"] == 5.4
    assert app._published["dccTemp"] == 100


def test_parse_msg3d_summer_cooling(app):
    # Bank 0x00 ignored, bank 0x01 parsed
    pkt_bank0 = bytes.fromhex("CC 64 85 FD 0A 0A 3D 00 A0 00 15 0D 01 00 0F 19 0D B5")
    app.handle_data(pkt_bank0)
    assert "summerCoolingSetpoint" not in app._published

    pkt_bank1 = bytes.fromhex("CC 64 85 FD 0A 0A 3D 01 A0 00 15 0D 01 00 0F 19 E6 96")
    app.handle_data(pkt_bank1)
    assert app._published["summerCoolingSetpoint"] == 21
    assert app._published["summerCoolingOutdoorLimit"] == 13
    assert app._published["summerCoolingIndoorLimit"] == 1


def test_analyzer_mode_logs_unsupported_and_non_broadcast(app, caplog):
    app.analyzer_mode = True
    unsupported = bytes.fromhex("CC 64 85 FD 0A 07 2B 01 A0 46 5A 00 01 2B 51")
    cmd = _with_crc("CC 64 45 0A 01 0B 20 00 08 00 00 01 03 00 00 00 00")

    with caplog.at_level(logging.ERROR, logger="test_swegon2mqtt"):
        app.handle_data(unsupported)
        app.handle_data(cmd)

    messages = [r.getMessage() for r in caplog.records]
    assert any(
        "Values (0x2B/CONFIG: UNIT->BROADCAST): <unsupported> dec=[70, 90, 0, 1]" in m
        for m in messages
    )
    assert any(
        "Values (SET_MODE_FAN(20)/USER: 0x01->UNIT): REQUEST [FAN_SPEED=3]" in m
        for m in messages
    )


def test_analyzer_mode_describes_beacon_and_token_frames(app, caplog):
    app.analyzer_mode = True
    beacon = _with_crc("CC 64 45 FD 0A 05 AA 00 00 02 0A")
    claim = build_claim_address_frame(0x02)
    grant = _with_crc("CC 64 45 02 0A 03 A0 00 00")
    release = build_token_release_frame(0x02)

    with caplog.at_level(logging.ERROR, logger="test_swegon2mqtt"):
        app.handle_data(beacon + claim + grant + release)

    messages = [r.getMessage() for r in caplog.records]
    assert any(
        "Values (BEACON(AA)/USER: UNIT->BROADCAST): REQUEST nextAddr=0x02 master=UNIT"
        in m
        for m in messages
    )
    assert any(
        "Values (BEACON(AA)/USER: 0x02->UNIT): RESPONSE claimAddr=0x02" in m
        for m in messages
    )
    assert any(
        "Values (TOKEN_GRANT(A0)/USER: UNIT->0x02): REQUEST tokenGrant" in m
        for m in messages
    )
    assert any(
        "Values (TOKEN_GRANT(A0)/USER: 0x02->UNIT): RESPONSE tokenRelease" in m
        for m in messages
    )


def test_get_values_snapshot_and_route_registered(app):
    pkt21 = bytes.fromhex("CC 64 85 FD 0A 0B 21 01 A0 01 00 00 03 0A 04 00 00 8C 17")
    pkt97 = bytes.fromhex(
        "CC 64 85 FD 0A 18 97 02 A0 57 31 30 30 20 45 43 00 16 00 "
        "00 00 F8 F0 41 00 00 00 00 00 08 42 E5"
    )
    app.handle_data(pkt21 + pkt97)

    snapshot = app.get_values()
    assert snapshot["operatingMode"] == 1
    assert snapshot["fanSpeed"] == 3
    assert snapshot["unitModel"] == "W100 EC"
    app.add_url_rule.assert_called_once_with("/values", view_func=app.get_values)


def test_frame_builders_match_captured_packets():
    # Matches test.log line 1136
    claim = build_claim_address_frame(0x01)
    assert claim[:-2] == bytes.fromhex("CC 64 85 0A 01 04 AA 00 00 01")
    assert Crc16CcittFalse.calc(claim[1:-2]) == int.from_bytes(claim[-2:], "big")

    # Matches test.log line 1154
    release = build_token_release_frame(0x01)
    assert release[:-2] == bytes.fromhex("CC 64 85 0A 01 04 A0 00 00 00")
    assert Crc16CcittFalse.calc(release[1:-2]) == int.from_bytes(release[-2:], "big")

    # Matches test2.log line 391 (Modbus GW set fan speed = 3, FLAG=0x2C)
    set_speed = build_set_fan_speed_frame(0x01, 3)
    assert set_speed[:-2] == bytes.fromhex(
        "CC 64 45 0A 01 0B 20 00 2C 01 01 01 03 00 00 00 00"
    )
    assert Crc16CcittFalse.calc(set_speed[1:-2]) == int.from_bytes(
        set_speed[-2:], "big"
    )

    with pytest.raises(ValueError):
        build_set_fan_speed_frame(0x01, 0)
    with pytest.raises(ValueError):
        build_set_fan_speed_frame(0x01, 6)


def test_pdu_builder_auto_flag_bitmask_matches_boost_capture():
    # Matches test.log line 1140: boost (mode=2) for 30 min (0x1E) -> FLAG=0x81
    boost_pdu = (
        PduBuilder(Ctrl.REQUEST, dst=Addr.UNIT, src=0x01, msg_type=MsgType.SET_MODE_FAN)
        .with_bank(Bank.USER)
        .with_payload_size(8)
        .set_byte(ModeFanField.FAN_SPEED, 3)
        .set_field(ModeFanField.OPERATING_MODE, OperatingMode.BOOST)
        .set_field(ModeFanField.BOOST_TIMER, 30)
        .build()
    )
    assert boost_pdu[:-2] == bytes.fromhex(
        "CC 64 45 0A 01 0B 20 00 81 02 00 00 03 00 00 00 1E"
    )
    assert Crc16CcittFalse.calc(boost_pdu[1:-2]) == int.from_bytes(
        boost_pdu[-2:], "big"
    )


def test_set_fan_speed_disabled_by_default(app):
    mock_sock = MagicMock()
    app.udp_socket = mock_sock
    app.last_udp_addr = ("192.168.1.50", 9999)

    app.mqtt_message_received("setFanSpeed", "4")
    app.handle_data(_with_crc("CC 64 45 FD 0A 05 AA 00 00 02 0A"))

    assert app.bus_address is None
    mock_sock.sendto.assert_not_called()


def test_set_fan_speed_full_handshake(app):
    mock_sock = MagicMock()
    app.enable_control = True
    app.udp_socket = mock_sock
    app.last_udp_addr = ("192.168.1.50", 9999)

    # 1. Invalid values rejected
    assert app.request_set_fan_speed("0") is False
    assert app.request_set_fan_speed("6") is False
    assert app.request_set_fan_speed("fast") is False

    # 2. Unit sends 0xAA beacon offering address 0x02 -> app claims 0x02
    app.handle_data(_with_crc("CC 64 45 FD 0A 05 AA 00 00 02 0A"))
    assert app.bus_address == 0x02
    assert mock_sock.sendto.call_args_list[-1][0][0] == build_claim_address_frame(0x02)

    # 3. Queue setFanSpeed=4 and receive 0xA0 token grant -> sends 0x20 write
    app.mqtt_message_received("setFanSpeed", "4")
    app.handle_data(_with_crc("CC 64 45 02 0A 03 A0 00 00"))
    assert mock_sock.sendto.call_args_list[-1][0][0] == build_set_fan_speed_frame(
        0x02, 4
    )

    # 4. Unit ACKs 0x20 (FLAG=0x2C) -> clears pending command & publishes fanSpeed=4
    app.handle_data(_with_crc("CC 64 85 02 0A 06 20 00 2C 01 01 04"))
    assert len(app.pending_commands) == 0
    assert app._published["fanSpeed"] == 4

    # 5. Next 0xA0 token grant with no pending command -> releases token
    app.handle_data(_with_crc("CC 64 45 02 0A 03 A0 00 00"))
    assert mock_sock.sendto.call_args_list[-1][0][0] == build_token_release_frame(0x02)


def test_set_operating_mode_and_boost_handshake(app):
    mock_sock = MagicMock()
    app.enable_control = True
    app.udp_socket = mock_sock
    app.last_udp_addr = ("192.168.1.50", 9999)
    app.bus_address = 0x02
    app.last_token_time = 1e12  # prevent timeout

    # Invalid inputs rejected
    assert app.request_set_operating_mode("turbo") is False
    assert app.request_set_boost("999") is False
    assert app.request_set_boost("abc") is False

    # Queue setOperatingMode=away and setBoost=30
    assert app.request_set_operating_mode("away") is True
    assert app.request_set_boost("30") is True
    assert app.request_set_boost("off") is True

    # 1st token -> sends AWAY (mode=0, timer=0)
    app.handle_data(_with_crc("CC 64 45 02 0A 03 A0 00 00"))
    assert mock_sock.sendto.call_args_list[-1][0][0] == build_set_operating_mode_frame(
        0x02, OperatingMode.AWAY, 0
    )
    app.handle_data(_with_crc("CC 64 85 02 0A 06 20 00 81 01 00 01"))
    assert app._published["operatingMode"] == 0
    assert app._published["fanSpeed"] == 1

    # 2nd token -> sends BOOST 30 min (mode=2, timer=30)
    app.handle_data(_with_crc("CC 64 45 02 0A 03 A0 00 00"))
    assert mock_sock.sendto.call_args_list[-1][0][0] == build_set_boost_frame(0x02, 30)
    app.handle_data(_with_crc("CC 64 85 02 0A 06 20 00 81 01 02 04"))
    assert app._published["operatingMode"] == 2
    assert app._published["fanSpeed"] == 4

    # 3rd token -> sends boost off (HOME, mode=1, timer=0)
    app.handle_data(_with_crc("CC 64 45 02 0A 03 A0 00 00"))
    assert mock_sock.sendto.call_args_list[-1][0][0] == build_set_boost_frame(0x02, 0)
    app.handle_data(_with_crc("CC 64 85 02 0A 06 20 00 81 01 01 03"))
    assert app._published["operatingMode"] == 1
    assert app._published["fanSpeed"] == 3
    assert len(app.pending_commands) == 0


def test_sync_clock_command_and_ack(app):
    mock_sock = MagicMock()
    app.enable_control = True
    app.udp_socket = mock_sock
    app.last_udp_addr = ("192.168.1.50", 9999)
    app.bus_address = 0x02
    app.last_token_time = 1e12

    fixed_dt = datetime(2026, 12, 5, 16, 35, 10)  # Saturday (weekday=5)
    assert app.request_sync_clock(fixed_dt) is True

    # Token grant -> sends 0x54 with FLAG=0x0F, weekday=5, 16:35:10
    app.handle_data(_with_crc("CC 64 45 02 0A 03 A0 00 00"))
    expected = build_set_clock_frame(0x02, 5, 16, 35, 10)
    assert expected[:-2] == bytes.fromhex("CC 64 45 0A 02 07 54 00 0F 05 10 23 0A")
    assert mock_sock.sendto.call_args_list[-1][0][0] == expected

    # Unit ACKs 0x54 -> clears pending command
    app.handle_data(_with_crc("CC 64 85 02 0A 04 54 00 0F 01"))
    assert len(app.pending_commands) == 0


def test_set_fireplace_command_and_ack(app):
    mock_sock = MagicMock()
    app.enable_control = True
    app.udp_socket = mock_sock
    app.last_udp_addr = ("192.168.1.50", 9999)
    app.bus_address = 0x02
    app.last_token_time = 1e12

    assert app.request_activate_fireplace_function("maybe") is False
    assert app.request_activate_fireplace_function("on") is True
    assert app.request_activate_fireplace_function("off") is True

    # Matches takkatoimito.log line 371 (fireplace ON)
    app.handle_data(_with_crc("CC 64 45 02 0A 03 A0 00 00"))
    expected_on = build_set_fireplace_frame(0x02, True)
    assert expected_on[:-2] == bytes.fromhex(
        "CC 64 45 0A 02 08 30 00 10 00 00 00 00 02"
    )
    assert mock_sock.sendto.call_args_list[-1][0][0] == expected_on
    app.handle_data(_with_crc("CC 64 85 02 0A 04 30 00 10 01"))

    # Matches takkatoimito.log line 451 (fireplace OFF)
    app.handle_data(_with_crc("CC 64 45 02 0A 03 A0 00 00"))
    expected_off = build_set_fireplace_frame(0x02, False)
    assert expected_off[:-2] == bytes.fromhex(
        "CC 64 45 0A 02 08 30 00 10 00 00 00 00 01"
    )
    assert mock_sock.sendto.call_args_list[-1][0][0] == expected_off
    app.handle_data(_with_crc("CC 64 85 02 0A 04 30 00 10 01"))
    assert len(app.pending_commands) == 0
