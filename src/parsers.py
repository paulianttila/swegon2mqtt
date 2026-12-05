"""Pure decoders for Swegon Casa RS-485 frames and message payloads."""

from __future__ import annotations

import binascii
import ctypes
import logging
import struct
from typing import Any

try:
    from src.protocol import Bank, Frame, MsgType
except ImportError:
    from protocol import Bank, Frame, MsgType

logger = logging.getLogger(__name__)


def unpack_frame(msg: bytes | bytearray) -> Frame | None:
    if len(msg) < 8:
        logger.debug("Message too short: %d bytes", len(msg))
        return None

    unpack_str = f"<BBBBBBBB{len(msg) - 8}s"
    logger.debug(
        "unpack_str=%s, msg len=%s, msg type=%s, data=%s",
        unpack_str,
        len(msg),
        type(msg),
        binascii.hexlify(msg).upper(),
    )
    return Frame(*struct.unpack(unpack_str, msg))


def decode_frame(frame: Frame) -> dict[str, Any] | None:
    if frame.is_poll_response:
        if frame.msg_type == MsgType.POLL_TEMPS:
            return parse_msg10(frame.raw_body)
        if frame.msg_type == MsgType.POLL_STATUS:
            return parse_msg11(frame.raw_body)
        return None
    if frame.is_broadcast:
        return decode_message(frame.msg_type, frame.bank, frame.payload)
    return None


def decode_message(msg_type: int, bank: int, msg_data: bytes) -> dict[str, Any] | None:
    if msg_type == MsgType.SUMMER_COOLING:
        return parse_msg3d(msg_data) if bank == Bank.CONFIG else None
    if msg_type == MsgType.REHEATING:
        return parse_msg4d(msg_data) if bank == Bank.CONFIG else None

    handler = BROADCAST_HANDLERS.get(msg_type)
    if handler is not None:
        return handler(msg_data)
    return None


def parse_msg10(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x10, data: %s", binascii.hexlify(msg).upper())
    if len(msg) < 16:
        return {}
    t1, t2, t3, t4, t5, t6, t7, t8 = struct.unpack(">8h", msg[:16])
    return {
        "outdoorTempPrecise": t1 / 10.0,
        "supplyTempPrecise": t2 / 10.0,
        "extractTempPrecise": t3 / 10.0,
        "supplyTempHeatedPrecise": t4 / 10.0,
        "t5Precise": t5 / 10.0,
        "t6Precise": t6 / 10.0,
        "t7Precise": t7 / 10.0,
        "t8Precise": t8 / 10.0,
    }


def parse_msg11(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x11, data: %s", binascii.hexlify(msg).upper())
    if len(msg) < 23:
        return {}
    supply_24v = struct.unpack(">H", msg[0:2])[0] / 10.0
    supply_5v = struct.unpack(">H", msg[10:12])[0] / 100.0
    dcc_temp = struct.unpack(">h", msg[14:16])[0]
    return {
        "supply24V": supply_24v,
        "supply5V": supply_5v,
        "dccTemp": dcc_temp,
    }


def parse_msg21(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x21, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 8:
        return {}
    return {
        "operatingMode": data[0],
        "unitState": data[1],
        "displayMode": data[2],
        "fanSpeed": data[3] & 0x0F,
        "boostTimer": data[7],
    }


def parse_msg23(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x23, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 5:
        return {}
    return {"supplyFanSpeedSteps": ",".join(str(v) for v in data[0:5])}


def parse_msg25(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x25, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 5:
        return {}
    return {"extractFanSpeedSteps": ",".join(str(v) for v in data[0:5])}


def parse_msg33(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x33, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 2:
        return {}
    return {"boostEnabled": data[1] == 0x02}


def parse_msg37(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x37, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 3:
        return {}
    return {"clockEnabled": data[2] == 0x02}


def parse_msg3d(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x3D, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 4:
        return {}
    return {
        "summerCoolingSetpoint": data[1],
        "summerCoolingOutdoorLimit": data[2],
        "summerCoolingIndoorLimit": data[3],
    }


def parse_msg4d(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x4D, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 3:
        return {}
    return {
        "reheatingSetpoint": ((data[0] << 8) | data[1]) / 10.0,
        "reheatingEnabled": data[2] > 0,
    }


def parse_msg51(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x51, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 7:
        return {}
    return {
        "serviceReminderIntervalMonths": data[0],
        "sensorFaultMask": data[6],
    }


def parse_msg55(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x55, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 4:
        return {}
    return {
        "unitWeekday": data[0],
        "unitTime": f"{data[1]:02d}:{data[2]:02d}:{data[3]:02d}",
    }


def parse_msg6f(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x6F, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 1:
        return {}
    return {"weeklyClockEnabled": data[0] > 0}


def parse_msg71(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x71, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 13:
        return {}
    outdoor_temp = ctypes.c_int8(data[0]).value
    supply_temp = ctypes.c_int8(data[1]).value
    extract_temp = ctypes.c_int8(data[2]).value
    exhaust_temp = ctypes.c_int8(data[7]).value

    calc_supply_efficiency = 100
    calc_extract_efficiency = 100

    if (extract_temp - outdoor_temp) != 0:
        calc_supply_efficiency = round(
            (float(supply_temp - outdoor_temp) / float(extract_temp - outdoor_temp))
            * 100
        )
        calc_extract_efficiency = round(
            (float(extract_temp - exhaust_temp) / float(extract_temp - outdoor_temp))
            * 100
        )

    calc_supply_efficiency = max(0, min(calc_supply_efficiency, 100))
    calc_extract_efficiency = max(0, min(calc_extract_efficiency, 100))

    return {
        "outdoorTemp": outdoor_temp,
        "supplyTemp": supply_temp,
        "extractTemp": extract_temp,
        "supplyTempHeated": ctypes.c_int8(data[3]).value,
        "t5": ctypes.c_int8(data[4]).value,
        "t6": ctypes.c_int8(data[5]).value,
        "t7": ctypes.c_int8(data[6]).value,
        "exhaustTemp": exhaust_temp,
        "co2": data[8],
        "humidity": data[9],
        "supplyFanSpeed": data[10] * 10,
        "extractFanSpeed": data[11] * 10,
        "efficiency": data[12],
        "calcSupplyEfficiency": calc_supply_efficiency,
        "calcExtractEfficiency": calc_extract_efficiency,
    }


def parse_msg73(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x73, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 15:
        return {}

    return {
        "heatingState": (data[0] & 0x01) > 0,
        "coolingState": (data[0] & 0x02) > 0,
        "bypassState": (data[0] & 0x04) > 0,
        "freezeProtectionState": (data[0] & 0x08) > 0,
        "preheatingState": (data[0] & 0x10) > 0,
        "chillingState": (data[0] & 0x20) > 0,
        "preheaterOverheatState": (data[0] & 0x40) > 0,
        "reheatingState": (data[0] & 0x80) > 0,
        "fireplaceFunctionState": (data[1] & 0x01) > 0,
        "underpressureCompensationState": (data[1] & 0x02) > 0,
        "externalBoostState": (data[1] & 0x04) > 0,
        "humidityBoostState": (data[1] & 0x08) > 0,
        "co2BoostState": (data[1] & 0x10) > 0,
        "defrostingState": (data[1] & 0x20) > 0,
        "defrostStarterMode": (data[1] & 0x40) > 0,
        "tfStopState": (data[1] & 0x80) > 0,
        "externalBoostFunctionState": (data[3] & 0x04) > 0,
        "externalFireplaceFunctionState": (data[3] & 0x08) > 0,
        "filterGuardStatus": (data[3] & 0x10) > 0,
        "irFreezeProtectionStatus": (data[3] & 0x20) > 0,
        "emergencyStopState": (data[3] & 0x80) > 0,
        "boostActive": (data[19] & 0x20) > 0 if len(data) > 19 else False,
        "boostTimeRemaining": data[5],
        "reheatingFreezingAlarm": (data[7] & 0x01) > 0,
        "reheatingOverheatAlarm": (data[7] & 0x02) > 0,
        "irSensorFailure": (data[7] & 0x04) > 0,
        "supplyFanFailure": (data[7] & 0x08) > 0,
        "extractFanFailure": (data[7] & 0x10) > 0,
        "temperatureDeviationFailure": (data[7] & 0x20) > 0,
        "efficiencyAlarm": (data[8] & 0x01) > 0,
        "filterGuardAlarm": (data[8] & 0x02) > 0,
        "serviceReminder": (data[8] & 0x04) > 0,
        "temperatureFailure": (data[8] & 0x08) > 0,
        "afterheatingSetpointSupplyAirRegulated": data[10],
        "afterheatingSetpointRoomRegulated": data[11],
        "supplyFanVirtualSpeed": data[12],
        "extractFanVirtualSpeed": data[13],
        "unitStatus": data[14],
    }


def parse_msg75(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x75, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 7:
        return {}
    return {
        "rcVersion": f"{data[1]}.{data[2]}",
        "fstVersion": f"{data[5]}.{data[6]}",
    }


def parse_msg79(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x79, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 4:
        return {}
    return {"preheatingSetpoint": ctypes.c_int8(data[3]).value}


def parse_msg81(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x81, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 4:
        return {}
    return {
        "supplyTempMin": data[0],
        "supplyTempMax": data[1],
        "roomTempMin": data[2],
        "roomTempMax": data[3],
    }


def parse_msg87(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x87, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 2:
        return {}
    return {"serviceReminderEnabled": data[1] == 0x02}


def parse_msg97(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0x97, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 8:
        return {}
    model = (
        bytes(data[0:8]).split(b"\x00", 1)[0].decode("ascii", errors="ignore").strip()
    )
    return {"unitModel": model}


def parse_msga3(msg: bytes) -> dict[str, Any]:
    logger.debug("Parse message 0xA3, data: %s", binascii.hexlify(msg).upper())
    data = bytearray(msg)
    if len(data) < 3:
        return {}
    return {
        "awayFanSpeed": data[0],
        "homeFanSpeed": data[1],
        "boostFanSpeed": data[2],
    }


BROADCAST_HANDLERS = {
    MsgType.MODE_FAN: parse_msg21,
    MsgType.SUPPLY_FAN_CURVE: parse_msg23,
    MsgType.EXTRACT_FAN_CURVE: parse_msg25,
    MsgType.BOOST_CONFIG: parse_msg33,
    MsgType.CLOCK_CONFIG: parse_msg37,
    MsgType.SERVICE_CONFIG: parse_msg51,
    MsgType.UNIT_CLOCK: parse_msg55,
    MsgType.WEEKLY_CLOCK: parse_msg6f,
    MsgType.LIVE_TELEMETRY: parse_msg71,
    MsgType.LIVE_STATUS: parse_msg73,
    MsgType.FIRMWARE_VERSION: parse_msg75,
    MsgType.PREHEATING: parse_msg79,
    MsgType.TEMP_LIMITS: parse_msg81,
    MsgType.SERVICE_REMINDER: parse_msg87,
    MsgType.UNIT_MODEL: parse_msg97,
    MsgType.PROFILE_FAN_SPEEDS: parse_msga3,
}
