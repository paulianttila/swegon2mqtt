"""Swegon Casa RS-485 protocol constants, frame model, and PDU builder."""

from __future__ import annotations

from enum import IntEnum
from typing import Any, NamedTuple

from crccheck.crc import Crc16CcittFalse

SYNC_BYTE_1 = 0xCC
SYNC_BYTE_2 = 0x64
FRAME_SYNC = bytes([SYNC_BYTE_1, SYNC_BYTE_2])


class Ctrl(IntEnum):
    REQUEST = 0x45
    RESPONSE = 0x85


class Addr(IntEnum):
    UNIT = 0x0A
    BROADCAST = 0xFD


class Bank(IntEnum):
    USER = 0x00
    CONFIG = 0x01
    FACTORY = 0x02


class Flag(IntEnum):
    NONE = 0x00
    FAN_SPEED = 0x08
    BROADCAST = 0xA0


class AckStatus(IntEnum):
    OK = 0x01


class OperatingMode(IntEnum):
    AWAY = 0
    HOME = 1
    BOOST = 2


class MsgType(IntEnum):
    POLL_TEMPS = 0x10
    POLL_STATUS = 0x11
    SET_MODE_FAN = 0x20
    MODE_FAN = 0x21
    SUPPLY_FAN_CURVE = 0x23
    EXTRACT_FAN_CURVE = 0x25
    SET_FIREPLACE = 0x30
    FIREPLACE_CONFIG = 0x31
    BOOST_CONFIG = 0x33
    CLOCK_CONFIG = 0x37
    SUMMER_COOLING = 0x3D
    SET_REHEATING = 0x4C
    REHEATING = 0x4D
    SERVICE_CONFIG = 0x51
    SET_UNIT_CLOCK = 0x54
    UNIT_CLOCK = 0x55
    WEEKLY_CLOCK = 0x6F
    LIVE_TELEMETRY = 0x71
    LIVE_STATUS = 0x73
    FIRMWARE_VERSION = 0x75
    PREHEATING = 0x79
    TEMP_LIMITS = 0x81
    SERVICE_REMINDER = 0x87
    UNIT_MODEL = 0x97
    TOKEN_GRANT = 0xA0
    PROFILE_FAN_SPEEDS = 0xA3
    BEACON = 0xAA


class ModeFanField(IntEnum):
    OPERATING_MODE = 0
    UNIT_STATE = 1
    DISPLAY_MODE = 2
    FAN_SPEED = 3
    OVERRIDE_CLEAR = 5
    BOOST_TIMER = 7


class ClockField(IntEnum):
    WEEKDAY = 0
    HOUR = 1
    MINUTE = 2
    SECOND = 3


class FireplaceField(IntEnum):
    DURATION = 0
    ACTIVE = 4


class Frame(NamedTuple):
    first_byte: int
    ctrl: int
    dst: int
    src: int
    data_len: int
    msg_type: int
    bank: int
    flag: int
    payload: bytes

    @property
    def is_broadcast(self) -> bool:
        return self.dst == Addr.BROADCAST and self.flag == Flag.BROADCAST

    @property
    def is_poll_response(self) -> bool:
        return (
            self.ctrl == Ctrl.RESPONSE
            and self.src == Addr.UNIT
            and self.dst == 0x01
            and self.msg_type in {MsgType.POLL_TEMPS, MsgType.POLL_STATUS}
        )

    @property
    def raw_body(self) -> bytes:
        return bytes([self.bank, self.flag]) + self.payload

    @property
    def key(self) -> str:
        if self.is_poll_response:
            return f"{self.msg_type:02X}:--:{self.src:02X}:{self.dst:02X}"
        return f"{self.msg_type:02X}:{self.bank:02X}:{self.src:02X}:{self.dst:02X}"


class PduBuilder:
    """Fluent builder for Swegon RS-485 PDUs with automatic FLAG bitmask & CRC-16."""

    def __init__(self, ctrl: int, dst: int, src: int, msg_type: int) -> None:
        self._ctrl = int(ctrl)
        self._dst = int(dst)
        self._src = int(src)
        self._msg_type = int(msg_type)
        self._bank: int = Bank.USER
        self._flag: int = Flag.NONE
        self._payload = bytearray()

    def with_bank(self, bank: int) -> PduBuilder:
        self._bank = bank & 0xFF
        return self

    def with_flag(self, flag: int) -> PduBuilder:
        self._flag = flag & 0xFF
        return self

    def with_payload_size(self, size: int) -> PduBuilder:
        self._payload = bytearray(size)
        return self

    def with_payload(self, payload: bytes | bytearray) -> PduBuilder:
        self._payload = bytearray(payload)
        return self

    def set_byte(self, index: int, value: int) -> PduBuilder:
        """Set a payload byte without modifying the FLAG bitmask."""
        self._payload[index] = value & 0xFF
        return self

    def set_field(self, index: int, value: int) -> PduBuilder:
        """Set a payload byte and set its corresponding bit (1 << index) in FLAG."""
        self._payload[index] = value & 0xFF
        self._flag |= 1 << index
        return self

    def build(self) -> bytes:
        body = bytes([self._bank, self._flag]) + bytes(self._payload)
        data_len = 1 + len(body)
        msg = (
            bytes(
                [
                    SYNC_BYTE_2,
                    self._ctrl,
                    self._dst,
                    self._src,
                    data_len,
                    self._msg_type,
                ]
            )
            + body
        )
        crc = Crc16CcittFalse.calc(msg)
        return bytes([SYNC_BYTE_1]) + msg + crc.to_bytes(2, "big")


def build_claim_address_frame(addr: int) -> bytes:
    return (
        PduBuilder(Ctrl.RESPONSE, dst=Addr.UNIT, src=addr, msg_type=MsgType.BEACON)
        .with_bank(Bank.USER)
        .with_flag(Flag.NONE)
        .with_payload(bytes([addr]))
        .build()
    )


def build_token_release_frame(addr: int) -> bytes:
    return (
        PduBuilder(Ctrl.RESPONSE, dst=Addr.UNIT, src=addr, msg_type=MsgType.TOKEN_GRANT)
        .with_bank(Bank.USER)
        .with_flag(Flag.NONE)
        .with_payload(bytes([0x00]))
        .build()
    )


def build_set_fan_speed_frame(addr: int, speed: int) -> bytes:
    if not 1 <= speed <= 5:
        raise ValueError(f"Fan speed must be 1-5, got {speed}")
    return (
        PduBuilder(Ctrl.REQUEST, dst=Addr.UNIT, src=addr, msg_type=MsgType.SET_MODE_FAN)
        .with_bank(Bank.USER)
        .with_payload_size(8)
        .set_byte(ModeFanField.OPERATING_MODE, OperatingMode.HOME)
        .set_byte(ModeFanField.UNIT_STATE, 0x01)
        .set_field(ModeFanField.DISPLAY_MODE, 0x01)
        .set_field(ModeFanField.FAN_SPEED, speed)
        .set_field(ModeFanField.OVERRIDE_CLEAR, 0x00)
        .build()
    )


def build_set_operating_mode_frame(
    addr: int, mode: int, boost_minutes: int = 0
) -> bytes:
    if mode not in {OperatingMode.AWAY, OperatingMode.HOME, OperatingMode.BOOST}:
        raise ValueError(f"Operating mode must be 0-2, got {mode}")
    if not 0 <= boost_minutes <= 240:
        raise ValueError(f"Boost minutes must be 0-240, got {boost_minutes}")
    return (
        PduBuilder(Ctrl.REQUEST, dst=Addr.UNIT, src=addr, msg_type=MsgType.SET_MODE_FAN)
        .with_bank(Bank.USER)
        .with_payload_size(8)
        .set_field(ModeFanField.OPERATING_MODE, mode)
        .set_field(ModeFanField.BOOST_TIMER, boost_minutes)
        .build()
    )


def build_set_boost_frame(addr: int, minutes: int) -> bytes:
    if not 0 <= minutes <= 240:
        raise ValueError(f"Boost minutes must be 0-240, got {minutes}")
    if minutes == 0:
        return build_set_operating_mode_frame(addr, OperatingMode.HOME, 0)
    return build_set_operating_mode_frame(addr, OperatingMode.BOOST, minutes)


def build_set_clock_frame(
    addr: int, weekday: int, hour: int, minute: int, second: int = 0
) -> bytes:
    if not 0 <= weekday <= 6:
        raise ValueError(f"Weekday must be 0-6 (Mon-Sun), got {weekday}")
    if not 0 <= hour <= 23:
        raise ValueError(f"Hour must be 0-23, got {hour}")
    if not 0 <= minute <= 59:
        raise ValueError(f"Minute must be 0-59, got {minute}")
    if not 0 <= second <= 59:
        raise ValueError(f"Second must be 0-59, got {second}")
    return (
        PduBuilder(
            Ctrl.REQUEST, dst=Addr.UNIT, src=addr, msg_type=MsgType.SET_UNIT_CLOCK
        )
        .with_bank(Bank.USER)
        .with_payload_size(4)
        .set_field(ClockField.WEEKDAY, weekday)
        .set_field(ClockField.HOUR, hour)
        .set_field(ClockField.MINUTE, minute)
        .set_field(ClockField.SECOND, second)
        .build()
    )


def build_set_fireplace_frame(addr: int, enabled: bool) -> bytes:
    return (
        PduBuilder(
            Ctrl.REQUEST, dst=Addr.UNIT, src=addr, msg_type=MsgType.SET_FIREPLACE
        )
        .with_bank(Bank.USER)
        .with_payload_size(5)
        .set_field(FireplaceField.ACTIVE, 0x02 if enabled else 0x01)
        .build()
    )


WEEKDAY_NAMES = {
    0: "Mon",
    1: "Tue",
    2: "Wed",
    3: "Thu",
    4: "Fri",
    5: "Sat",
    6: "Sun",
}

VALUE_UNITS: dict[str, str] = {
    "outdoorTemp": "°C",
    "supplyTemp": "°C",
    "extractTemp": "°C",
    "supplyTempHeated": "°C",
    "t5": "°C",
    "t6": "°C",
    "t7": "°C",
    "exhaustTemp": "°C",
    "outdoorTempPrecise": "°C",
    "supplyTempPrecise": "°C",
    "extractTempPrecise": "°C",
    "supplyTempHeatedPrecise": "°C",
    "t5Precise": "°C",
    "t6Precise": "°C",
    "t7Precise": "°C",
    "t8Precise": "°C",
    "reheatingSetpoint": "°C",
    "preheatingSetpoint": "°C",
    "summerCoolingSetpoint": "°C",
    "summerCoolingOutdoorLimit": "°C",
    "summerCoolingIndoorLimit": "°C",
    "supplyTempMin": "°C",
    "supplyTempMax": "°C",
    "roomTempMin": "°C",
    "roomTempMax": "°C",
    "dccTemp": "°C",
    "supplyFanSpeed": "rpm",
    "extractFanSpeed": "rpm",
    "efficiency": "%",
    "calcSupplyEfficiency": "%",
    "calcExtractEfficiency": "%",
    "humidity": "%",
    "co2": "ppm",
    "supply24V": "V",
    "supply5V": "V",
    "boostTimer": "min",
    "boostTimeRemaining": "min",
    "serviceReminderIntervalMonths": "mo",
}


def format_ctrl(ctrl: int) -> str:
    try:
        return Ctrl(ctrl).name
    except ValueError:
        return f"0x{ctrl:02X}"


def format_addr(addr: int) -> str:
    try:
        return Addr(addr).name
    except ValueError:
        return f"0x{addr:02X}"


def format_msg_type(msg_type: int) -> str:
    try:
        return f"{MsgType(msg_type).name}({msg_type:02X})"
    except ValueError:
        return f"0x{msg_type:02X}"


def format_bank(frame: Frame) -> str:
    if frame.is_poll_response:
        return "--"
    try:
        return Bank(frame.bank).name
    except ValueError:
        return f"0x{frame.bank:02X}"


def format_frame_header(frame: Frame) -> str:
    return (
        f"{format_msg_type(frame.msg_type)}/{format_bank(frame)}: "
        f"{format_addr(frame.src)}->{format_addr(frame.dst)}"
    )


def format_mode(mode: int) -> str:
    try:
        return f"{OperatingMode(mode).name}({mode})"
    except ValueError:
        return str(mode)


def format_value(key: str, value: Any) -> str:
    if key in {"operatingMode", "unitStatus"} and isinstance(value, int):
        try:
            return f"{value}({OperatingMode(value).name})"
        except ValueError:
            return str(value)
    if key == "unitWeekday" and isinstance(value, int):
        day = WEEKDAY_NAMES.get(value)
        return f"{value}({day})" if day else str(value)
    unit = VALUE_UNITS.get(key, "")
    return f"{value}{unit}" if unit else str(value)


def describe_control_frame(frame: Frame) -> str:
    ctrl_name = format_ctrl(frame.ctrl)

    if frame.msg_type == MsgType.BEACON:
        if frame.ctrl == Ctrl.REQUEST and len(frame.payload) >= 2:
            return (
                f"{ctrl_name} nextAddr={format_addr(frame.payload[0])} "
                f"master={format_addr(frame.payload[1])}"
            )
        if frame.ctrl == Ctrl.RESPONSE and len(frame.payload) >= 1:
            return f"{ctrl_name} claimAddr={format_addr(frame.payload[0])}"

    if frame.msg_type == MsgType.TOKEN_GRANT:
        if frame.ctrl == Ctrl.REQUEST:
            return f"{ctrl_name} tokenGrant"
        if frame.ctrl == Ctrl.RESPONSE:
            return f"{ctrl_name} tokenRelease"

    if frame.ctrl == Ctrl.REQUEST and frame.msg_type in {
        MsgType.POLL_TEMPS,
        MsgType.POLL_STATUS,
    }:
        return f"{ctrl_name} poll"

    if frame.msg_type == MsgType.SET_MODE_FAN:
        if frame.ctrl == Ctrl.REQUEST and len(frame.payload) >= 8:
            fields = []
            for field in ModeFanField:
                if frame.flag & (1 << field):
                    val = frame.payload[field]
                    if field == ModeFanField.OPERATING_MODE:
                        fields.append(f"{field.name}={format_mode(val)}")
                    elif field == ModeFanField.BOOST_TIMER:
                        fields.append(f"{field.name}={val}min")
                    else:
                        fields.append(f"{field.name}={val}")
            if fields:
                return f"{ctrl_name} [{', '.join(fields)}]"
        if frame.ctrl == Ctrl.RESPONSE and len(frame.payload) >= 3:
            try:
                ack = AckStatus(frame.payload[0]).name
            except ValueError:
                ack = f"0x{frame.payload[0]:02X}"
            return (
                f"{ctrl_name} ACK={ack} mode={format_mode(frame.payload[1])} "
                f"fanSpeed={frame.payload[2] & 0x0F}"
            )

    if frame.msg_type == MsgType.SET_FIREPLACE:
        if frame.ctrl == Ctrl.REQUEST and len(frame.payload) >= 5:
            if frame.flag & (1 << FireplaceField.ACTIVE):
                state = "ON" if frame.payload[FireplaceField.ACTIVE] == 0x02 else "OFF"
                return f"{ctrl_name} [FIREPLACE={state}]"
        if frame.ctrl == Ctrl.RESPONSE and len(frame.payload) >= 1:
            try:
                ack = AckStatus(frame.payload[0]).name
            except ValueError:
                ack = f"0x{frame.payload[0]:02X}"
            return f"{ctrl_name} ACK={ack}"

    if frame.msg_type == MsgType.SET_UNIT_CLOCK:
        if frame.ctrl == Ctrl.REQUEST and len(frame.payload) >= 4:
            day = WEEKDAY_NAMES.get(frame.payload[0], str(frame.payload[0]))
            return (
                f"{ctrl_name} [weekday={frame.payload[0]}({day}), "
                f"time={frame.payload[1]:02d}:{frame.payload[2]:02d}:{frame.payload[3]:02d}]"
            )
        if frame.ctrl == Ctrl.RESPONSE and len(frame.payload) >= 1:
            try:
                ack = AckStatus(frame.payload[0]).name
            except ValueError:
                ack = f"0x{frame.payload[0]:02X}"
            return f"{ctrl_name} ACK={ack}"

    return f"{ctrl_name} ctrl=0x{frame.ctrl:02X} flag=0x{frame.flag:02X}"
