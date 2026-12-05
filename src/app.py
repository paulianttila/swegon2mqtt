from pymqttframework import Framework
from pymqttframework import Config
from pymqttframework.callbacks import Callbacks
from pymqttframework.app import TriggerSource

from prometheus_client import Counter

import binascii
import ctypes
import difflib
import logging
import os
import socket
import struct
import threading
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from typing import Any, NamedTuple
from cacheout import Cache
from crccheck.crc import Crc16CcittFalse


class RawRecorder:
    def __init__(
        self,
        file_path: str,
        changes_only: bool = False,
        max_bytes: int = 10 * 1024 * 1024,
        backup_count: int = 5,
    ) -> None:
        self.file_path = file_path
        self.changes_only = changes_only
        self._lock = threading.Lock()
        self._last_by_key: dict[str, bytes] = {}

        parent = os.path.dirname(os.path.abspath(file_path))
        if parent:
            os.makedirs(parent, exist_ok=True)

        self._handler = RotatingFileHandler(
            file_path,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        self._handler.setFormatter(logging.Formatter("%(message)s"))

    def record(self, data: bytes | bytearray, frame_key: str | None = None) -> bool:
        raw = bytes(data)
        with self._lock:
            if self.changes_only and frame_key is not None:
                if self._last_by_key.get(frame_key) == raw:
                    return False
                self._last_by_key[frame_key] = raw

            ts = (
                datetime.now(timezone.utc)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z")
            )
            hex_str = binascii.hexlify(raw).upper().decode("ascii")
            record = logging.LogRecord(
                name="swegon_raw",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg=f"{ts} {hex_str}",
                args=(),
                exc_info=None,
            )
            self._handler.emit(record)
            return True

    def close(self) -> None:
        with self._lock:
            self._handler.flush()
            self._handler.close()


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
    def is_poll_response(self) -> bool:
        return (
            self.ctrl == 0x85
            and self.src == 0x0A
            and self.dst == 0x01
            and self.msg_type in {0x10, 0x11}
        )

    @property
    def raw_body(self) -> bytes:
        return bytes([self.bank, self.flag]) + self.payload

    @property
    def key(self) -> str:
        if self.is_poll_response:
            return f"{self.msg_type:02X}:--:{self.src:02X}:{self.dst:02X}"
        return f"{self.msg_type:02X}:{self.bank:02X}:{self.src:02X}:{self.dst:02X}"


class MyConfig(Config):
    def __init__(self):
        super().__init__(self.APP_NAME)

    APP_NAME = "swegon2mqtt"

    # App specific variables

    UDP_PORT = 9999
    CACHE_TIME = 300
    MSG_THROTTLE_TIME = 5
    ANALYZER_MODE = False
    RECORD_RAW_DATA = False
    RECORD_FILE = ""
    RECORD_CHANGES_ONLY = False
    RECORD_MAX_BYTES = 10 * 1024 * 1024
    RECORD_BACKUP_COUNT = 5


class MyApp:
    def init(self, callbacks: Callbacks) -> None:
        self.logger = callbacks.get_logger()
        self.config = callbacks.get_config()
        self.metrics_registry = callbacks.get_metrics_registry()
        self.add_url_rule = callbacks.add_url_rule
        self.publish_value_to_mqtt_topic = callbacks.publish_value_to_mqtt_topic
        self.subscribe_to_mqtt_topic = callbacks.subscribe_to_mqtt_topic
        self.received_messages_metric = Counter(
            "received_messages", "", registry=self.metrics_registry
        )
        self.received_messages_errors_metric = Counter(
            "received_message_errors", "", registry=self.metrics_registry
        )
        self.exit = False

        self.udp_receiver = None
        self.messageCache = Cache(maxsize=256, ttl=self.config["MSG_THROTTLE_TIME"])
        self.valueCache = Cache(maxsize=256, ttl=self.config["CACHE_TIME"])
        self.messagesForDiff = {}
        self.decodedForDiff: dict[str, dict[str, Any]] = {}
        self.latestValues: dict[str, Any] = {}
        self.analyzer_mode = str(self.config["ANALYZER_MODE"]).lower() in {
            "yes",
            "true",
            "1",
        }
        self.record_raw_data = str(
            self.config.get("RECORD_RAW_DATA", False)
        ).lower() in {"yes", "true", "1"}
        self.record_file = str(self.config.get("RECORD_FILE", "") or "")
        self.record_changes_only = str(
            self.config.get("RECORD_CHANGES_ONLY", False)
        ).lower() in {"yes", "true", "1"}
        self.record_max_bytes = int(
            self.config.get("RECORD_MAX_BYTES", 10 * 1024 * 1024)
        )
        self.record_backup_count = int(self.config.get("RECORD_BACKUP_COUNT", 5))
        self.raw_recorder: RawRecorder | None = None
        if self.record_raw_data:
            self._ensure_raw_recorder()

        self.add_url_rule("/values", view_func=self.get_values)

    def _ensure_raw_recorder(self) -> None:
        if self.raw_recorder is None and self.record_file:
            self.raw_recorder = RawRecorder(
                file_path=self.record_file,
                changes_only=self.record_changes_only,
                max_bytes=self.record_max_bytes,
                backup_count=self.record_backup_count,
            )
            self.logger.info("Raw data recording enabled: %s", self.record_file)

    def get_values(self) -> dict[str, Any]:
        return dict(self.latestValues)

    def get_version(self) -> str:
        return "3.0.0"

    def stop(self) -> None:
        self.logger.debug("Stopping...")
        self.exit = True
        if self.udp_receiver and self.udp_receiver.is_alive():
            self.udp_receiver.join(timeout=5)
        if self.raw_recorder is not None:
            self.raw_recorder.close()
        self.logger.debug("Exit")

    def subscribe_to_mqtt_topics(self) -> None:
        self.subscribe_to_mqtt_topic("analyzerMode")
        self.subscribe_to_mqtt_topic("recordRawData")

    def mqtt_message_received(self, topic: str, message: str) -> None:
        if topic == "analyzerMode":
            self.analyzer_mode = message.lower() in {"yes", "true", "1"}
        elif topic == "recordRawData":
            self.record_raw_data = message.lower() in {"yes", "true", "1"}
            if self.record_raw_data:
                self._ensure_raw_recorder()

    def do_healthy_check(self) -> bool:
        return self.udp_receiver is not None and self.udp_receiver.is_alive()

    # Do work
    def do_update(self, trigger_source: TriggerSource) -> None:
        self.logger.debug("update called, trigger_source=%s", trigger_source)
        if trigger_source == trigger_source.MANUAL:
            self.valueCache.clear()

        if self.udp_receiver is None:
            self.logger.info("Start UDP receiver")
            self.udp_receiver = threading.Thread(target=self.start, daemon=True)
            self.udp_receiver.start()

    def start(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(1.0)
            sock.bind(("0.0.0.0", self.config["UDP_PORT"]))  # nosec
            self.logger.debug("Waiting data from UDP port %d", self.config["UDP_PORT"])

            while not self.exit:
                try:
                    data, addr = sock.recvfrom(1024)  # buffer size is 1024 bytes
                    self.received_messages_metric.inc()

                    if not data:
                        self.logger.debug("No data")
                        continue
                    self.handle_data(data)
                except socket.timeout:
                    continue
                except Exception as e:
                    self.received_messages_errors_metric.inc()
                    self.logger.error(f"Error occured: {e}")
                    self.logger.debug(f"Error occured: {e}", exc_info=True)

        self.logger.debug("UDP receiver stopped")

    def publish_value(self, key, value):
        previousvalue = self.valueCache.get(key)
        publish = False
        if previousvalue is None:
            self.logger.debug("%s: no cache value available", key)
            publish = True
        elif value == previousvalue:
            self.logger.debug("%s = %s : skip update because of same value", key, value)
        else:
            publish = True

        if publish:
            self.logger.info("%s = %s", key, value)
            self.publish_value_to_mqtt_topic(key, value, False)
            self.valueCache.set(key, value)

    def _unpack_frame(self, msg) -> Frame | None:
        if len(msg) < 8:
            self.logger.debug("Message too short: %d bytes", len(msg))
            return None

        unpackStr = "<BBBBBBBB{0}s".format(len(msg) - 8)
        self.logger.debug(
            "unpackStr=%s, msg len=%s, msg type=%s, data=%s",
            unpackStr,
            len(msg),
            type(msg),
            binascii.hexlify(msg).upper(),
        )
        return Frame(*struct.unpack(unpackStr, msg))

    def parse_message(self, msg):
        frame = self._unpack_frame(msg)
        if frame is None:
            return

        self.logger.debug(
            "firstByte=%02X, ctrl=%02X, destinationAddress=%02X"
            ", sourceAddress=%02X, dataLen=%02X, msgType=%02X"
            ", bank=%02X, flag=%02X, msgData=%s",
            frame.first_byte,
            frame.ctrl,
            frame.dst,
            frame.src,
            frame.data_len,
            frame.msg_type,
            frame.bank,
            frame.flag,
            binascii.hexlify(frame.payload).upper(),
        )

        if frame.data_len != len(msg) - 5:
            self.logger.debug(
                "Invalid dataLen=%d for msg len=%d", frame.data_len, len(msg)
            )
            return

        is_broadcast = frame.dst == 0xFD and frame.flag == 0xA0
        if not is_broadcast and not frame.is_poll_response:
            self.logger.debug(
                "Skipping non-broadcast message: dst=%02X, flag=%02X",
                frame.dst,
                frame.flag,
            )
            return

        msgKey = frame.key
        previousMsg = self.messageCache.get(msgKey, None)

        if previousMsg is None:
            values = self.decode_frame(frame)
            if values is not None:
                self.latestValues.update(values)
                for key, value in values.items():
                    self.publish_value(key, value)
            else:
                self.logger.debug(
                    "Unsupported message type received: 0x%02X", frame.msg_type
                )
            self.messageCache.set(msgKey, msg)
        else:
            self.logger.debug(f"Skip message parsing for msgKey: {msgKey}")

    def decode_frame(self, frame: Frame) -> dict[str, Any] | None:
        if frame.is_poll_response:
            if frame.msg_type == 0x10:
                return self.parse_msg10(frame.raw_body)
            if frame.msg_type == 0x11:
                return self.parse_msg11(frame.raw_body)
            return None
        if frame.dst == 0xFD and frame.flag == 0xA0:
            return self.decode_message(frame.msg_type, frame.bank, frame.payload)
        return None

    def decode_message(
        self, msgType: int, bank: int, msgData: bytes
    ) -> dict[str, Any] | None:
        if msgType == 0x3D:
            if bank == 0x01:
                return self.parse_msg3d(msgData)
            return None
        if msgType == 0x4D:
            if bank == 0x01:
                return self.parse_msg4d(msgData)
            return None

        handlers = {
            0x21: self.parse_msg21,
            0x23: self.parse_msg23,
            0x25: self.parse_msg25,
            0x33: self.parse_msg33,
            0x37: self.parse_msg37,
            0x51: self.parse_msg51,
            0x55: self.parse_msg55,
            0x6F: self.parse_msg6f,
            0x71: self.parse_msg71,
            0x73: self.parse_msg73,
            0x75: self.parse_msg75,
            0x79: self.parse_msg79,
            0x81: self.parse_msg81,
            0x87: self.parse_msg87,
            0x97: self.parse_msg97,
            0xA3: self.parse_msga3,
        }
        handler = handlers.get(msgType)
        if handler:
            return handler(msgData)
        return None

    def parse_msg10(self, msg: bytes) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x10, data: {binascii.hexlify(msg).upper()}")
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

    def parse_msg11(self, msg: bytes) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x11, data: {binascii.hexlify(msg).upper()}")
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

    def parse_msg21(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x21, data: {binascii.hexlify(msg).upper()}")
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

    def parse_msg23(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x23, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 5:
            return {}
        return {"supplyFanSpeedSteps": ",".join(str(v) for v in data[0:5])}

    def parse_msg25(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x25, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 5:
            return {}
        return {"extractFanSpeedSteps": ",".join(str(v) for v in data[0:5])}

    def parse_msg33(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x33, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 2:
            return {}
        return {"boostEnabled": data[1] == 0x02}

    def parse_msg37(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x37, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 3:
            return {}
        return {"clockEnabled": data[2] == 0x02}

    def parse_msg3d(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x3D, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 4:
            return {}
        return {
            "summerCoolingSetpoint": data[1],
            "summerCoolingOutdoorLimit": data[2],
            "summerCoolingIndoorLimit": data[3],
        }

    def parse_msg4d(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x4D, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 3:
            return {}
        return {
            "reheatingSetpoint": ((data[0] << 8) | data[1]) / 10.0,
            "reheatingEnabled": data[2] > 0,
        }

    def parse_msg51(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x51, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 7:
            return {}
        return {
            "serviceReminderIntervalMonths": data[0],
            "sensorFaultMask": data[6],
        }

    def parse_msg55(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x55, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 4:
            return {}
        return {
            "unitWeekday": data[0],
            "unitTime": f"{data[1]:02d}:{data[2]:02d}:{data[3]:02d}",
        }

    def parse_msg6f(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x6F, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 1:
            return {}
        return {"weeklyClockEnabled": data[0] > 0}

    def parse_msg71(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x71, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 13:
            return {}
        outdoorTemp = ctypes.c_int8(data[0]).value
        supplyTemp = ctypes.c_int8(data[1]).value
        extractTemp = ctypes.c_int8(data[2]).value
        exhaustTemp = ctypes.c_int8(data[7]).value

        calcSupplyEfficiency = 100
        calcExtractEfficiency = 100

        if (extractTemp - outdoorTemp) != 0:
            calcSupplyEfficiency = round(
                (float(supplyTemp - outdoorTemp) / float(extractTemp - outdoorTemp))
                * 100
            )
            calcExtractEfficiency = round(
                (float(extractTemp - exhaustTemp) / float(extractTemp - outdoorTemp))
                * 100
            )

        calcSupplyEfficiency = min(calcSupplyEfficiency, 100)
        calcSupplyEfficiency = max(calcSupplyEfficiency, 0)

        calcExtractEfficiency = min(calcExtractEfficiency, 100)
        calcExtractEfficiency = max(calcExtractEfficiency, 0)

        return {
            "outdoorTemp": outdoorTemp,
            "supplyTemp": supplyTemp,
            "extractTemp": extractTemp,
            "supplyTempHeated": ctypes.c_int8(data[3]).value,
            "t5": ctypes.c_int8(data[4]).value,
            "t6": ctypes.c_int8(data[5]).value,
            "t7": ctypes.c_int8(data[6]).value,
            "exhaustTemp": exhaustTemp,
            "co2": data[8],
            "humidity": data[9],
            "supplyFanSpeed": data[10] * 10,
            "extractFanSpeed": data[11] * 10,
            "efficiency": data[12],
            "calcSupplyEfficiency": calcSupplyEfficiency,
            "calcExtractEfficiency": calcExtractEfficiency,
        }

    def parse_msg73(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x73, data: {binascii.hexlify(msg).upper()}")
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

    def parse_msg75(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x75, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 7:
            return {}
        return {
            "rcVersion": f"{data[1]}.{data[2]}",
            "fstVersion": f"{data[5]}.{data[6]}",
        }

    def parse_msg79(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x79, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 4:
            return {}
        return {"preheatingSetpoint": ctypes.c_int8(data[3]).value}

    def parse_msg81(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x81, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 4:
            return {}
        return {
            "supplyTempMin": data[0],
            "supplyTempMax": data[1],
            "roomTempMin": data[2],
            "roomTempMax": data[3],
        }

    def parse_msg87(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x87, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 2:
            return {}
        return {"serviceReminderEnabled": data[1] == 0x02}

    def parse_msg97(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0x97, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 8:
            return {}
        model = (
            bytes(data[0:8])
            .split(b"\x00", 1)[0]
            .decode("ascii", errors="ignore")
            .strip()
        )
        return {"unitModel": model}

    def parse_msga3(self, msg) -> dict[str, Any]:
        self.logger.debug(f"Parse message 0xA3, data: {binascii.hexlify(msg).upper()}")
        data = bytearray(msg)
        if len(data) < 3:
            return {}
        return {
            "awayFanSpeed": data[0],
            "homeFanSpeed": data[1],
            "boostFanSpeed": data[2],
        }

    def handle_data(self, data):
        self.logger.debug(
            "Received data (type=%s): %s", type(data), binascii.hexlify(data).upper()
        )
        d = bytearray(data)

        # UDP message might contain multiple short messages

        elements = d.split(b"\xcc\x64")
        for msg in elements:
            if len(msg):
                self.handle_message(bytearray(b"\xcc\x64") + msg)

    def handle_message(self, data):
        if self.record_raw_data and self.raw_recorder is not None:
            frame_key = None
            if len(data) > 10 and data[0] == 0xCC:
                frame = self._unpack_frame(data[1 : len(data) - 2])
                if frame is not None:
                    frame_key = frame.key
            self.raw_recorder.record(data, frame_key)

        if len(data) > 10 and data[0] == 0xCC:
            crcFromMsg = (data[-2] << 8) + data[-1]

            # copy payload from second byte to the end without crc checksum
            msg = data[1 : len(data) - 2]

            calcCrc = Crc16CcittFalse.calc(msg)

            if calcCrc == crcFromMsg:
                self.logger.debug(
                    "CRC OK, Message: %s, 0x%04X (crcFromMsg) == 0x%04X (calcCrc)",
                    binascii.hexlify(msg).upper(),
                    crcFromMsg,
                    calcCrc,
                )
                if self.analyzer_mode:
                    self.analyze_message(msg)
                self.parse_message(msg)
            elif self.analyzer_mode:
                self.logger.error(
                    "CRC FAILURE, PDU: %s, Message: %s"
                    ", 0x%04X (crcFromMsg) !=0x%04X (calcCrc)",
                    binascii.hexlify(data).upper(),
                    binascii.hexlify(msg).upper(),
                    crcFromMsg,
                    calcCrc,
                )
            else:
                self.logger.debug(
                    "CRC FAILURE, PDU: %s, Message: %s"
                    ", 0x%04X (crcFromMsg) !=0x%04X (calcCrc)",
                    binascii.hexlify(data).upper(),
                    binascii.hexlify(msg).upper(),
                    crcFromMsg,
                    calcCrc,
                )
        elif self.analyzer_mode:
            self.logger.error(
                "Invalid message received, PDU: %s", binascii.hexlify(data).upper()
            )
        else:
            self.logger.debug(
                "Invalid message received, PDU: %s", binascii.hexlify(data).upper()
            )

    def analyze_message(self, msg):
        frame = self._unpack_frame(msg)
        if frame is None:
            return

        msgKey = frame.key

        previousMsg = self.messagesForDiff.get(msgKey, bytearray())
        self.messagesForDiff[msgKey] = msg

        p = binascii.hexlify(previousMsg).upper().decode("ascii")
        n = binascii.hexlify(msg).upper().decode("ascii")
        self.logger.error(
            "Diff (%02X/%02X: %02X->%02X): %s",
            frame.msg_type,
            frame.bank,
            frame.src,
            frame.dst,
            self.inline_diff(p, n),
        )

        is_broadcast = frame.dst == 0xFD and frame.flag == 0xA0
        values = self.decode_frame(frame)
        if values is not None:
            previousValues = self.decodedForDiff.get(msgKey)
            self.decodedForDiff[msgKey] = values
            self.logger.error(
                "Values (%02X/%02X: %02X->%02X): %s",
                frame.msg_type,
                frame.bank,
                frame.src,
                frame.dst,
                self._format_decoded_values(previousValues, values),
            )
        elif is_broadcast:
            self.logger.error(
                "Values (%02X/%02X: %02X->%02X): <unsupported> dec=%s",
                frame.msg_type,
                frame.bank,
                frame.src,
                frame.dst,
                list(frame.payload),
            )
        else:
            self.logger.error(
                "Values (%02X/%02X: %02X->%02X): "
                "<non-broadcast> ctrl=0x%02X flag=0x%02X",
                frame.msg_type,
                frame.bank,
                frame.src,
                frame.dst,
                frame.ctrl,
                frame.flag,
            )

    def _format_decoded_values(
        self, previous: dict[str, Any] | None, current: dict[str, Any]
    ) -> str:
        GREEN = "\033[0;32m"
        NORMAL = "\033[0;0m"
        parts = []
        for key, value in current.items():
            if previous is not None and key in previous and previous[key] != value:
                parts.append(f"{key}={GREEN}{{{previous[key]} -> {value}}}{NORMAL}")
            else:
                parts.append(f"{key}={value}")
        return ", ".join(parts)

    def inline_diff(self, a, b):
        """
        http://stackoverflow.com/a/788780
        Unify operations between two compared strings seqm is a difflib.
        SequenceMatcher instance whose a & b are strings
        """
        matcher = difflib.SequenceMatcher(None, a, b)

        def process_tag(tag, i1, i2, j1, j2):
            CSI = "\033["
            BLUE = f"{CSI}1;34m"
            RED = f"{CSI}1;31m"
            GREEN = f"{CSI}0;32m"
            NORMAL = f"{CSI}0;0m"
            if tag == "replace":
                return (
                    GREEN
                    + "{"
                    + str(matcher.a[i1:i2])
                    + " -> "
                    + str(matcher.b[j1:j2])
                    + "}"
                    + NORMAL
                )
            elif tag == "delete":
                return RED + "{- " + str(matcher.a[i1:i2]) + "}" + NORMAL
            elif tag == "equal":
                return str(matcher.a[i1:i2])
            elif tag == "insert":
                return BLUE + "{+ " + str(matcher.b[j1:j2]) + "}" + NORMAL
            else:
                raise RuntimeError("unexpected opcode: %s", tag)

        return "".join(process_tag(*t) for t in matcher.get_opcodes())


if __name__ == "__main__":
    Framework().run(MyApp(), MyConfig())
