from pymqttframework import Framework
from pymqttframework import Config
from pymqttframework.callbacks import Callbacks
from pymqttframework.app import TriggerSource

from prometheus_client import Counter

import binascii
import difflib
import logging
import os
import socket
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from typing import Any, Callable
from cacheout import Cache
from crccheck.crc import Crc16CcittFalse

try:
    from src.parsers import decode_frame, unpack_frame
    from src.protocol import (
        AckStatus,
        Addr,
        Ctrl,
        FRAME_SYNC,
        Flag,
        Frame,
        MsgType,
        OperatingMode,
        SYNC_BYTE_1,
        build_claim_address_frame,
        build_set_boost_frame,
        build_set_clock_frame,
        build_set_fan_speed_frame,
        build_set_fireplace_frame,
        build_set_operating_mode_frame,
        build_token_release_frame,
        describe_control_frame,
        format_frame_header,
        format_value,
    )
except ImportError:
    from parsers import decode_frame, unpack_frame
    from protocol import (
        AckStatus,
        Addr,
        Ctrl,
        FRAME_SYNC,
        Flag,
        Frame,
        MsgType,
        OperatingMode,
        SYNC_BYTE_1,
        build_claim_address_frame,
        build_set_boost_frame,
        build_set_clock_frame,
        build_set_fan_speed_frame,
        build_set_fireplace_frame,
        build_set_operating_mode_frame,
        build_token_release_frame,
        describe_control_frame,
        format_frame_header,
        format_value,
    )


TRUTHY_VALUES = {"true", "yes", "1", "on"}
FALSY_VALUES = {"false", "no", "0", "off"}


def parse_bool(value: Any) -> bool | None:
    """Parse common truthy/falsy values into bool, or None if unrecognized."""
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().lower()
    if normalized in TRUTHY_VALUES:
        return True
    if normalized in FALSY_VALUES:
        return False
    return None


def is_truthy(value: Any) -> bool:
    """Return True if value is a recognized truthy value, False otherwise."""
    return parse_bool(value) is True


@dataclass
class PendingCommand:
    name: str
    build_pdu: Callable[[int], bytes]
    expected_msg_type: int
    expected_flag_mask: int
    retries: int = 3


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


class MyConfig(Config):
    def __init__(self):
        super().__init__(self.APP_NAME)

    APP_NAME = "swegon2mqtt"

    # App specific variables

    UDP_PORT = 9999
    UDP_SEND_HOST = ""
    UDP_SEND_PORT = 0
    ENABLE_CONTROL = False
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
        self.udp_socket: socket.socket | None = None
        self.last_udp_addr: tuple[str, int] | None = None
        self.enable_control = is_truthy(self.config.get("ENABLE_CONTROL", False))
        self.udp_send_host = str(self.config.get("UDP_SEND_HOST", "") or "")
        self.udp_send_port = int(self.config.get("UDP_SEND_PORT", 0) or 0)
        self.bus_address: int | None = None
        self.last_token_time: float = 0.0
        self.token_timeout_seconds: float = 5.0
        self._control_lock = threading.Lock()
        self.pending_commands: deque[PendingCommand] = deque()
        self.messageCache = Cache(maxsize=256, ttl=self.config["MSG_THROTTLE_TIME"])
        self.valueCache = Cache(maxsize=256, ttl=self.config["CACHE_TIME"])
        self.messagesForDiff = {}
        self.decodedForDiff: dict[str, dict[str, Any]] = {}
        self.latestValues: dict[str, Any] = {}
        self.analyzer_mode = is_truthy(self.config["ANALYZER_MODE"])
        self.record_raw_data = is_truthy(self.config.get("RECORD_RAW_DATA", False))
        self.record_file = str(self.config.get("RECORD_FILE", "") or "")
        self.record_changes_only = is_truthy(
            self.config.get("RECORD_CHANGES_ONLY", False)
        )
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
        self.subscribe_to_mqtt_topic("setFanSpeed")
        self.subscribe_to_mqtt_topic("setOperatingMode")
        self.subscribe_to_mqtt_topic("setBoost")
        self.subscribe_to_mqtt_topic("syncClock")
        self.subscribe_to_mqtt_topic("activateFireplaceFunction")

    def mqtt_message_received(self, topic: str, message: str) -> None:
        if topic == "analyzerMode":
            self.analyzer_mode = is_truthy(message)
        elif topic == "recordRawData":
            self.record_raw_data = is_truthy(message)
            if self.record_raw_data:
                self._ensure_raw_recorder()
        elif topic == "setFanSpeed":
            self.request_set_fan_speed(message)
        elif topic == "setOperatingMode":
            self.request_set_operating_mode(message)
        elif topic == "setBoost":
            self.request_set_boost(message)
        elif topic == "syncClock":
            if is_truthy(message) or str(message).strip().lower() == "now":
                self.request_sync_clock()
        elif topic == "activateFireplaceFunction":
            self.request_activate_fireplace_function(message)

    def _enqueue_command(self, cmd: PendingCommand) -> None:
        with self._control_lock:
            self.pending_commands.append(cmd)
        self.logger.info("Queued %s", cmd.name)

    def request_set_fan_speed(self, message: str) -> bool:
        if not self.enable_control:
            self.logger.warning(
                "Ignoring setFanSpeed='%s': ENABLE_CONTROL is False", message
            )
            return False
        try:
            speed = int(str(message).strip())
        except ValueError:
            self.logger.warning("Invalid setFanSpeed value: '%s'", message)
            return False
        if not 1 <= speed <= 5:
            self.logger.warning("setFanSpeed out of range (1-5): %d", speed)
            return False

        self._enqueue_command(
            PendingCommand(
                name=f"setFanSpeed={speed}",
                build_pdu=lambda addr, s=speed: build_set_fan_speed_frame(addr, s),
                expected_msg_type=MsgType.SET_MODE_FAN,
                expected_flag_mask=Flag.FAN_SPEED,
            )
        )
        return True

    def request_set_operating_mode(self, message: str) -> bool:
        if not self.enable_control:
            self.logger.warning(
                "Ignoring setOperatingMode='%s': ENABLE_CONTROL is False", message
            )
            return False
        raw = str(message).strip().lower()
        mode_map = {
            "0": OperatingMode.AWAY,
            "away": OperatingMode.AWAY,
            "1": OperatingMode.HOME,
            "home": OperatingMode.HOME,
            "2": OperatingMode.BOOST,
            "boost": OperatingMode.BOOST,
        }
        mode = mode_map.get(raw)
        if mode is None:
            self.logger.warning("Invalid setOperatingMode value: '%s'", message)
            return False

        self._enqueue_command(
            PendingCommand(
                name=f"setOperatingMode={mode.name}",
                build_pdu=lambda addr, m=mode: build_set_operating_mode_frame(
                    addr, m, 0
                ),
                expected_msg_type=MsgType.SET_MODE_FAN,
                expected_flag_mask=0x01,
            )
        )
        return True

    def request_set_boost(self, message: str) -> bool:
        if not self.enable_control:
            self.logger.warning(
                "Ignoring setBoost='%s': ENABLE_CONTROL is False", message
            )
            return False
        if parse_bool(message) is False:
            minutes = 0
        else:
            try:
                minutes = int(str(message).strip())
            except ValueError:
                self.logger.warning("Invalid setBoost value: '%s'", message)
                return False
            if not 0 <= minutes <= 240:
                self.logger.warning("setBoost out of range (0-240 min): %d", minutes)
                return False

        self._enqueue_command(
            PendingCommand(
                name=f"setBoost={minutes}min",
                build_pdu=lambda addr, m=minutes: build_set_boost_frame(addr, m),
                expected_msg_type=MsgType.SET_MODE_FAN,
                expected_flag_mask=0x01,
            )
        )
        return True

    def request_sync_clock(self, dt: datetime | None = None) -> bool:
        if not self.enable_control:
            self.logger.warning("Ignoring syncClock: ENABLE_CONTROL is False")
            return False

        def _build(addr: int) -> bytes:
            target = dt if dt is not None else datetime.now()
            return build_set_clock_frame(
                addr, target.weekday(), target.hour, target.minute, target.second
            )

        self._enqueue_command(
            PendingCommand(
                name="syncClock",
                build_pdu=_build,
                expected_msg_type=MsgType.SET_UNIT_CLOCK,
                expected_flag_mask=0x0F,
            )
        )
        return True

    def request_activate_fireplace_function(self, message: str) -> bool:
        if not self.enable_control:
            self.logger.warning(
                "Ignoring activateFireplaceFunction='%s': ENABLE_CONTROL is False",
                message,
            )
            return False
        enabled = parse_bool(message)
        if enabled is None:
            self.logger.warning(
                "Invalid activateFireplaceFunction value: '%s'", message
            )
            return False

        self._enqueue_command(
            PendingCommand(
                name=f"activateFireplaceFunction={'ON' if enabled else 'OFF'}",
                build_pdu=lambda addr, e=enabled: build_set_fireplace_frame(addr, e),
                expected_msg_type=MsgType.SET_FIREPLACE,
                expected_flag_mask=0x10,
            )
        )
        return True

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
            self.udp_socket = sock
            self.logger.debug("Waiting data from UDP port %d", self.config["UDP_PORT"])

            try:
                while not self.exit:
                    try:
                        data, addr = sock.recvfrom(1024)  # buffer size is 1024 bytes
                        self.last_udp_addr = addr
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
            finally:
                self.udp_socket = None

        self.logger.debug("UDP receiver stopped")

    def _send_udp(self, frame_bytes: bytes) -> bool:
        if self.udp_socket is None:
            return False
        host = self.udp_send_host or (
            self.last_udp_addr[0] if self.last_udp_addr else ""
        )
        port = self.udp_send_port or (
            self.last_udp_addr[1] if self.last_udp_addr else 0
        )
        if not host or not port:
            self.logger.warning("Cannot send UDP frame: no target host/port known")
            return False
        self.udp_socket.sendto(frame_bytes, (host, port))
        self.logger.debug(
            "Sent UDP frame to %s:%d: %s",
            host,
            port,
            binascii.hexlify(frame_bytes).upper().decode("ascii"),
        )
        return True

    def handle_bus_control(self, frame: Frame) -> None:
        if not self.enable_control:
            return

        now = time.monotonic()
        if (
            self.bus_address is not None
            and (now - self.last_token_time) > self.token_timeout_seconds
        ):
            self.logger.warning(
                "Bus address 0x%02X timed out; will re-register on next 0xAA",
                self.bus_address,
            )
            self.bus_address = None

        # 0xAA beacon from unit (0A -> FD): body = 00 00 <NEXT_ADDR> 0A
        if (
            frame.ctrl == Ctrl.REQUEST
            and frame.src == Addr.UNIT
            and frame.dst == Addr.BROADCAST
            and frame.msg_type == MsgType.BEACON
            and len(frame.payload) >= 2
            and frame.payload[1] == Addr.UNIT
        ):
            if self.bus_address is None:
                next_addr = frame.payload[0]
                if 1 <= next_addr <= 0x09:
                    if self._send_udp(build_claim_address_frame(next_addr)):
                        self.bus_address = next_addr
                        self.last_token_time = now
                        self.logger.info(
                            "Claimed Swegon RS-485 bus address 0x%02X", next_addr
                        )
            return

        if (
            self.bus_address is None
            or frame.src != Addr.UNIT
            or frame.dst != self.bus_address
        ):
            return

        # 0xA0 token grant from unit (0A -> <MY_ADDR>)
        if frame.ctrl == Ctrl.REQUEST and frame.msg_type == MsgType.TOKEN_GRANT:
            self.last_token_time = now
            pdu_to_send: bytes | None = None
            with self._control_lock:
                while self.pending_commands:
                    cmd = self.pending_commands[0]
                    if cmd.retries > 0:
                        cmd.retries -= 1
                        pdu_to_send = cmd.build_pdu(self.bus_address)
                        break
                    self.logger.error("Failed command %s: no ACK received", cmd.name)
                    self.pending_commands.popleft()

            if pdu_to_send is not None:
                self._send_udp(pdu_to_send)
            else:
                self._send_udp(build_token_release_frame(self.bus_address))
            return

        # Command ACK from unit (0A -> <MY_ADDR>): payload[0] == AckStatus.OK
        if (
            frame.ctrl == Ctrl.RESPONSE
            and len(frame.payload) >= 1
            and frame.payload[0] == AckStatus.OK
        ):
            matched_cmd: PendingCommand | None = None
            with self._control_lock:
                if (
                    self.pending_commands
                    and self.pending_commands[0].expected_msg_type == frame.msg_type
                    and (frame.flag & self.pending_commands[0].expected_flag_mask) != 0
                ):
                    matched_cmd = self.pending_commands.popleft()

            if frame.msg_type == MsgType.SET_MODE_FAN and len(frame.payload) >= 3:
                confirmed_mode = frame.payload[1]
                confirmed_speed = frame.payload[2] & 0x0F
                if matched_cmd is not None:
                    self.logger.info(
                        "Confirmed %s (mode=%d, fanSpeed=%d)",
                        matched_cmd.name,
                        confirmed_mode,
                        confirmed_speed,
                    )
                self.latestValues["operatingMode"] = confirmed_mode
                self.latestValues["fanSpeed"] = confirmed_speed
                self.publish_value("operatingMode", confirmed_mode)
                self.publish_value("fanSpeed", confirmed_speed)
            elif matched_cmd is not None:
                self.logger.info("Confirmed %s", matched_cmd.name)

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

    def parse_message(self, msg):
        frame = unpack_frame(msg)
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

        if not frame.is_broadcast and not frame.is_poll_response:
            self.logger.debug(
                "Skipping non-broadcast message: dst=%02X, flag=%02X",
                frame.dst,
                frame.flag,
            )
            return

        msgKey = frame.key
        previousMsg = self.messageCache.get(msgKey, None)

        if previousMsg is None:
            values = decode_frame(frame)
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

    def handle_data(self, data):
        self.logger.debug(
            "Received data (type=%s): %s", type(data), binascii.hexlify(data).upper()
        )
        d = bytearray(data)

        # UDP message might contain multiple short messages

        elements = d.split(FRAME_SYNC)
        for msg in elements:
            if len(msg):
                self.handle_message(bytearray(FRAME_SYNC) + msg)

    def handle_message(self, data):
        if self.record_raw_data and self.raw_recorder is not None:
            frame_key = None
            if len(data) > 10 and data[0] == SYNC_BYTE_1:
                frame = unpack_frame(data[1 : len(data) - 2])
                if frame is not None:
                    frame_key = frame.key
            self.raw_recorder.record(data, frame_key)

        if len(data) > 10 and data[0] == SYNC_BYTE_1:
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
                if self.enable_control:
                    frame = unpack_frame(msg)
                    if frame is not None:
                        self.handle_bus_control(frame)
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
        frame = unpack_frame(msg)
        if frame is None:
            return

        msgKey = frame.key

        previousMsg = self.messagesForDiff.get(msgKey, bytearray())
        self.messagesForDiff[msgKey] = msg

        p = binascii.hexlify(previousMsg).upper().decode("ascii")
        n = binascii.hexlify(msg).upper().decode("ascii")
        header = format_frame_header(frame)
        self.logger.error("Diff (%s): %s", header, self.inline_diff(p, n))

        values = decode_frame(frame)
        if values is not None:
            previousValues = self.decodedForDiff.get(msgKey)
            self.decodedForDiff[msgKey] = values
            self.logger.error(
                "Values (%s): %s",
                header,
                self._format_decoded_values(previousValues, values),
            )
        elif frame.is_broadcast:
            self.logger.error(
                "Values (%s): <unsupported> dec=%s",
                header,
                list(frame.payload),
            )
        else:
            self.logger.error(
                "Values (%s): %s",
                header,
                describe_control_frame(frame),
            )

    def _format_decoded_values(
        self, previous: dict[str, Any] | None, current: dict[str, Any]
    ) -> str:
        GREEN = "\033[0;32m"
        NORMAL = "\033[0;0m"
        parts = []
        for key, value in current.items():
            curr_str = format_value(key, value)
            if previous is not None and key in previous and previous[key] != value:
                prev_str = format_value(key, previous[key])
                parts.append(f"{key}={GREEN}{{{prev_str} -> {curr_str}}}{NORMAL}")
            else:
                parts.append(f"{key}={curr_str}")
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
