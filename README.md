# swegon2mqtt

Parse raw UDP messages from Swegon Casa ventilation system RS-485 bus format and publish values to MQTT broker.

Tested with Swecon Casa W100 model, but should be compatible to all Casa models which use Premium control panel. 

MQTT explorer screenshot:

![plot](./pics/mqtt.png)

## Environament variables

See common environment variables from [pymqttframework](https://github.com/paulianttila/pymqttframework).

| **Variable**                 | **Default** | **Descrition**                                                                                                |
|------------------------------|-------------|---------------------------------------------------------------------------------------------------------------|
| CFG_APP_NAME                 | swegon2mqtt | Name of the app.                                                                                              |
| CFG_UDP_PORT                 | 9999        | UDP port to listen.                                                                                           |
| CFG_ENABLE_CONTROL           | False       | Enable RS-485 bus registration (`0xAA`/`0xA0`) and MQTT write commands (e.g. `setFanSpeed`).                  |
| CFG_UDP_SEND_HOST            |             | Target IP/host for outgoing UDP frames (defaults to source IP of last received UDP packet).                   |
| CFG_UDP_SEND_PORT            | 0           | Target UDP port for outgoing UDP frames (defaults to source port of last received UDP packet).                |
| CFG_MSG_THROTTLE_TIME        | 5           | Message throttle time in seconds. Can be used to limit incoming message parsing.                              |
| CFG_CACHE_TIME               | 300         | Cache time in seconds for Swegon values. During cache time, values are only updeted to MQTT if value changed. |
| CFG_ANALYZER_MODE            | False       | Show diff and decoded values for received messages.                                                           |
| CFG_RECORD_RAW_DATA          | False       | Record raw RS-485 frames to `CFG_RECORD_FILE` (also toggleable via MQTT topic `recordRawData`).               |
| CFG_RECORD_FILE              |             | File path for raw frame recording (e.g. `/data/swegon_raw.log`).                                              |
| CFG_RECORD_CHANGES_ONLY      | False       | Only record frames whose bytes changed compared to the previous frame of the same key.                        |
| CFG_RECORD_MAX_BYTES         | 10485760    | Maximum capture file size in bytes before rotating (default 10 MB).                                           |
| CFG_RECORD_BACKUP_COUNT      | 5           | Number of rotated capture files to keep.                                                                      |


### Example data

Simulate real data by sending raw UDP message from commandline

```bash
echo -en "\xCC\x64\x85\xFD\x0A\x13\x71\x00\xA0\xFD\x09\x15\x09\x0A\x04\xFB\x09\x00\x00\x9B\xA8\x2D\x00\x00\x00\x04\x97" | nc -4u -w1 localhost 9999
echo -en "\xCC\x64\x85\xFD\x0A\x18\x73\x00\xA0\x00\x00\x14\x00\x21\x00\x0A\x00\x00\x01\x00\x00\x02\x02\x01\x01\x00\x00\x00\x00\x07\x01\x49" | nc -4u -w1 localhost 9999
echo -en "\xCC\x64\x85\xFD\x0A\x0B\x21\x01\xA0\x01\x00\x00\x03\x0A\x04\x00\x00\x8C\x17" | nc -4u -w1 localhost 9999

```

```log
[2023-02-25 11:06:16,745] DEBUG in app: Received data (type=<class 'bytes'>): b'CC6485FD0A137100A0FD0915090A04FB0900009BA82D0000000497'
[2023-02-25 11:06:16,747] INFO in app: outdoorTemp = -3
[2023-02-25 11:06:16,748] INFO in app: supplyTemp = 9
[2023-02-25 11:06:16,749] INFO in app: extractTemp = 21
[2023-02-25 11:06:16,749] INFO in app: supplyTempHeated = 9
[2023-02-25 11:06:16,750] INFO in app: t5 = 10
[2023-02-25 11:06:16,752] INFO in app: t6 = 4
[2023-02-25 11:06:16,753] INFO in app: t7 = -5
[2023-02-25 11:06:16,754] INFO in app: exhaustTemp = 9
[2023-02-25 11:06:16,755] INFO in app: co2 = 0
[2023-02-25 11:06:16,758] INFO in app: humidity = 0
[2023-02-25 11:06:16,759] INFO in app: supplyFanSpeed = 1550
[2023-02-25 11:06:16,760] INFO in app: extractFanSpeed = 1680
[2023-02-25 11:06:16,762] INFO in app: efficiency = 45
[2023-02-25 11:06:16,765] INFO in app: calcSupplyEfficiency = 50
[2023-02-25 11:06:16,766] INFO in app: calcExtractEfficiency = 50

[2023-02-25 11:11:29,172] DEBUG in app: Received data (type=<class 'bytes'>): b'CC6485FD0A187300A00000140021000A00000100000202010100000000070149'
[2023-02-25 11:11:29,174] INFO in app: heatingState = False
[2023-02-25 11:11:29,175] INFO in app: coolingState = False
[2023-02-25 11:11:29,176] INFO in app: bybassState = False
[2023-02-25 11:11:29,178] INFO in app: freezeProtectionState = False
[2023-02-25 11:11:29,179] INFO in app: preheatingState = False
[2023-02-25 11:11:29,180] INFO in app: chillingState = False
[2023-02-25 11:11:29,181] INFO in app: preheaterOverheatState = False
[2023-02-25 11:11:29,183] INFO in app: reheatingState = False
[2023-02-25 11:11:29,184] INFO in app: fireplaceFunctionState = False
[2023-02-25 11:11:29,185] INFO in app: underpressureCompensationState = False
[2023-02-25 11:11:29,185] INFO in app: externalBoostState = False
[2023-02-25 11:11:29,189] INFO in app: humidityBoostState = False
[2023-02-25 11:11:29,190] INFO in app: co2BoostState = False
[2023-02-25 11:11:29,190] INFO in app: defrostingState = False
[2023-02-25 11:11:29,192] INFO in app: defrostStarterMode = False
[2023-02-25 11:11:29,193] INFO in app: tfStopState = False
[2023-02-25 11:11:29,195] INFO in app: externalBoostFunctionState = False
[2023-02-25 11:11:29,196] INFO in app: externalFireplaceFunctionState = False
[2023-02-25 11:11:29,197] INFO in app: filterGuardStatus = False
[2023-02-25 11:11:29,197] INFO in app: irFreezeProtectionStatus = False
[2023-02-25 11:11:29,198] INFO in app: emergencyStopState = False
[2023-02-25 11:11:29,198] INFO in app: reheatingFreezingAlarm = False
[2023-02-25 11:11:29,199] INFO in app: reheatingOverheatAlarm = False
[2023-02-25 11:11:29,199] INFO in app: irSensorFailure = False
[2023-02-25 11:11:29,199] INFO in app: supplyFanFailure = False
[2023-02-25 11:11:29,199] INFO in app: extractFanFailure = False
[2023-02-25 11:11:29,200] INFO in app: temperatureDeviationFailure = False
[2023-02-25 11:11:29,200] INFO in app: efficinecyAlarm = False
[2023-02-25 11:11:29,201] INFO in app: filterGuardAlarm = False
[2023-02-25 11:11:29,202] INFO in app: serviceReminder = False
[2023-02-25 11:11:29,202] INFO in app: temperatureFailure = False
[2023-02-25 11:11:29,203] INFO in app: afterheatingSetpointSupplyAirRegulated = 0
[2023-02-25 11:11:29,203] INFO in app: afterheatingSetpointRoomRegulated = 0
[2023-02-25 11:11:29,203] INFO in app: supplyFanVirtualSpeed = 2
[2023-02-25 11:11:29,204] INFO in app: extractFanVirtualSpeed = 2
[2023-02-25 11:11:29,204] INFO in app: unitStatus = 1

[2023-02-25 11:11:50,120] DEBUG in app: Received data (type=<class 'bytes'>): b'CC6485FD0A0B2101A0010000030A0400008C17'
[2023-02-25 11:11:50,121] INFO in app: operatingMode = 1
[2023-02-25 11:11:50,121] INFO in app: unitState = 0
[2023-02-25 11:11:50,122] INFO in app: fanSpeed = 3
 ```

## Example docker-compose.yaml

```yaml
version: "3.5"

services:
  swegon2mqtt:
    container_name: swegon2mqtt
    image: paulianttila/swegon2mqtt:3.0.0
    restart: unless-stopped
    environment:
      - CFG_LOG_LEVEL=DEBUG
      - CFG_MQTT_BROKER_URL=127.0.0.1
      - CFG_MQTT_BROKER_PORT=1883
      - CFG_CACHE_TIME=300
      - CFG_MSG_THROTTLE_TIME=5
      - CFG_ANALYZER_MODE=False
    ports:
      - "9999:9999/udp"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:5000/healthy"]
      interval: 60s
      timeout: 3s
      start_period: 5s
      retries: 3
 ```

## Development

Uses [uv](https://docs.astral.sh/uv/) for dependency management:

```bash
# Install dependencies
uv sync

# Run application
uv run src/app.py

# Send control commands over MQTT (requires CFG_ENABLE_CONTROL=True)
# Topic: <prefix>/setFanSpeed      payload: 1..5
# Topic: <prefix>/setOperatingMode payload: away|home|boost (or 0|1|2)
# Topic: <prefix>/setBoost         payload: minutes 1..240 (or 0|off to cancel)
# Topic: <prefix>/syncClock        payload: true|yes|1|now (syncs to system clock)
# Topic: <prefix>/activateFireplaceFunction payload: on|off (or true|false|1|0)

# Run tests
uv run pytest -v

# Record raw UDP frames standalone (no MQTT broker needed)
uv run src/record.py --port 9999 -o swegon_raw.log --changes-only

# Re-analyze a recorded raw capture file (supports .log, .gz, and messages.txt)
uv run src/reanalyze.py /data/swegon_raw.log --changes-only --summary
uv run src/reanalyze.py /data/swegon_raw.log --unsupported-only --changes-only
uv run src/reanalyze.py /data/swegon_raw.log --type 71 --format json
```

 # Swegon RS-485 Bus and frame format information

RS-485 to Ethernet converters can be used to listening raw data from RS-485 bus and send data as UDP datagrams to swegon2mqtt.

Tested via cheap USR-TCP232-24 RS-485 to Ethernet converter from Jinan USR IOT Technology Limited.

 ## Serial settings

 * Speed: 38400
 * Data bits: 8
 * Parity: none
 * Stop bits: 1


## Frame format

```text
+----+----+------+-----+-----+-----+------+------+------+-----------+-------+
| CC | 64 | CTRL | DST | SRC | LEN | TYPE | BANK | FLAG |  PAYLOAD  | CRC16 |
+----+----+------+-----+-----+-----+------+------+------+-----------+-------+
  0    1     2      3     4     5     6      7      8     9 .. 5+LEN  2 bytes
     |<-------- HEADER ----------->|<------------ LEN ------------->|
     |<---------------------------- CRC16 ------------------------->|
```

| Field | Size | Description |
|-------|------|-------------|
| `CC 64` | 2 B | Frame sync/preamble. `0xCC` is excluded from the CRC; CRC starts at `0x64`. |
| `CTRL` | 1 B | `0x45` = request / write command / heartbeat; `0x85` = broadcast / ACK response. |
| `DST` | 1 B | Destination address: `0x0A` = ventilation unit (master), `0x01` = first slave device (display panel or Modbus gateway), `0xFD` = broadcast. |
| `SRC` | 1 B | Source address (`0x0A` or slave address such as `0x01`). |
| `LEN` | 1 B | Length in bytes of `TYPE + BANK + FLAG + PAYLOAD` (excludes header and 2-byte CRC). |
| `TYPE` | 1 B | Message type ID. Even = write command (`0x01 -> 0x0A`); odd (`even + 1`) = broadcast (`0x0A -> 0xFD`). |
| `BANK` | 1 B | Settings bank / sub-index (`0x00`, `0x01`, `0x02`). Some config blocks (`0x3D`, `0x45`, `0x47`, `0x49`, `0x4D`) are broadcast for both `0x00` and `0x01`. |
| `FLAG` | 1 B | Always `0xA0` in broadcasts. In write commands (`0x01 -> 0x0A`), acts as a **field bitmask** indicating which payload byte(s) are being modified. |
| `PAYLOAD` | `LEN - 3` B | Message-specific data bytes. |
| `CRC16` | 2 B | Big-endian CRC-16/CCITT-FALSE checksum over bytes `1 .. end-2`. |

## Command vs. broadcast pattern

- **Write command (`0x01 -> 0x0A`, `CTRL=0x45`, even `TYPE`)**: The control panel sends the full payload with `FLAG` set to a bitmask of the changed field(s). For example, in `0x20`, `FLAG=0x08` updates byte 3 (fan speed), and `FLAG=0x81` updates byte 0 (operating mode) and byte 7 (boost timer minutes).
- **Command ACK (`0x0A -> 0x01`, `CTRL=0x85`, same even `TYPE`)**: The unit echoes `TYPE`, `BANK`, `FLAG`, and status `0x01` (plus updated value bytes for `0x20`).
- **Broadcast (`0x0A -> 0xFD`, `CTRL=0x85`, odd `TYPE = even + 1`, `FLAG=0xA0`)**: The unit broadcasts current state and configuration to all devices on the bus.

## Bus arbitration & ~750 ms cycle

The ventilation unit (`0x0A`) is the sole RS-485 bus master and runs a strict half-duplex **~750 ms time-slotted cycle** (~125 ms per broadcast slot) using **token polling (`0xA0`)** so slave devices never collide:

```text
t +   0 ms : 0A -> FD  0x73  (broadcast: live status flags & alarms)
t + 125 ms : 0A -> FD  0x71  (broadcast: 1 °C temps, fan RPMs, efficiency)
t + 250 ms : 0A -> FD  0xXX  (broadcast: 1 of ~40 rotating config/info blocks)
t + 375 ms : 0A -> FD  0xAA  (sync/discovery beacon: body 00 00 02 0A)
t + 500 ms : 0A -> 01  0xA0  (token grant to slave 0x01: body 00 00)
  +   1 ms : 01 -> 0A  0x10 / 0x11 poll (or write command 0x20/0x4C/...)
  +   1 ms : 0A -> 01  0x10 / 0x11 response (or command ACK)
t + 750 ms : (cycle repeats)
```

- **Beacon & dynamic address registration (`0xAA`)**: `0A -> FD` broadcasts `00 00 <NEXT_ADDR> 0A` (`0x01` when no slaves are registered, incrementing to `0x02`, etc. as devices join). A joining device claims `<NEXT_ADDR>` by replying `<NEXT_ADDR> -> 0A` with `CTRL=0x85`, `TYPE=0xAA`, `body=00 00 <NEXT_ADDR>`.
- **Token grant & idle release (`0xA0`)**: Right after `0xAA`, `0x0A` grants each registered slave a transmit window via `0A -> <ADDR>` (`CTRL=0x45`, `TYPE=0xA0`, `body=00 00`). The slave either sends a poll/write command or releases the token when idle via `<ADDR> -> 0A` (`CTRL=0x85`, `TYPE=0xA0`, `body=00 00 00`).
- **Modbus gateway polling (`0x10` / `0x11`)**: When the Modbus gateway is registered, it uses every `0xA0` token to alternate between `0x10` (`0.1 °C` temperatures `T1`–`T8`) and `0x11` (`24V`/`5V` supply, DCC temp, fan RPMs, efficiency), or sends a write command (`0x20`, `0x4C`, etc.) when a Modbus register is written.
- **Display panel**: Reads live telemetry and settings passively from the `0A -> FD` broadcast stream. When woken up, it claims `<NEXT_ADDR>` via `0xAA`, sends write commands (`0x20`, `0x4C`, `0x50`, `0x6E`, etc.) on `0xA0` tokens, and replies `0xA0 (00 00 00)` when idle.

## Message types

### Live telemetry & status

| Type | Len | Parsed | Payload layout (`PAYLOAD[i]`) |
|------|-----|--------|-------------------------------|
| `0x10` (`0A->01`) | `0x13` | Yes | Poll response (no `BANK`/`FLAG` header; data starts right after `TYPE`): 8 big-endian signed 16-bit temperatures in `0.1 °C` (`T1`–`T8`, e.g. `0x0024` = `3.6 °C`). |
| `0x11` (`0A->01`) | `0x18` | Yes | Poll response (no `BANK`/`FLAG` header; data starts right after `TYPE`): `[0..1]` 24V supply (`u16 ÷ 10`, V); `[10..11]` 5V supply (`u16 ÷ 100`, V); `[14..15]` DCC temperature (`i16`, °C); `[18]` extract fan RPM ÷ 10; `[19]` supply fan RPM ÷ 10; `[22]` HX efficiency (%). |
| `0x20` / `0x21` | `0x0B` | Yes (`0x21`) | `[0]` operating mode (`0`=Away, `1`=Home, `2`=Boost), `[1]` unit state, `[2]` display mode, `[3]` fan speed (`1`–`5`, low nibble), `[7]` boost timer (minutes: `0x1E`=30, `0x3C`=60, `0x78`=120, `0x00`=continuous). |
| `0x71` | `0x13` | Yes | `[0..7]` signed 8-bit temperatures (°C): `T1` outdoor, `T2` supply, `T3` extract, `T4` supply heated, `T5`, `T6`, `T7`, `T8` exhaust; `[8]` CO2; `[9]` humidity; `[10]` supply fan RPM ÷ 10; `[11]` extract fan RPM ÷ 10; `[12]` efficiency (%). |
| `0x73` | `0x18` | Yes | Bitfields: `[0]` heating/cooling/bypass/freeze/preheat(`0x10`)/chill/preheat-overheat/reheat(`0x80`); `[1]` fireplace/underpressure/boosts/defrost/tf-stop; `[3]` external inputs/filter guard/emergency stop; `[4]` bit 5 (`0x20`) = slave panel connected; `[5]` live boost timer remaining (minutes); `[7..8]` alarms & failures; `[10..11]` afterheating values; `[12..13]` supply/extract virtual fan speeds; `[14]` unit status (`1`=Home, `2`=Boost); `[19]` bit 5 (`0x20`) = timed boost active, bit 6 (`0x40`) = preheating output. |

### Unit info & configuration

| Type | Len | Parsed | Description & observed fields |
|------|-----|--------|-------------------------------|
| `0x23` / `0x25` | `0x08` | Yes | Supply / extract fan speed curve percentages for steps 1–5 (e.g. `32 3A 46 55 64` = 50, 58, 70, 85, 100%). |
| `0x2B` / `0x2D` | `0x07` | No | Auxiliary fan speed percentages (e.g. boost/fireplace levels). |
| `0x2E` / `0x2F` | `0x04` / `0x05` | No | DDC mode (`0x00` = disabled, `0x02` = enabled). |
| `0x30` / `0x31` | `0x08` | Write (`0x30`) | Fireplace function (`0x30`, `BANK=0x00`, `FLAG=0x10`, `[4]`: `0x02`=ON, `0x01`=OFF). |
| `0x32` / `0x33` | `0x0B` | Yes (`0x33`) | Boost configuration (`[1]`: `0x01` = disabled, `0x02` = enabled). |
| `0x34`–`0x37` | `0x0B` | Yes (`0x37`) | Reheating and clock configuration (`0x36` `[2]`: `0x02` = clock enabled, `0x01` = disabled). |
| `0x3D` | `0x0A` | Yes (`bank=0x01`) | Summer cooling parameters: `[1]` setpoint (°C), `[2]` outdoor limit (°C), `[3]` indoor limit (°C). |
| `0x4C` / `0x4D` | `0x0E` | Yes (`0x4D`, `bank=0x01`) | Reheating setpoint and state: `[0..1]` big-endian uint16 ÷ 10 (°C, e.g. `0x00AA` = 17.0 °C); `[2]` `0x03` = enabled, `0x00` = disabled. |
| `0x50` / `0x51` | `0x0B` | Yes (`0x51`) | Service reminder interval (`[0]` in months, e.g. `0x06` = 6 months) and sensor fault mask (`[6]`, `0xFF` = sensors 1–8). |
| `0x54` / `0x55` | `0x07` | Yes (`0x55`) | Unit clock: `[0]` weekday (`0`=Mon .. `6`=Sun), `[1]` hour, `[2]` minute, `[3]` second (all binary integers, e.g. `03 12 0A 0B` = Thu 18:10:11). |
| `0x61`–`0x67` | `0x0A` | No | Weekly schedule slots (4 blocks). |
| `0x6E` / `0x6F` | `0x04` | Yes (`0x6F`) | Weekly clock enable (`0x6F` `[0] > 0`). |
| `0x75` | `0x11` | Yes | Firmware versions: RC = `[1].[2]` (e.g. `01 29` = `1.41`), FST = `[5].[6]` (e.g. `01 45` = `1.69`). |
| `0x78` / `0x79` | `0x09` | Yes (`0x79`) | Preheating configuration: `[3]` signed 8-bit trigger temperature in °C (e.g. `0xF1` = -15 °C). |
| `0x81`, `0x83`, `0x85` | `0x07` | Yes (`0x81`) | Temperature limit/range settings (°C): `0x81` `[0..3]` = supply min/max, room min/max. |
| `0x86` / `0x87` | `0x0B` | Yes (`0x87`) | Service reminder enable (`[1]`: `0x02` = enabled, `0x01` = disabled). |
| `0x97` | `0x18` | Yes | Unit model string: `[0..7]` null-terminated ASCII (e.g. `57 31 30 30 20 45 43 00` = `"W100 EC"`). |
| `0xA3` | `0x09` | Yes | Operating mode fan speed steps: `[0]` Away, `[1]` Home, `[2]` Boost (e.g. `01 03 05`). |

## CRC checksum

- **Algorithm**: CRC-16/CCITT-FALSE (polynomial `0x1021`, initial value `0xFFFF`, no final XOR, MSB-first).
- **Scope**: All bytes from `0x64` (byte 1) through the last payload byte (excluding leading `0xCC` and trailing 2-byte CRC).
- **Example**:
  ```text
  CC { 64 85 FD 0A 0B 21 01 A0 01 00 00 03 0A 04 00 00 } 8C 17
       |<---------------- CRC input ----------------->|  CRC
  ```

Reference calculator: https://www.lammertbies.nl/comm/info/crc-calculation.html
