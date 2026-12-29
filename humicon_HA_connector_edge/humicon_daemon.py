import socket
import struct
import time
import json
import logging
import threading
import paho.mqtt.client as mqtt
import os

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', handlers=[logging.StreamHandler()])

OPTIONS_FILE = "/data/options.json"
options = {}
if os.path.exists(OPTIONS_FILE):
    try:
        with open(OPTIONS_FILE, "r") as f:
            options = json.load(f)
    except Exception as e:
        logging.error(f"Failed to read options.json: {e}")

# MQTT & EW11 Configuration from options.json
MQTT_BROKER = options.get("mqtt_host", "core-mosquitto")
MQTT_PORT = options.get("mqtt_port", 1883)
MQTT_USER = options.get("mqtt_user", "mqtt")
MQTT_PASS = options.get("mqtt_password", "")

EW11_IP = options.get("ew11_host", "")
EW11_PORT = options.get("ew11_port", 8899)
LANGUAGE = options.get("language", "ko")

TRANSLATIONS = {
    "스마트": "Smart", "제습 자동": "Dehumidify Auto", "제습 수동": "Dehumidify Manual",
    "환기 자동": "Ventilate Auto", "환기 수동": "Ventilate Manual", "바이패스": "Bypass",
    "청정 자동": "Purify Auto", "청정 수동": "Purify Manual", "꺼짐": "Off",
    "자동": "Auto", "약풍": "Low", "중풍": "Medium", "강풍": "High",
    "에코": "Eco", "쾌적": "Comfort", "건조": "Dry",
    "휴미컨 통합 제어기": "Humicon Controller",
    "휴미컨 실내 온도": "Indoor Temp", "휴미컨 실내 습도": "Indoor Humidity",
    "휴미컨 외부 온도": "Outdoor Temp", "휴미컨 외부 습도": "Outdoor Humidity",
    "휴미컨 실내 CO2": "Indoor CO2", "휴미컨 실내 미세먼지(PM10)": "Indoor PM10",
    "휴미컨 실내 초미세먼지(PM2.5)": "Indoor PM2.5",
    "휴미컨 실내 극초미세먼지(PM1.0)": "Indoor PM1.0",
    "휴미컨 실내 VOC 지수": "Indoor VOC Index",
    "휴미컨 냉매 동관 온도": "Refrigerant Pipe Temp",
    "휴미컨 급기팬(SA) 출력": "SA Fan Output",
    "휴미컨 배기팬(EA) 출력": "EA Fan Output",
    "휴미컨 로터 상태": "Rotor State",
    "정지": "Stopped", "저속(제습)": "Low (Dehumidify)", "고속(열교환)": "High (Heat Exchange)",
    "휴미컨 건조운전": "Dry-Out Mode",
    "휴미컨 컴프레서": "Compressor",
    "휴미컨 이상/알람 감지": "Alarm Detected",
    "휴미컨 알람/에러 상세": "Alarm Detail",
    "정상": "Normal",
    "휴미컨 누적시간 후보(R0)": "Runtime Candidate (R0)",
    "휴미컨 필터수명 후보(R61)": "Filter Life Candidate (R61)",
    "휴미컨 필터사용 후보(R98)": "Filter Usage Candidate (R98)",
    "휴미컨 작동 모드": "Humicon Operation Mode", "휴미컨 RC 잠금": "Humicon RC Lock",
    "휴미컨 목표 습도": "Humicon Target Humidity", "휴미컨 풍량": "Humicon Fan Speed",
    "대기 중": "Standby"
}
REVERSE_T = {v: k for k, v in TRANSLATIONS.items()}

def t(text):
    return TRANSLATIONS.get(text, text) if LANGUAGE == "en" else text

def from_t(text):
    return REVERSE_T.get(text, text)


if not EW11_IP:
    logging.error("CRITICAL: ew11_host is not configured! Please configure the Add-on in Home Assistant.")
    import sys
    sys.exit(1)

MODE_MAP = {
    1: "스마트", 2: "제습 자동", 3: "제습 수동",
    4: "환기 자동", 5: "환기 수동", 6: "바이패스",
    7: "청정 자동", 8: "청정 수동"
}
REV_MODE_MAP = {v: k for k, v in MODE_MAP.items()}

ROTOR_MAP = {
    0: "정지",
    1: "저속(제습)",
    2: "고속(열교환)",
}

# Monitored Input Register addresses that stay 0 during normal operation
# (candidates for E1-1 ~ E12 error/alarm flags)
ALARM_MONITOR_ADDRS = {2, 11, 12} | set(range(23, 60))

# Unique byte_count -> start_addr fallback mapping for our chunked 0x04 polls
INPUT_CHUNK_START_BY_BC = {
    44: 0,   # count=22 -> Addr 0..21
    42: 60,  # count=21 -> Addr 60..80
    32: 84,  # count=16 -> Addr 84..99
    38: 23,  # count=19 -> Addr 23..41
    36: 42,  # count=18 -> Addr 42..59
}

last_state = {}
alarm_regs = {}
socket_lock = threading.Lock()
req_lock = threading.Lock()
sock = None

last_req_03 = (0, 16, 0.0)
last_req_04 = (0, 22, 0.0)


def crc16(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1
    return crc


def connect_ew11(mqtt_client):
    global sock
    while True:
        try:
            logging.info(f"Connecting to EW11 at {EW11_IP}:{EW11_PORT}...")
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(5.0)
            s.connect((EW11_IP, EW11_PORT))
            s.settimeout(None)  # Blocking mode for sniffing
            with socket_lock:
                sock = s
            logging.info("Connected to EW11 Raw Socket!")
            if mqtt_client:
                mqtt_client.publish("humicon/state/availability", "online", retain=True)
            return
        except Exception as e:
            logging.error(f"EW11 connection failed: {e}. Retrying in 5s...")
            time.sleep(5)


last_write_time = 0


def send_modbus_write(address: int, value: int):
    global sock, last_write_time
    frame = struct.pack(">BBHH", 1, 6, address, value)
    crc = crc16(frame)
    frame += struct.pack("<H", crc)

    with socket_lock:
        if sock:
            try:
                sock.sendall(frame)
                last_write_time = time.time()
                logging.info(f"Sent Write: Addr {address}, Val {value} | {frame.hex()}")
                time.sleep(0.3)  # Prevent RS485 back-to-back write collision
            except Exception as e:
                logging.error(f"Failed to send modbus write: {e}")


def parse_int16(val: int) -> int:
    return val if val <= 32767 else val - 65536


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        logging.info("Connected to MQTT Broker!")
        client.subscribe("humicon/cmd/#")
        setup_discovery(client)
    else:
        logging.error(f"Failed to connect, return code {reason_code}")


def on_message(client, userdata, msg):
    try:
        topic = msg.topic
        payload = msg.payload

        if topic == "humicon/cmd/power":
            val = 1 if payload == b"ON" else 0
            send_modbus_write(1, val)
            client.publish("humicon/state/power", "ON" if val == 1 else "OFF", retain=True)
            last_state["power"] = "ON" if val == 1 else "OFF"

        elif topic == "humicon/cmd/mode":
            raw_mode = payload.decode('utf-8') if isinstance(payload, bytes) else payload
            mode = from_t(raw_mode) if LANGUAGE == "en" else raw_mode
            if mode == "꺼짐":
                send_modbus_write(1, 0)
                client.publish("humicon/state/power", "OFF", retain=True)
                last_state["power"] = "OFF"
            else:
                send_modbus_write(1, 1)  # Ensure power is ON when selecting a mode
                time.sleep(0.3)
                for k, v in MODE_MAP.items():
                    if v == mode:
                        send_modbus_write(2, k)
                        break
                client.publish("humicon/state/power", "ON", retain=True)
                last_state["power"] = "ON"
            client.publish("humicon/state/mode", t(mode), retain=True)
            last_state["mode"] = mode

        elif topic == "humicon/cmd/fan":
            pct = int(float(payload))
            if pct == 0: val = 0
            elif pct == 1: val = 1
            elif pct == 2: val = 2
            elif pct == 3: val = 3
            elif pct <= 35: val = 1
            elif pct <= 70: val = 2
            else: val = 3
            send_modbus_write(5, val)
            if val == 1: pct_str = "1"
            elif val == 2: pct_str = "2"
            elif val == 3: pct_str = "3"
            else: pct_str = "0"
            client.publish("humicon/state/fan_percentage", pct_str, retain=True)
            last_state["fan_percentage"] = pct_str

        elif topic == "humicon/cmd/fan_speed":
            raw_text = payload.decode('utf-8') if isinstance(payload, bytes) else payload
            text = from_t(raw_text) if LANGUAGE == "en" else raw_text
            if text == "꺼짐": val = 0
            elif text == "자동": val = 4
            elif text == "약풍": val = 1
            elif text == "중풍": val = 2
            elif text == "강풍": val = 3
            else: val = 1
            send_modbus_write(5, val)
            client.publish("humicon/state/fan_speed_text", t(text), retain=True)
            last_state["fan_speed_text"] = t(text)

        elif topic == "humicon/cmd/target_humidity":
            raw_payload_str = payload.decode('utf-8') if isinstance(payload, bytes) else payload
            payload_str = from_t(raw_payload_str) if LANGUAGE == "en" else raw_payload_str
            if payload_str == "에코":
                send_modbus_write(3, 0)
            elif payload_str == "쾌적":
                send_modbus_write(3, 1)
            elif payload_str == "건조":
                send_modbus_write(3, 2)
            else:
                pct = int(payload_str.replace('%', ''))
                send_modbus_write(3, 3)  # Set mode to Custom
                time.sleep(0.3)
                send_modbus_write(4, pct)  # Set custom percentage
            client.publish("humicon/state/target_humidity", t(payload_str), retain=True)
            last_state["target_humidity"] = t(payload_str)

        elif topic == "humicon/cmd/rc_lock":
            val = 1 if payload == b"ON" else 0
            send_modbus_write(14, val)
            client.publish("humicon/state/rc_lock", "ON" if val == 1 else "OFF", retain=True)
            last_state["rc_lock"] = "ON" if val == 1 else "OFF"
    except Exception as e:
        import traceback
        logging.error(f"Error handling message {msg.topic}: {msg.payload}")
        logging.error(traceback.format_exc())


def setup_discovery(client):
    device_info = {
        "identifiers": ["humicon_main"],
        "name": "Humicon",
        "manufacturer": "Humicon",
        "model": "Smart Cooler",
    }

    fan_config = {
        "name": t("휴미컨 통합 제어기"),
        "unique_id": "humicon_unified_fan_mqtt",
        "command_topic": "humicon/cmd/power",
        "state_topic": "humicon/state/power",
        "preset_mode_command_topic": "humicon/cmd/mode",
        "preset_mode_state_topic": "humicon/state/mode",
        "preset_modes": [t("꺼짐")] + [t(m) for m in MODE_MAP.values()],
        "percentage_command_topic": "humicon/cmd/fan",
        "percentage_state_topic": "humicon/state/fan_percentage",
        "speed_range_min": 1,
        "speed_range_max": 3,
        "availability_topic": "humicon/state/availability",
        "device": device_info
    }
    client.publish("homeassistant/fan/humicon/unified_fan/config", json.dumps(fan_config), retain=True)

    # Existing core sensors (preserve exact config keys)
    sensors = [
        ("ra_temp", "휴미컨 실내 온도", "temperature", "°C"),
        ("ra_humidity", "휴미컨 실내 습도", "humidity", "%"),
        ("oa_temp", "휴미컨 외부 온도", "temperature", "°C"),
        ("oa_humidity", "휴미컨 외부 습도", "humidity", "%"),
        ("co2", "휴미컨 실내 CO2", "carbon_dioxide", "ppm"),
        ("pm10", "휴미컨 실내 미세먼지(PM10)", "pm10", "µg/m³"),
        ("pm25", "휴미컨 실내 초미세먼지(PM2.5)", "pm25", "µg/m³"),
    ]
    for sid, name, dev_cls, unit in sensors:
        conf = {
            "name": t(name),
            "unique_id": f"humicon_{sid}_mqtt",
            "state_topic": f"humicon/state/{sid}",
            "availability_topic": "humicon/state/availability",
            "device": device_info
        }
        if dev_cls: conf["device_class"] = dev_cls
        if unit: conf["unit_of_measurement"] = unit
        client.publish(f"homeassistant/sensor/humicon/{sid}/config", json.dumps(conf), retain=True)

    # New extended sensors (Item 1 & Item 3)
    extended_sensors = [
        ("pm1", "휴미컨 실내 극초미세먼지(PM1.0)", "pm1", "µg/m³", "measurement", None, None),
        ("voc_index", "휴미컨 실내 VOC 지수", None, None, "measurement", "mdi:air-filter", None),
        ("pipe_temp", "휴미컨 냉매 동관 온도", "temperature", "°C", "measurement", None, None),
        ("sa_fan_speed", "휴미컨 급기팬(SA) 출력", None, "%", "measurement", "mdi:fan", None),
        ("ea_fan_speed", "휴미컨 배기팬(EA) 출력", None, "%", "measurement", "mdi:fan-chevron-up", None),
        ("rotor_state", "휴미컨 로터 상태", None, None, None, "mdi:rotate-right", None),
        ("reg0_runtime", "휴미컨 누적시간 후보(R0)", None, None, "measurement", "mdi:counter", "diagnostic"),
        ("reg61_filter_pct", "휴미컨 필터수명 후보(R61)", None, None, "measurement", "mdi:air-filter", "diagnostic"),
        ("reg98_filter_usage", "휴미컨 필터사용 후보(R98)", None, None, "measurement", "mdi:timer-sand", "diagnostic"),
    ]
    for sid, name, dev_cls, unit, state_cls, icon, ent_cat in extended_sensors:
        conf = {
            "name": t(name),
            "unique_id": f"humicon_{sid}_mqtt",
            "state_topic": f"humicon/state/{sid}",
            "availability_topic": "humicon/state/availability",
            "device": device_info
        }
        if dev_cls: conf["device_class"] = dev_cls
        if unit: conf["unit_of_measurement"] = unit
        if state_cls: conf["state_class"] = state_cls
        if icon: conf["icon"] = icon
        if ent_cat: conf["entity_category"] = ent_cat
        client.publish(f"homeassistant/sensor/humicon/{sid}/config", json.dumps(conf), retain=True)

    # Alarm detail sensor with JSON attributes (Item 3)
    alarm_detail_conf = {
        "name": t("휴미컨 알람/에러 상세"),
        "unique_id": "humicon_alarm_detail_mqtt",
        "state_topic": "humicon/state/alarm_detail",
        "json_attributes_topic": "humicon/state/alarm_attrs",
        "icon": "mdi:alert-circle-outline",
        "entity_category": "diagnostic",
        "availability_topic": "humicon/state/availability",
        "device": device_info
    }
    client.publish("homeassistant/sensor/humicon/alarm_detail/config", json.dumps(alarm_detail_conf), retain=True)

    # New binary sensors (Item 1 & Item 3)
    binary_sensors = [
        ("dry_out", "휴미컨 건조운전", "running", "mdi:hair-dryer", None),
        ("compressor", "휴미컨 컴프레서", "running", "mdi:engine", None),
        ("alarm_detected", "휴미컨 이상/알람 감지", "problem", "mdi:alert", "diagnostic"),
    ]
    for bsid, name, dev_cls, icon, ent_cat in binary_sensors:
        conf = {
            "name": t(name),
            "unique_id": f"humicon_{bsid}_mqtt",
            "state_topic": f"humicon/state/{bsid}",
            "payload_on": "ON",
            "payload_off": "OFF",
            "availability_topic": "humicon/state/availability",
            "device": device_info
        }
        if dev_cls: conf["device_class"] = dev_cls
        if icon: conf["icon"] = icon
        if ent_cat: conf["entity_category"] = ent_cat
        client.publish(f"homeassistant/binary_sensor/humicon/{bsid}/config", json.dumps(conf), retain=True)

    mode_sensor_conf = {
        "name": t("휴미컨 작동 모드"),
        "unique_id": "humicon_mode_sensor_mqtt",
        "state_topic": "humicon/state/mode",
        "icon": "mdi:refresh-auto",
        "availability_topic": "humicon/state/availability",
        "device": device_info
    }
    client.publish("homeassistant/sensor/humicon/mode/config", json.dumps(mode_sensor_conf), retain=True)

    rc_lock_conf = {
        "name": t("휴미컨 RC 잠금"),
        "unique_id": "humicon_rc_lock_mqtt",
        "command_topic": "humicon/cmd/rc_lock",
        "state_topic": "humicon/state/rc_lock",
        "availability_topic": "humicon/state/availability",
        "device": device_info
    }
    client.publish("homeassistant/switch/humicon/rc_lock/config", json.dumps(rc_lock_conf), retain=True)

    # Target Humidity
    target_hum_conf = {
        "name": t("휴미컨 목표 습도"),
        "unique_id": "humicon_target_humidity_mqtt",
        "command_topic": "humicon/cmd/target_humidity",
        "state_topic": "humicon/state/target_humidity",
        "options": [t("에코"), t("쾌적"), t("건조")] + [f"{i}%" for i in range(30, 65, 5)],
        "icon": "mdi:water-percent",
        "availability_topic": "humicon/state/availability",
        "device": device_info
    }
    client.publish("homeassistant/select/humicon/target_humidity/config", json.dumps(target_hum_conf), retain=True)

    fan_speed_conf = {
        "name": t("휴미컨 풍량"),
        "unique_id": "humicon_fan_speed_mqtt",
        "command_topic": "humicon/cmd/fan_speed",
        "state_topic": "humicon/state/fan_speed_text",
        "options": [t(o) for o in ["꺼짐", "자동", "약풍", "중풍", "강풍"]],
        "icon": "mdi:fan",
        "availability_topic": "humicon/state/availability",
        "device": device_info
    }
    client.publish("homeassistant/select/humicon/fan_speed/config", json.dumps(fan_speed_conf), retain=True)

    # Clear the old number entity if it exists
    client.publish("homeassistant/number/humicon/target_humidity/config", "", retain=True)


def publish_if_changed(client, key, value):
    if last_state.get(key) != value:
        client.publish(f"humicon/state/{key}", str(value), retain=True)
        last_state[key] = value


def process_frame_03(client, start_addr, byte_count, data_bytes):
    if byte_count % 2 != 0:
        return
    regs = struct.unpack(f'>{byte_count//2}H', data_bytes)

    reg_map = {}
    for idx, val in enumerate(regs):
        reg_map[start_addr + idx] = val

    # Fixed RC Lock read address: Holding Register 14 (0x0E)
    if 14 in reg_map:
        publish_if_changed(client, "rc_lock", "ON" if reg_map[14] == 1 else "OFF")


def process_frame_04(client, start_addr, byte_count, data_bytes):
    if byte_count % 2 != 0:
        return
    regs = struct.unpack(f'>{byte_count//2}H', data_bytes)

    reg_map = {}
    for idx, val in enumerate(regs):
        reg_map[start_addr + idx] = val

    current_state = {}

    # Core Power, Mode, Fan Speed from 0x04 Input Registers (0..21)
    if 0 in reg_map:
        current_state["reg0_runtime"] = reg_map[0]

    if 3 in reg_map:
        is_on = (reg_map[3] == 1)
        current_state["power"] = "ON" if is_on else "OFF"

    if 4 in reg_map:
        if current_state.get("power", last_state.get("power")) == "OFF":
            current_state["mode"] = "꺼짐"
        else:
            current_state["mode"] = MODE_MAP.get(reg_map[4], "스마트")

    if 8 in reg_map:
        fan_speed = reg_map[8]
        if fan_speed == 1: current_state["fan_percentage"] = "1"
        elif fan_speed == 2: current_state["fan_percentage"] = "2"
        elif fan_speed == 3: current_state["fan_percentage"] = "3"
        else: current_state["fan_percentage"] = "0"

        if fan_speed == 0: current_state["fan_speed_text"] = "꺼짐"
        elif fan_speed == 4: current_state["fan_speed_text"] = "자동"
        elif fan_speed == 1: current_state["fan_speed_text"] = "약풍"
        elif fan_speed == 2: current_state["fan_speed_text"] = "중풍"
        elif fan_speed == 3: current_state["fan_speed_text"] = "강풍"
        else: current_state["fan_speed_text"] = "약풍"

    if 6 in reg_map and 7 in reg_map:
        hum_mode = reg_map[6]
        hum_val = reg_map[7]
        if hum_mode == 0: target_humidity = "에코"
        elif hum_mode == 1: target_humidity = "쾌적"
        elif hum_mode == 2: target_humidity = "건조"
        else: target_humidity = f"{hum_val}%"
        current_state["target_humidity"] = target_humidity

    if 13 in reg_map: current_state["ra_temp"] = parse_int16(reg_map[13])
    if 14 in reg_map: current_state["ra_humidity"] = reg_map[14]
    if 15 in reg_map: current_state["voc_index"] = reg_map[15]
    if 16 in reg_map: current_state["co2"] = reg_map[16]
    if 17 in reg_map: current_state["pm10"] = reg_map[17]
    if 18 in reg_map: current_state["pm25"] = reg_map[18]
    if 19 in reg_map: current_state["pm1"] = reg_map[19]
    if 20 in reg_map: current_state["oa_temp"] = parse_int16(reg_map[20])
    if 21 in reg_map: current_state["oa_humidity"] = reg_map[21]

    # Extended Hardware / Dry-out / Filter Candidate Registers (60..99)
    if 60 in reg_map: current_state["pipe_temp"] = parse_int16(reg_map[60])
    if 61 in reg_map: current_state["reg61_filter_pct"] = reg_map[61]
    if 64 in reg_map: current_state["sa_fan_speed"] = reg_map[64]
    if 65 in reg_map: current_state["ea_fan_speed"] = reg_map[65]
    if 69 in reg_map: current_state["dry_out"] = "ON" if reg_map[69] != 0 else "OFF"
    if 89 in reg_map:
        rotor_val = reg_map[89]
        rotor_label = ROTOR_MAP.get(rotor_val, f"코드({rotor_val})")
        current_state["rotor_state"] = t(rotor_label)
    if 90 in reg_map: current_state["compressor"] = "ON" if reg_map[90] != 0 else "OFF"
    if 98 in reg_map: current_state["reg98_filter_usage"] = reg_map[98]

    for k, v in current_state.items():
        publish_if_changed(client, k, v)

    # Alarm / Error register monitoring (Addr 2, 11..12, 23..59)
    alarm_updated = False
    for addr, val in reg_map.items():
        if addr in ALARM_MONITOR_ADDRS:
            if alarm_regs.get(addr) != val:
                alarm_regs[addr] = val
                alarm_updated = True
            elif addr not in alarm_regs:
                alarm_regs[addr] = val
                alarm_updated = True

    if alarm_updated or ("alarm_detected" not in last_state and alarm_regs):
        active_alarms = {a: v for a, v in sorted(alarm_regs.items()) if v != 0}
        alarm_on = "ON" if active_alarms else "OFF"
        if active_alarms:
            detail_str = ", ".join(f"R{a}={v}" for a, v in active_alarms.items())[:250]
            if last_state.get("alarm_detail") != detail_str:
                logging.warning(f"Humicon alarm/error register active: {detail_str}")
        else:
            detail_str = t("정상")

        attrs_json = json.dumps({
            "active_count": len(active_alarms),
            "active_registers": {f"R{a}": v for a, v in active_alarms.items()},
            "monitored_registers": len(alarm_regs),
        })
        publish_if_changed(client, "alarm_detected", alarm_on)
        publish_if_changed(client, "alarm_detail", detail_str)
        publish_if_changed(client, "alarm_attrs", attrs_json)


def process_frame_06(client, reg_addr, reg_val):
    logging.info(f"Sniffed Write (0x06): Address {reg_addr}, Value {reg_val}")

    if reg_addr == 1:
        power = "ON" if reg_val == 1 else "OFF"
        if last_state.get("power") != power:
            client.publish("humicon/state/power", power, retain=True)
            last_state["power"] = power
            if power == "OFF":
                client.publish("humicon/state/mode", t("꺼짐"), retain=True)
                last_state["mode"] = "꺼짐"
    elif reg_addr == 2:
        mode = MODE_MAP.get(reg_val, "스마트")
        if last_state.get("power") == "ON" and last_state.get("mode") != mode:
            client.publish("humicon/state/mode", t(mode), retain=True)
            last_state["mode"] = mode
    elif reg_addr == 5:
        if reg_val == 1: pct_str = "1"; text = "약풍"
        elif reg_val == 2: pct_str = "2"; text = "중풍"
        elif reg_val == 3: pct_str = "3"; text = "강풍"
        elif reg_val == 4: pct_str = "0"; text = "자동"
        else: pct_str = "0"; text = "꺼짐"

        publish_if_changed(client, "fan_percentage", pct_str)
        publish_if_changed(client, "fan_speed_text", text)
    elif reg_addr == 3:
        mode = "에코"
        if reg_val == 0: mode = "에코"
        elif reg_val == 1: mode = "쾌적"
        elif reg_val == 2: mode = "건조"
        elif reg_val == 3: return  # wait for address 4
        publish_if_changed(client, "target_humidity", mode)
    elif reg_addr == 4:
        mode = f"{reg_val}%"
        publish_if_changed(client, "target_humidity", mode)
    elif reg_addr == 14:
        publish_if_changed(client, "rc_lock", "ON" if reg_val == 1 else "OFF")


def resolve_response_start_addr(func_code: int, byte_count: int):
    now = time.time()
    with req_lock:
        req = last_req_03 if func_code == 3 else last_req_04
    start_addr, count, ts = req
    if byte_count == count * 2 and (now - ts) < 5.0:
        return start_addr
    if func_code == 4:
        return INPUT_CHUNK_START_BY_BC.get(byte_count)
    if func_code == 3 and byte_count in (12, 32):
        return 0
    return None


def sniffer_loop(mqtt_client):
    global sock, last_req_03, last_req_04
    buffer = bytearray()

    while True:
        if sock is None:
            time.sleep(1)
            continue

        try:
            chunk = sock.recv(1024)
            if not chunk:
                raise ConnectionError("Socket closed by remote")
            buffer.extend(chunk)

            i = 0
            while i < len(buffer) - 4:
                # Exception Response Frame (5 bytes): [01] [83/84/86/90] [exc] [CRC2]
                if buffer[i] == 1 and buffer[i+1] in (0x81, 0x82, 0x83, 0x84, 0x86, 0x90):
                    frame = buffer[i:i+5]
                    if crc16(frame[:-2]) == (frame[-2] | (frame[-1] << 8)):
                        logging.warning(f"Modbus Exception: FC=0x{frame[1]:02x}, Code={frame[2]}")
                        i += 5
                        continue

                # 0x06 Frame: [01] [06]
                if buffer[i:i+2] == b'\x01\x06':
                    frame_len = 8
                    if len(buffer) >= i + frame_len:
                        frame = buffer[i:i+frame_len]
                        crc_calc = crc16(frame[:-2])
                        crc_recv = frame[-2] | (frame[-1] << 8)
                        if crc_calc == crc_recv:
                            reg_addr, reg_val = struct.unpack(">HH", frame[2:6])
                            process_frame_06(mqtt_client, reg_addr, reg_val)
                            i += frame_len
                            continue
                    else:
                        break

                # 0x10 Frame (Write Multiple) from Roomcon
                elif buffer[i:i+2] == b'\x01\x10':
                    if len(buffer) >= i + 7:
                        byte_count = buffer[i+6]
                        frame_len = 7 + byte_count + 2
                        if len(buffer) >= i + frame_len:
                            frame = buffer[i:i+frame_len]
                            crc_calc = crc16(frame[:-2])
                            crc_recv = frame[-2] | (frame[-1] << 8)
                            if crc_calc == crc_recv:
                                start_addr, count = struct.unpack(">HH", frame[2:6])
                                logging.info(f"Sniffed Write Multiple (0x10): Start Addr {start_addr}, Count {count}")
                                process_frame_03(mqtt_client, start_addr, byte_count, frame[7:-2])
                                i += frame_len
                                continue
                        else:
                            break
                    else:
                        break

                # 0x03 or 0x04 Frame (Request or Response)
                elif buffer[i:i+2] in [b'\x01\x03', b'\x01\x04']:
                    func_code = buffer[i+1]

                    # Check if it's a Request (8 bytes)
                    if len(buffer) >= i + 8:
                        frame_req = buffer[i:i+8]
                        if crc16(frame_req[:-2]) == (frame_req[-2] | (frame_req[-1] << 8)):
                            start_addr, count = struct.unpack(">HH", frame_req[2:6])
                            with req_lock:
                                if func_code == 3:
                                    last_req_03 = (start_addr, count, time.time())
                                else:
                                    last_req_04 = (start_addr, count, time.time())
                            i += 8
                            continue

                    # Check if it's a Response (3 + ByteCount + 2)
                    if len(buffer) >= i + 3:
                        byte_count = buffer[i+2]
                        frame_len = 3 + byte_count + 2
                        if len(buffer) >= i + frame_len:
                            frame_res = buffer[i:i+frame_len]
                            crc_calc = crc16(frame_res[:-2])
                            crc_recv = frame_res[-2] | (frame_res[-1] << 8)
                            if crc_calc == crc_recv:
                                start_addr = resolve_response_start_addr(func_code, byte_count)
                                if start_addr is not None:
                                    if func_code == 3:
                                        process_frame_03(mqtt_client, start_addr, byte_count, frame_res[3:-2])
                                    elif func_code == 4:
                                        process_frame_04(mqtt_client, start_addr, byte_count, frame_res[3:-2])
                                i += frame_len
                                continue
                        else:
                            break
                    else:
                        break

                # No match or CRC failed, advance 1 byte
                i += 1

            if i > 0:
                buffer = buffer[i:]

            if len(buffer) > 4096:
                buffer.clear()

        except Exception as e:
            logging.error(f"Sniffer socket error: {e}")
            mqtt_client.publish("humicon/state/availability", "offline", retain=True)
            with socket_lock:
                if sock:
                    sock.close()
                    sock = None
            connect_ew11(mqtt_client)


def active_polling_loop():
    global sock, last_write_time, last_req_03, last_req_04

    def send_read_request(func_code, start_addr, count):
        global last_req_03, last_req_04
        if time.time() - last_write_time < 2.0:
            return False
        frame = struct.pack(">BBHH", 1, func_code, start_addr, count)
        crc = crc16(frame)
        frame += struct.pack("<H", crc)
        with socket_lock:
            if sock:
                try:
                    with req_lock:
                        if func_code == 3:
                            last_req_03 = (start_addr, count, time.time())
                        elif func_code == 4:
                            last_req_04 = (start_addr, count, time.time())
                    sock.sendall(frame)
                    return True
                except Exception:
                    return False
        return False

    cycle = 0
    while True:
        if sock is not None:
            if time.time() - last_write_time < 2.0:
                time.sleep(0.5)
                continue

            # Primary polls every cycle (safe small chunks <= 22 regs)
            # 1) Holding Registers 0..15 (includes RC Lock at Addr 14)
            if send_read_request(3, 0, 16):
                time.sleep(0.6)

            # 2) Input Registers 0..21 (power, mode, temp/hum, VOC, CO2, PM10/2.5/1.0, R0)
            if send_read_request(4, 0, 22):
                time.sleep(0.6)

            # Secondary hardware & diagnostic polls every 2nd cycle (~6s)
            if cycle % 2 == 0:
                # 3) Input Registers 60..80 (pipe temp, R61, SA/EA fan %, dry-out)
                if send_read_request(4, 60, 21):
                    time.sleep(0.6)
                # 4) Input Registers 84..99 (rotor, compressor, R98)
                if send_read_request(4, 84, 16):
                    time.sleep(0.6)

            # Alarm/error area polls every 5th cycle (~15s)
            if cycle % 5 == 0:
                # 5) Input Registers 23..41 (alarm scan part 1)
                if send_read_request(4, 23, 19):
                    time.sleep(0.6)
                # 6) Input Registers 42..59 (alarm scan part 2)
                if send_read_request(4, 42, 18):
                    time.sleep(0.6)

            cycle += 1
            time.sleep(1.5)
        else:
            time.sleep(1)


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.username_pw_set(MQTT_USER, MQTT_PASS)
    client.on_connect = on_connect
    client.on_message = on_message

    # LWT (Last Will and Testament)
    client.will_set("humicon/state/availability", "offline", retain=True)

    logging.info("Starting Humicon Hybrid Daemon...")
    client.connect(MQTT_BROKER, MQTT_PORT, 60)

    # Start MQTT Loop in background thread
    client.loop_start()

    # Publish offline initially until connected
    client.publish("humicon/state/availability", "offline", retain=True)

    # Connect EW11 Socket
    connect_ew11(client)

    # Start Active Polling Thread
    poll_thread = threading.Thread(target=active_polling_loop, daemon=True)
    poll_thread.start()

    # Run sniffer in main thread
    sniffer_loop(client)


if __name__ == "__main__":
    main()
