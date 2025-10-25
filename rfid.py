import serial
import threading
import time
import random
import json
import os
from collections import Counter
from paho.mqtt import client as mqtt_client
from datetime import datetime
import signal
import sys
import yaml

# --- LOAD CONFIG FROM YAML ---
with open("config.yaml", "r") as f:
    config = yaml.safe_load(f)

# Config variables from YAML
broker = config['mqtt']['broker']
port = config['mqtt']['port']
topic = config['mqtt']['topic']
client_id = f"{config['mqtt']['client_id_prefix']}{random.randint(0, 1000)}"

SERIAL_PORT = config['serial']['port']
SERIAL_BAUDRATE = config['serial']['baudrate']

pubDeviceID = config['devices']['pubDeviceID']
subDeviceID = config['devices']['subDeviceID']


pending_file = config['buffer']['pending_file']
BUFFER_LIMIT = config['buffer']['limit']

CMD_Inventory = [0x03, 0x50, 0x02]
mqtt_client_global = None
ser = None

#pending_file = "pending_tag_batches.jsonl"
file_lock = threading.Lock()
#BUFFER_LIMIT = 200

shutdown_event = threading.Event()
# if threads are not responding, we can use this event to signal them to stop

def crc16(msg):
    poly = 0x1021
    crc = 0x0000ffff
    for byte in msg:
        crc = crc ^ byte
        for _ in range(8):
            if (crc & 0x8000) == 0x8000:
                crc = (crc << 1) ^ poly
            else:
                crc <<= 1
            byte >>= 1
    crc = crc ^ 0xffff
    ret = [0x00, 0x00]
    ret[0] = (crc & 0xFF00) >> 8
    ret[1] = (crc & 0x00FF)
    return ret

def strToHexConvert(temp):
    arr = [temp[i:i+2] for i in range(0, len(temp), 2)]
    arr = [int(p, 16) for p in arr]
    return arr

def open_serial():
    while not shutdown_event.is_set():
        try:
            ser = serial.Serial(
                port=SERIAL_PORT,
                baudrate=SERIAL_BAUDRATE,
                parity=serial.PARITY_NONE,
                stopbits=serial.STOPBITS_ONE,
                bytesize=serial.EIGHTBITS,
                timeout=1
            )
            print("Serial port opened successfully.")
            return ser
        except Exception as e:
            print(f"Could not open serial port, retrying in 2s: {e}")
            time.sleep(2)
    return None

# def connect_mqtt():
#     global mqtt_client_global
#     def on_connect(client, userdata, flags, rc):
#         if rc == 0:
#             print("Connected to MQTT Broker!")
#         else:
#             print(f"Failed to connect, return code {rc}")

#     def on_disconnect(client, userdata, rc):
#         print("Disconnected from MQTT Broker. Will auto-reconnect...")

#     if mqtt_client_global is None:
#         mqtt_client_global = mqtt_client.Client(client_id)
#         mqtt_client_global.on_connect = on_connect
#         mqtt_client_global.on_disconnect = on_disconnect
#         try:
#             mqtt_client_global.connect(broker, port)
#             mqtt_client_global.loop_start()
#         except Exception as e:
#             print(f"MQTT connect error: {e}")
#     return mqtt_client_global

def connect_mqtt():
    global mqtt_client_global

    if mqtt_client_global is None:
        mqtt_client_global = mqtt_client.Client(client_id)

        def on_connect(client, userdata, flags, rc):
            if rc == 0:
                print("Connected to MQTT Broker!")
            else:
                print(f"Failed to connect, return code {rc}")

        def on_disconnect(client, userdata, rc):
            print("Disconnected from MQTT Broker. Will auto-reconnect...")

        mqtt_client_global.on_connect = on_connect
        mqtt_client_global.on_disconnect = on_disconnect
        mqtt_client_global.loop_start()

    # Always attempt reconnect if not connected
    while not mqtt_client_global.is_connected() and not shutdown_event.is_set():
        try:
            print("Attempting MQTT connection...")
            mqtt_client_global.connect(broker, port)
            time.sleep(2)
        except Exception as e:
            print(f"MQTT connect error: {e}")
            time.sleep(2)

    return mqtt_client_global


def load_batches_from_file():
    if not os.path.exists(pending_file):
        return []
    try:
        with open(pending_file, "r") as f:
            return [json.loads(line) for line in f if line.strip()]
    except Exception as e:
        print(f"[File Error] Could not load batches: {e}")
        return []
    


def save_batches_to_file(batches):
    try:
        tmpfile = pending_file + ".tmp"
        with open(tmpfile, "w") as f:
            for batch in batches:
                f.write(json.dumps(batch) + "\n")
        os.replace(tmpfile, pending_file)
    except Exception as e:
        print(f"[File Error] Could not save batches: {e}")



def prune_buffer_if_needed(batches):
    if len(batches) > BUFFER_LIMIT:
        to_keep = BUFFER_LIMIT // 2
        print(f"[Prune] Buffer exceeded {BUFFER_LIMIT}, pruning oldest {len(batches) - to_keep} batches.")
        batches = batches[-to_keep:]
    return batches



def save_tags_batch_to_file(tag_details_batch):
    if not tag_details_batch:
        return
    with file_lock:
        batches = load_batches_from_file()
        batch_with_time = {
            "timestamp": datetime.now().isoformat(),
            "batch": tag_details_batch
        }
        batches.append(batch_with_time)
        batches = prune_buffer_if_needed(batches)
        save_batches_to_file(batches)



def publisher_thread():
    global mqtt_client_global
    while not shutdown_event.is_set():
        connect_mqtt()
        with file_lock:
            batches = load_batches_from_file()
        if not batches:
            time.sleep(1)
            continue



        latest_batch_entry = batches[-1]
        if not latest_batch_entry or "batch" not in latest_batch_entry:
            with file_lock:
                batches.pop()
                save_batches_to_file(batches)
            time.sleep(1)
            continue



        tag_details_to_publish = latest_batch_entry["batch"]

        msg = {
            "messageType": "DataLogger",
            "pubDeviceID": pubDeviceID,
            "subDeviceID": subDeviceID,
            "data": {
                "tagDetails": tag_details_to_publish
            }
        }
        try:
            client = connect_mqtt()
            result = client.publish(topic, json.dumps(msg))
            status = result[0]
            if status == 0:
                #print(f"[Buffered] Published latest batch ({len(tag_details_to_publish)} tags) to MQTT (thread)")
                now_str = datetime.now().isoformat()
                print(f"[Buffered] Published latest batch at {now_str} ({len(tag_details_to_publish)} tags) to MQTT (thread)")
                with file_lock:
                    batches = load_batches_from_file()
                    if batches and batches[-1] == latest_batch_entry:
                        batches.pop()
                        batches = prune_buffer_if_needed(batches)
                        save_batches_to_file(batches)
            else:
                print("[Buffered] Failed to publish latest batch, will retry (thread)")
                time.sleep(2)
        except Exception as e:
            print(f"[Buffered] MQTT publish exception: {e}")
            time.sleep(2)
    print("Publisher thread exiting gracefully.")



def Inventory(cycle_count):
    global ser
    if shutdown_event.is_set():
        return
    cmd = CMD_Inventory.copy()
    crc = crc16(cmd)
    cmd.append(crc[0])
    cmd.append(crc[1])



    try:
        ser.reset_output_buffer()
        ser.reset_input_buffer()
        ser.write(serial.to_bytes(cmd))
        res = ser.read(250)
    except (serial.SerialException, PermissionError, OSError, AttributeError) as e:
        print(f"[Serial] Communication error: {e}")
        try:
            if ser:
                ser.close()
        except Exception:
            pass
        print("Attempting to re-open serial port...")
        ser = open_serial()
        return
    
    

    totalTagsRead = 0
    if len(res) > 5:
        totalTagsRead = res[5]

    resp = res.hex()
    print(resp)
    strToHexConvert(resp)

    if len(res) < 5:
        print(f"Short response from reader (possible comm error or no tags found).(len={len(res)}): {resp}")
        return

    error_code = (res[3] << 8) | res[4]
    if error_code == 507:
        print("Total Tags Read 0\n")
        return
    elif error_code != 0:
        print("Buffer Return Value =" + resp + "\r\n")
        print("Error Code = " + str(error_code) + " \r\n")
        return

    print("Total Tags Read " + str(totalTagsRead) + " \r\n")

    k = 6
    tag_list = []
    for i in range(totalTagsRead):
        if k >= len(res):
            break
        uid_length = res[k]
        k += 1
        uid = bytearray(uid_length)
        strUid = ""
        for j in range(uid_length):
            if k >= len(res):
                break
            uid[j] = res[k]
            strUid += "{:02X}".format(uid[j])
            k += 1
        tag_list.append(strUid)
        print(strUid + "\r\n")

    tag_counts_this_read = Counter(tag_list)

    tag_details_batch = []
    for tag_id, count in tag_counts_this_read.items():
        tag_info = {
            "tagID": tag_id,
            "tagName": "",
            "rssi": None,
            "count": count,
            "antennaID": None
        }
        tag_details_batch.append(tag_info)

    if not tag_details_batch:
        print("No tags read, nothing to save or publish.")
        return

    save_tags_batch_to_file(tag_details_batch)

def read_Tags():
    global ser
    cycle_count = 0
    while not shutdown_event.is_set():
        Inventory(cycle_count)
        cycle_count += 1
        time.sleep(1)
    print("Tag read thread exiting gracefully.")

def handle_shutdown(signum, frame):
    print("Shutdown signal received! Exiting gracefully...")
    shutdown_event.set()
    if mqtt_client_global is not None:
        try:
            mqtt_client_global.disconnect()
        except Exception:
            pass
    if ser is not None:
        try:
            ser.close()
        except Exception:
            pass

if __name__ == '__main__':
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    ser = open_serial()
    connect_mqtt()  # Ensure MQTT is connected before starting threads

    tag_thread = threading.Thread(target=read_Tags)
    pub_thread = threading.Thread(target=publisher_thread)
    tag_thread.start()
    pub_thread.start()

    tag_thread.join()
    pub_thread.join()
    print("All threads exited. Program finished cleanly.")
