"""Checks for tools/mqtt_probe.py: what it keeps, and what it never leaks."""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "tools"))
import mqtt_probe as M

ok = fail = 0


def check(label, cond, extra=""):
    global ok, fail
    if cond:
        ok += 1
        print("  PASS", label)
    else:
        fail += 1
        print("  FAIL", label, extra)


def feed(p):
    p.handle("homeassistant/sensor/0x00158d0001abcdef/temperature/config", json.dumps({
        "name": "Temperature", "unique_id": "0x00158d0001abcdef_temperature", "state_topic": "zigbee2mqtt/Kitchen Sensor",
        "device": {"identifiers": ["zigbee2mqtt_0x00158d0001abcdef"], "name": "Kitchen Sensor"}, "password": "hunter2"}).encode(), True)
    p.handle("zigbee2mqtt/bridge/info", json.dumps({
        "version": "2.6.0", "coordinator": {"type": "EmberZNet", "ieee_address": "0x00124b0000000001"},
        "config": {"mqtt": {"password": "hunter2", "server": "mqtt://10.0.0.5"}, "advanced": {"network_key": [1, 2, 3]}},
        "network": {"pan_id": 6754, "channel": 11}, "permit_join": False}).encode(), True)
    p.handle("zigbee2mqtt/bridge/devices", json.dumps([
        {"friendly_name": "Coordinator", "type": "Coordinator", "ieee_address": "0x00124b0000000001"},
        {"friendly_name": "Kitchen Sensor", "type": "EndDevice", "ieee_address": "0x00158d0001abcdef",
         "definition": {"vendor": "Aqara", "model": "WSDCGQ11LM", "supports_ota": False}, "power_source": "Battery"}]).encode(), True)
    p.handle("zigbee2mqtt/Kitchen Sensor", json.dumps({"temperature": 21.5, "linkquality": 120,
             "update": {"state": "available", "installed_version": 100, "latest_version": 120}}).encode())
    p.handle("zigbee2mqtt/Kitchen Sensor", json.dumps({"temperature": 99}).encode())
    p.handle("zigbee2mqtt/bridge/response/device/ota_update/check", json.dumps({"data": {"id": "Kitchen Sensor"}, "status": "ok"}).encode())
    p.handle("zigbee2mqtt/bridge/state", b'{"state":"online"}')
    p.handle("other/thing", b"x")


p = M.Probe(redact=False)
feed(p)
r = p.report(30)
text = json.dumps(r)
check("discovery config captured", r["summary"]["discovery_entities"] == {"sensor": 1})
check("secrets always removed (password, network key, pan id)", "hunter2" not in text and "network_key" not in text and "pan_id" not in text)
check("bridge info keeps version/coordinator but drops config + network", r["bridge"]["info"]["version"] == "2.6.0" and "config" not in r["bridge"]["info"])
check("device list summarised, coordinator skipped counts", len(r["devices"]) == 2 and r["devices"][1]["model"] == "WSDCGQ11LM")
check("only the first state sample per topic is kept", r["state_samples"]["zigbee2mqtt/Kitchen Sensor"]["temperature"] == 21.5)
check("firmware (OTA) data from device state captured", r["firmware_state_samples"]["zigbee2mqtt/Kitchen Sensor"]["latest_version"] == 120)
check("bridge responses captured", len(r["responses"]) == 1 and r["bridge"]["state"] == {"state": "online"})
check("without --redact names are kept", "Kitchen Sensor" in text and "0x00158d0001abcdef" in text)

q = M.Probe(redact=True)
feed(q)
red = json.dumps(q.report(30))
check("--redact hides device names", "Kitchen Sensor" not in red and "device-1" in red)
check("--redact hides IEEE addresses and IPs", "0x00158d0001abcdef" not in red and "0x00124b0000000001" not in red and "10.0.0.5" not in red and "hunter2" not in red)
check("--redact keeps things consistent (same placeholder everywhere)", red.count("0xIEEE0001") >= 2)
check("redacted output is still valid JSON with the same structure", json.loads(red)["summary"]["zigbee_devices"] == 2)
print(f"{ok} passed, {fail} failed")
sys.exit(1 if fail else 0)
