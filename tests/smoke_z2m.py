import sys, json, io, zipfile, base64, os, time; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import *
ok = fail = 0
def check(l, c, x=""):
    global ok, fail
    if c: ok += 1; print("  PASS", l)
    else: fail += 1; print("  FAIL", l, x)
e = Env({"z2mMode": "external", "z2mFolder": os.path.join(TMP, "s")}); p = e.p; p._on_connected(); z = p.z2m
orig = p._publish
def pub(topic, payload, retain=False, qos=0):
    r = orig(topic, payload, retain, qos)
    if topic.endswith("/bridge/request/backup"):
        b = io.BytesIO()
        with zipfile.ZipFile(b, "w") as zf: zf.writestr("configuration.yaml", "version: 5"); zf.writestr("database.db", "{}")
        e.publish("zigbee2mqtt/bridge/response/backup", json.dumps({"data": {"zip": base64.b64encode(b.getvalue()).decode()}, "status": "ok"}))
    return r
p._publish = pub
e.publish("zigbee2mqtt/bridge/state", json.dumps({"state": "online"}), retain=True)
br = ind.devices.iter("self.mqttZ2MBridge")[0]; check("bridge device created", br.states["status"] == "online")
p.menuZ2MBackup(); check("backup over MQTT still works", len(z.list_backups()) == 1 and br.states["lastBackup"] != "")
p.menuPermitJoin(); check("permit join still works", e.log[-1][1] == '{"time": 254}')
e.publish("zigbee2mqtt/bridge/devices", json.dumps([{"type": "Coordinator"}, {"type": "Router", "friendly_name": "plug"}])); check("device list", br.states["deviceCount"] == 1)
print(f"{ok} passed, {fail} failed"); sys.exit(1 if fail else 0)
