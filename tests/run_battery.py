import os
import sys, json, types, logging as L
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import *
ok = fail = 0
def check(l, c, x=""):
    global ok, fail
    if c: ok += 1; print("  PASS", l)
    else: fail += 1; print("  FAIL", l, x)
records = []
class H(L.Handler):
    def emit(self, r): records.append((r.levelname, r.getMessage()))

def mk(prefs=None):
    e = Env(prefs); e.p.logger.addHandler(H()); e.p.logger.setLevel(L.DEBUG); e.p._on_connected(); return e
def disc(e, comp, obj, name, base, ident, **kw):
    cfg = {"name": name, "unique_id": f"{ident}_{obj}", "state_topic": f"z2m/{base}", "device": {"identifiers": [ident], "name": base, "manufacturer": "Aqara"}}
    cfg.update(kw); e.publish(f"homeassistant/{comp}/{ident}/{obj}/config", json.dumps(cfg), retain=True)
def restart(e, dev):   # Indigo restarts a device when its props are replaced
    e.p.deviceStopComm(dev); e.p.deviceStartComm(dev); e.drain()

# ---------- battery report arrives for a sensor with temperature + humidity + battery + linkquality siblings
e = mk(); p = e.p
disc(e, "sensor", "temperature", "Temperature", "hall", "z_hall", device_class="temperature", unit_of_measurement="°C", value_template="{{ value_json.temperature }}")
disc(e, "sensor", "humidity", "Humidity", "hall", "z_hall", device_class="humidity", unit_of_measurement="%", value_template="{{ value_json.humidity }}")
disc(e, "sensor", "battery", "Battery", "hall", "z_hall", device_class="battery", unit_of_measurement="%", entity_category="diagnostic", value_template="{{ value_json.battery }}")
disc(e, "sensor", "linkquality", "Linkquality", "hall", "z_hall", entity_category="diagnostic", value_template="{{ value_json.linkquality }}", enabled_by_default=True)
temp, hum, bat = e.dev("hall Temperature"), e.dev("hall Humidity"), e.dev("hall Battery")
check("primary is the first non-battery, non-diagnostic sibling (temperature)", p._battery_primary("z_hall").id == temp.id)
e.publish("z2m/hall", json.dumps({"temperature": 21.5, "humidity": 40, "battery": 87, "linkquality": 120}))
check("battery sensor itself still shows the value", bat.states["sensorValue"] == 87)
check("first report enables the native battery property on the parent", temp.pluginProps.get("SupportsBatteryLevel") is True)
check("value applied when Indigo restarts the device", (restart(e, temp) or True) and temp.states["batteryLevel"] == 87, temp.states.get("batteryLevel"))
check("siblings are NOT given a battery level", "batteryLevel" not in hum.states and "batteryLevel" not in e.dev("hall Linkquality").states)
e.publish("z2m/hall", json.dumps({"temperature": 21.6, "battery": 86}))
check("later reports update the parent directly", temp.states["batteryLevel"] == 86 and temp.prop_replacements == 1)

# ---------- low battery trigger: thresholds, device filter, crossing, re-arm, no phantom fire from retained data
def trig(id_, **props): 
    t = types.SimpleNamespace(id=id_, pluginTypeId="batteryLow", pluginProps=props); p.triggerStartProcessing(t); return t
t20, t10 = trig(1, threshold="20"), trig(2, threshold="10")
t_other = trig(3, deviceId="99999", threshold="90")
t_this = trig(4, deviceId=str(temp.id), threshold="50")
button_trig = types.SimpleNamespace(id=5, pluginTypeId="buttonAction", pluginProps={}); p.triggerStartProcessing(button_trig)
ind.trigger.executed.clear()
e.publish("z2m/hall", json.dumps({"battery": 60})); check("no fire while above all thresholds", ind.trigger.executed == [])
e.publish("z2m/hall", json.dumps({"battery": 45})); check("crossing 50 fires the device-specific trigger only", ind.trigger.executed == [4], ind.trigger.executed)
ind.trigger.executed.clear(); e.publish("z2m/hall", json.dumps({"battery": 40})); check("staying below does not re-fire", ind.trigger.executed == [])
e.publish("z2m/hall", json.dumps({"battery": 19})); check("crossing 20 fires the 20% trigger once", ind.trigger.executed == [1], ind.trigger.executed)
ind.trigger.executed.clear(); e.publish("z2m/hall", json.dumps({"battery": 9})); check("crossing 10 fires the 10% trigger", ind.trigger.executed == [2], ind.trigger.executed)
ind.trigger.executed.clear(); e.publish("z2m/hall", json.dumps({"battery": 100})); e.publish("z2m/hall", json.dumps({"battery": 15}))
check("re-arms after the battery is replaced", ind.trigger.executed == [1, 4] or sorted(ind.trigger.executed) == [1, 4], ind.trigger.executed)
check("battery events never fire button-press triggers and vice versa", 5 not in ind.trigger.executed)
# retained/stale data after a restart must not fire
e2 = mk(); p = e2.p
disc(e2, "sensor", "temperature", "Temperature", "bed", "z_bed", device_class="temperature", value_template="{{ value_json.temperature }}")
disc(e2, "sensor", "battery", "Battery", "bed", "z_bed", device_class="battery", value_template="{{ value_json.battery }}")
t = types.SimpleNamespace(id=9, pluginTypeId="batteryLow", pluginProps={"threshold": "20"}); p.triggerStartProcessing(t)
ind.trigger.executed.clear()
e2.pending.append(("z2m/bed", json.dumps({"battery": 5}).encode(), True)); e2.subscribe(["z2m/bed"]); e2.drain()
bed = e2.dev("bed Temperature"); restart(e2, bed)
check("retained low value after restart does not fire an alert", ind.trigger.executed == [], ind.trigger.executed)
check("but the level is still recorded", bed.states["batteryLevel"] == 5)
e2.publish("z2m/bed", json.dumps({"battery": 4})); check("a genuine live low report below threshold with unchanged level does not spam", ind.trigger.executed == [])

# ---------- battery report BEFORE the other entities exist (order independence) -> fallback, then rebalance
e3 = mk(); p = e3.p
disc(e3, "sensor", "battery", "Battery", "door", "z_door", device_class="battery", value_template="{{ value_json.battery }}")
e3.publish("z2m/door", json.dumps({"battery": 73}))
b3 = e3.dev("door Battery")
check("battery-only device carries its own native level (fallback)", b3.pluginProps.get("SupportsBatteryLevel") and (restart(e3, b3) or True) and b3.states["batteryLevel"] == 73, b3.states.get("batteryLevel"))
disc(e3, "binary_sensor", "contact", "Contact", "door", "z_door", device_class="door", payload_on="false", payload_off="true", value_template="{{ value_json.contact }}")
c3 = e3.dev("door Contact")
check("a binary sensor appearing later takes over as the parent", c3.pluginProps.get("SupportsBatteryLevel") is True)
restart(e3, c3); check("parent gets the stored level without waiting for the next report", c3.states["batteryLevel"] == 73, c3.states.get("batteryLevel"))

# actuator preferred over sensors
e4 = mk(); p = e4.p
disc(e4, "sensor", "battery", "Battery", "lamp", "z_lamp", device_class="battery", value_template="{{ value_json.battery }}")
disc(e4, "binary_sensor", "motion", "Motion", "lamp", "z_lamp", device_class="motion")
disc(e4, "switch", "sw", "Switch", "lamp", "z_lamp", command_topic="z2m/lamp/set")
e4.publish("z2m/lamp", json.dumps({"battery": 50}))
check("switch/light preferred over sensors as parent", p._battery_primary("z_lamp").deviceTypeId == "mqttSwitch")

# ---------- switch off / no device info / skipDiagnostic
e5 = mk({"batteryMerge": False}); p = e5.p
disc(e5, "sensor", "temperature", "Temperature", "x", "z_x", device_class="temperature", value_template="{{ value_json.temperature }}")
disc(e5, "sensor", "battery", "Battery", "x", "z_x", device_class="battery", value_template="{{ value_json.battery }}")
e5.publish("z2m/x", json.dumps({"battery": 50, "temperature": 20}))
check("setting off => old behaviour (no props touched)", not e5.dev("x Temperature").pluginProps.get("SupportsBatteryLevel") and not e5.dev("x Battery").pluginProps.get("SupportsBatteryLevel"))
e6 = mk({"skipDiagnostic": True}); p = e6.p
disc(e6, "sensor", "battery", "Battery", "y", "z_y", device_class="battery", entity_category="diagnostic", value_template="{{ value_json.battery }}")
disc(e6, "sensor", "linkquality", "Linkquality", "y", "z_y", entity_category="diagnostic")
names = {d.name for d in ind.devices.values() if d.pluginId == PID}
check("'skip diagnostic' keeps battery entities but drops other diagnostics", "y Battery" in names and "y Linkquality" not in names, names)
e6.publish("homeassistant/sensor/nodev/t/config", json.dumps({"name": "Lone", "unique_id": "lone", "state_topic": "lone/s", "device_class": "battery"}), retain=True)
e6.publish("lone/s", "55"); check("entity without device info still works (no roll-up, no crash)", e6.dev("Lone").states["sensorValue"] == 55)

# ---------- report menu + UI callbacks
records.clear(); e.p.menuShowBatteries()
check("battery report lists devices lowest first", any("Battery levels, lowest first" in m for l, m in records), records[-2:])
check("event device list includes battery devices", (str(temp.id), "hall Temperature") in e.p.batteryDeviceList() and e.p.batteryDeviceList()[0][0] == "")
check("threshold validation", e.p.validateEventConfigUi({"threshold": "0"}, "batteryLow", 1)[0] is False and e.p.validateEventConfigUi({"threshold": "20"}, "batteryLow", 1)[0] is True)

# ---------- button-action triggers (regression: now that there are two event types)
e7 = mk(); p = e7.p
e7.publish("homeassistant/sensor/r/action/config", json.dumps({"name": "Action", "unique_id": "z_r_action", "state_topic": "z2m/remote", "value_template": "{{ value_json.action }}", "device": {"identifiers": ["z_r"], "name": "remote"}}), retain=True)
tb = types.SimpleNamespace(id=21, pluginTypeId="buttonAction", pluginProps={}); tbat = types.SimpleNamespace(id=22, pluginTypeId="batteryLow", pluginProps={"threshold": "99"})
p.triggerStartProcessing(tb); p.triggerStartProcessing(tbat); ind.trigger.executed.clear()
e7.publish("z2m/remote", json.dumps({"action": "single"}))
check("button press fires only button triggers", ind.trigger.executed == [21], ind.trigger.executed)
print(f"\n{ok} passed, {fail} failed"); sys.exit(1 if fail else 0)
