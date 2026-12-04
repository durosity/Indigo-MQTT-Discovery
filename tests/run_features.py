import os
import sys, json, types, time, logging as L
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
    e = Env(prefs); e.p.logger.addHandler(H()); e.p.logger.setLevel(L.DEBUG); e.p._z2m_sync_extras(); e.p._on_connected(); return e
def disc(e, comp, obj, name, base, ident, **kw):
    cfg = {"name": name, "unique_id": f"{ident}_{obj}", "state_topic": f"z2m/{base}", "device": {"identifiers": [ident], "name": base}}
    cfg.update(kw); e.publish(f"homeassistant/{comp}/{ident}/{obj}/config", json.dumps(cfg), retain=True)

# ======================= device subtypes
e = mk(); p = e.p
disc(e, "binary_sensor", "m", "Motion", "s1", "id1", device_class="motion")
disc(e, "binary_sensor", "d", "Door", "s2", "id2", device_class="door")
disc(e, "sensor", "t", "Temp", "s3", "id3", device_class="temperature", value_template="{{ value_json.t }}")
disc(e, "sensor", "h", "Hum", "s4", "id4", device_class="humidity", value_template="{{ value_json.h }}")
disc(e, "switch", "o", "Plug", "s5", "id5", device_class="outlet", command_topic="x/set")
disc(e, "light", "l", "Colour", "s6", "id6", schema="json", brightness=True, supported_color_modes=["rgb", "color_temp"], command_topic="x/set")
disc(e, "light", "l2", "Plain", "s7", "id7", schema="json", brightness=True, supported_color_modes=["brightness"], command_topic="x/set")
disc(e, "cover", "c", "Blind", "s8", "id8", device_class="blind", command_topic="x/set")
disc(e, "cover", "g", "Garage", "s9", "id9", device_class="garage", command_topic="x/set")
disc(e, "device_tracker", "p", "Phone", "s10", "id10")
sub = lambda n: e.dev(n).subType
check("motion -> Motion", sub("s1 Motion") == ind.kSensorDeviceSubType.Motion)
check("door -> DoorWindow", sub("s2 Door") == ind.kSensorDeviceSubType.DoorWindow)
check("temperature/humidity sensors", sub("s3 Temp") == ind.kSensorDeviceSubType.Temperature and sub("s4 Hum") == ind.kSensorDeviceSubType.Humidity)
check("outlet switch -> Outlet", sub("s5 Plug") == ind.kRelayDeviceSubType.Outlet)
check("colour light -> ColorDimmer, brightness-only -> Dimmer", sub("s6 Colour") == ind.kDimmerDeviceSubType.ColorDimmer and sub("s7 Plain") == ind.kDimmerDeviceSubType.Dimmer)
check("blind cover -> Blind, garage door left alone", sub("s8 Blind") == ind.kDimmerDeviceSubType.Blind and sub("s9 Garage") is None)
check("device tracker -> Presence", sub("s10 Phone") == ind.kSensorDeviceSubType.Presence)
n = e.dev("s1 Motion").replaced; p.deviceStartComm(e.dev("s1 Motion")); check("subtype applied only once (no restart loop)", e.dev("s1 Motion").replaced == n)
legacy = e.dev("s2 Door"); legacy.subType = None; p.deviceStartComm(legacy)
check("existing devices get their subtype on start", legacy.subType == ind.kSensorDeviceSubType.DoorWindow)
e2 = mk({"useSubtypes": False}); disc(e2, "binary_sensor", "m", "Motion", "q1", "iq1", device_class="motion")
check("setting off => no subtypes", e2.dev("q1 Motion").subType is None)

# ======================= last seen, link quality, state-list refresh
e = mk(); p = e.p
disc(e, "sensor", "temperature", "Temperature", "hall", "zh", device_class="temperature", value_template="{{ value_json.temperature }}")
disc(e, "sensor", "linkquality", "Linkquality", "hall", "zh", entity_category="diagnostic", value_template="{{ value_json.linkquality }}")
t = e.dev("hall Temperature")
e.pending.append(("z2m/hall", json.dumps({"temperature": 20, "linkquality": 99}).encode(), True)); e.drain()
check("retained data does not touch last seen", t.states["lastSeen"] == "" and t.states["linkQuality"] == 0)
e.publish("z2m/hall", json.dumps({"temperature": 21, "linkquality": 142}))
check("live message sets last seen + link quality on the main device", t.states["lastSeen"] != "" and t.states["linkQuality"] == 142, t.states)
seen = t.states["lastSeen"]; p._seen_at["zh"] = time.time() - 100; t.states["lastSeen"] = "old"; e.publish("z2m/hall", json.dumps({"temperature": 22}))
check("last seen refreshes after the throttle window", t.states["lastSeen"] != "old")
t.states["lastSeen"] = "keep"; e.publish("z2m/hall", json.dumps({"temperature": 23}))
check("but not on every message (throttled to 30s)", t.states["lastSeen"] == "keep")
dev = e.dev("hall Linkquality"); check("sibling entity not given the states' values", dev.states["linkQuality"] == 0)
for k in ("lastSeen", "firmwareStatus", "linkQuality", "actionStep"): t.states.pop(k, None)
p._state_refreshed.clear(); p.deviceStartComm(t)
check("older device missing new states triggers a one-off state-list refresh", t.state_refreshes == 1 and "lastSeen" in t.states)
p.deviceStartComm(t); check("...and only once", t.state_refreshes == 1)

# ======================= ignore list
e = mk(); p = e.p
before_names = {d.name for d in ind.devices.values() if d.pluginId == PID}
p.pluginPrefs["ignoredDevices"] = json.dumps(["Noisy Sensor", "z_ignore_me"])
disc(e, "sensor", "a", "A", "Noisy Sensor", "z_other")
disc(e, "sensor", "b", "B", "other name", "z_ignore_me")
disc(e, "sensor", "c", "C", "keeper", "z_keep")
names = {d.name for d in ind.devices.values() if d.pluginId == PID} - before_names
check("ignored by friendly name and by identifier; others still created", names == {"keeper C"}, names)
e.publish("zigbee2mqtt/bridge/devices", json.dumps([{"type": "Router", "friendly_name": "keeper"}, {"type": "EndDevice", "friendly_name": "Noisy Sensor"}]))
vals = p.getMenuActionConfigUiValues("zIgnore")[0]; check("dialog pre-filled with the current ignore list", vals["ignoredDevices"] == ["Noisy Sensor", "z_ignore_me"])
check("dialog lists known Zigbee devices plus already-ignored ones", {n for n, _ in p.z2mIgnoreChoices()} == {"keeper", "Noisy Sensor", "z_ignore_me"})
records.clear(); res = p.menuZ2MIgnore({"ignoredDevices": ["keeper"]})
check("saving updates the list", p._ignored_raw() == ["keeper"] and res[0] is True)
check("existing devices of newly ignored Zigbee devices are kept and reported", any("left alone" in m and "keeper C" in m for l, m in records), records)
check("keeper still exists", "keeper C" in {d.name for d in ind.devices.values()})

# ======================= logging + MQTT options
e = mk({"logLevel": "warning"}); p = e.p; p._apply_log_level()
check("log level: warnings only", p.indigo_log_handler.level == L.WARNING)
p.debug = True; p._apply_log_level(); check("debug switch overrides the level", p.indigo_log_handler.level == L.DEBUG); p.debug = False
p.pluginPrefs["logMqtt"] = True; records.clear(); p._handle_message("some/topic", b"hello"); check("'log MQTT messages' logs incoming traffic", any("MQTT some/topic hello" in m for l, m in records))
p.pluginPrefs["logMqtt"] = False; records.clear(); p._handle_message("some/topic", b"hello"); check("...and stays quiet when off", not any("MQTT some/topic" in m for l, m in records))
cap = {}
class FakeClient:
    def __init__(self, *a, **k): cap.update(k); cap["a"] = a
    def __getattr__(self, n): return lambda *a, **k: types.SimpleNamespace(wait_for_publish=lambda *x: None)
import plugin as PL
real = PL.mqtt.Client; PL.mqtt.Client = FakeClient
for prefs, proto in (({}, PL.mqtt.MQTTv311), ({"mqttProtocol": "5"}, PL.mqtt.MQTTv5), ({"mqttProtocol": "3"}, PL.mqtt.MQTTv31)):
    pp = Env(prefs).p; pp.pluginPrefs["mqttClientId"] = "my-indigo-2"; pp._connect()
    check(f"MQTT version {prefs.get('mqttProtocol', '3.1.1')} + custom client id used", cap["protocol"] == proto and cap["client_id"] == "my-indigo-2", cap)
PL.mqtt.Client = real

# ======================= white level / temperature action
e = mk(); p = e.p; p.demo.start(); e.drain()
rgb = e.dev("Demo RGB Light"); lamp = e.dev("Demo Lamp")
e.log.clear(); p.actionSetWhite(types.SimpleNamespace(props={"setLevel": True, "level": "40", "setTemp": True, "kelvin": "3000"}), rgb); e.drain()
cmds = [json.loads(pl) for t_, pl, r in e.log if t_ == "indigodemo/rgb/set"]
check("one single command carries brightness and colour temperature", len(cmds) == 1 and cmds[0]["brightness"] == 102 and cmds[0]["color_temp"] == 333, cmds)
check("light follows (brightness + white temperature)", rgb.states["brightnessLevel"] == 40 and abs(rgb.states["whiteTemperature"] - 3000) < 10, rgb.states)
e.log.clear(); p.actionSetWhite(types.SimpleNamespace(props={"setTemp": True, "kelvin": "1000"}), rgb); cmd = json.loads([pl for t_, pl, r in e.log if t_ == "indigodemo/rgb/set"][0])
check("temperature clamped to the light's range (500 mireds)", cmd["color_temp"] == 500 and "brightness" not in cmd, cmd)
e.log.clear(); p.actionSetWhite(types.SimpleNamespace(props={"setLevel": True, "level": "50"}), lamp); e.drain()
check("default-schema light: on + brightness topic", ("indigodemo/lamp/set", "ON", False) in e.log and any(t_ == "indigodemo/lamp/brightness/set" and pl == "128" for t_, pl, r in e.log), e.log[-4:])

# ======================= remotes / rotary
e = mk(); p = e.p
e.publish("homeassistant/sensor/r/action/config", json.dumps({"name": "Action", "unique_id": "z_r_action", "state_topic": "z2m/dial", "value_template": "{{ value_json.action }}", "device": {"identifiers": ["z_r"], "name": "dial"}}), retain=True)
r = e.dev("dial Action")
def press(payload): e.publish("z2m/dial", json.dumps(payload)); return r.states
s_ = press({"action": "rotate_right", "action_step_size": 30}); check("rotate right with step size -> +30", s_["lastAction"] == "rotate_right" and s_["actionStep"] == 30.0 and json.loads(s_["actionDetail"]) == {"action_step_size": 30}, s_)
s_ = press({"action": "brightness_step_down", "action_step_size": 50}); check("brightness step down -> -50", s_["actionStep"] == -50.0)
s_ = press({"action": "rotate_counterclockwise"}); check("counter-clockwise without size -> -1", s_["actionStep"] == -1.0)
s_ = press({"action": "rotate_clockwise", "action_rate": 12}); check("clockwise with rate -> +12", s_["actionStep"] == 12.0)
s_ = press({"action": "single"}); check("plain button press -> step 0, time recorded", s_["actionStep"] == 0.0 and s_["lastActionTime"] != "" and s_["actionDetail"] == "")

# ======================= two Zigbee2MQTT networks
e = mk({"z2mExtraBases": "zigbee2mqtt2"}); p = e.p
check("extra base topic creates a second instance + subscription", "zigbee2mqtt2" in p.z2m_extra and "zigbee2mqtt2/bridge/#" in e.subs)
e.publish("zigbee2mqtt/bridge/state", json.dumps({"state": "online"}), retain=True); e.publish("zigbee2mqtt2/bridge/state", json.dumps({"state": "offline"}), retain=True)
bridges = ind.devices.iter("self.mqttZ2MBridge"); byname = {d.name: d for d in bridges}
check("each network gets its own bridge device", set(byname) == {"Zigbee2MQTT", "Zigbee2MQTT (zigbee2mqtt2)"}, set(byname))
check("status tracked separately", byname["Zigbee2MQTT"].states["status"] == "online" and byname["Zigbee2MQTT (zigbee2mqtt2)"].states["status"] == "offline")
check("bridge remembers its base topic", byname["Zigbee2MQTT (zigbee2mqtt2)"].pluginProps.get("baseTopic") == "zigbee2mqtt2")
e.log.clear(); p.actionZ2MPermitJoin(types.SimpleNamespace(props={"seconds": "60"}), byname["Zigbee2MQTT (zigbee2mqtt2)"])
check("pairing action goes to the right network", e.log[-1][0] == "zigbee2mqtt2/bridge/request/permit_join" and e.log[-1][1] == '{"time": 60}', e.log[-1])
p.actionZ2MPermitJoin(types.SimpleNamespace(props={"seconds": "60"}), byname["Zigbee2MQTT"]); check("...and the first network still works", e.log[-1][0] == "zigbee2mqtt/bridge/request/permit_join")
e.publish("zigbee2mqtt2/bridge/devices", json.dumps([{"type": "Router", "friendly_name": "far_plug", "definition": {"vendor": "IKEA", "model": "E1"}, "power_source": "Mains (single phase)"}]))
check("device list is per network", p.z2m_extra["zigbee2mqtt2"].devices[0]["friendly_name"] == "far_plug" and p.z2m.devices == [])
check("each network has its own backup folder", p.z2m_extra["zigbee2mqtt2"].root() != p.z2m.root() and "zigbee2mqtt2" in p.z2m_extra["zigbee2mqtt2"].root())
records.clear(); p.menuZ2MDevices(); check("'Show Zigbee Devices' summarises the list", any("far_plug: Router, IKEA E1, Mains" in m for l, m in records), records[-2:])
p.pluginPrefs["z2mExtraBases"] = ""; p._z2m_sync_extras(); check("an extra network with a bridge device is kept when removed from settings", "zigbee2mqtt2" in p.z2m_extra)

# ======================= firmware updates
e = mk(); p = e.p; p.fw.spacing = 0
e.publish("zigbee2mqtt/bridge/state", json.dumps({"state": "online"}), retain=True)
br = ind.devices.iter("self.mqttZ2MBridge")[0]
disc(e, "switch", "sw", "Switch", "bulb", "z_bulb", command_topic="zigbee2mqtt/bulb/set", state_topic="zigbee2mqtt/bulb", value_template="{{ value_json.state }}")
bulb = e.dev("bulb Switch")
upd = {"name": "Firmware", "unique_id": "z_bulb_update", "device": {"identifiers": ["z_bulb"], "name": "bulb"}, "device_class": "firmware", "entity_category": "config",
       "state_topic": "zigbee2mqtt/bulb", "value_template": "{{ value_json['update']['installed_version'] }}",
       "latest_version_topic": "zigbee2mqtt/bulb", "latest_version_template": "{{ value_json['update']['latest_version'] }}",
       "command_topic": "zigbee2mqtt/bridge/request/device/ota_update/update", "payload_install": '{"id": "bulb"}'}
names_before = len(ind.devices)
e.publish("homeassistant/update/z_bulb/update/config", json.dumps(upd), retain=True)
check("update entities do NOT become Indigo devices", len(ind.devices) == names_before)
def fw_trig(id_, when, dev=""):
    t = types.SimpleNamespace(id=id_, pluginTypeId="firmwareUpdate", pluginProps={"when": when, "zigbeeDevice": dev}); p.triggerStartProcessing(t); return t
fw_trig(31, "available"); fw_trig(32, "started"); fw_trig(33, "finished"); fw_trig(34, "available", "other_device")
e.publish("zigbee2mqtt/bulb", json.dumps({"state": "ON", "update": {"state": "idle", "installed_version": 100, "latest_version": 100}}))
check("idle -> 'up to date' on the main device", bulb.states["firmwareStatus"] == "up to date" and bulb.states["firmwareInstalled"] == "100")
ind.trigger.executed.clear()
e.publish("zigbee2mqtt/bulb", json.dumps({"update": {"state": "available", "installed_version": 100, "latest_version": 120}}))
check("available -> status, versions, event", bulb.states["firmwareStatus"] == "update available" and bulb.states["firmwareLatest"] == "120" and ind.trigger.executed == [31], (bulb.states, ind.trigger.executed))
check("bridge summary: count + list", br.states["updatesAvailable"] == 1 and "bulb (100->120)" in br.states["updateList"], br.states)
ind.trigger.executed.clear(); e.publish("zigbee2mqtt/bulb", json.dumps({"update": {"state": "updating", "progress": 42, "installed_version": 100, "latest_version": 120}}))
check("updating shows progress + 'started' event", bulb.states["firmwareStatus"] == "updating 42%" and ind.trigger.executed == [32], (bulb.states["firmwareStatus"], ind.trigger.executed))
check("an update in progress is not counted as pending", br.states["updatesAvailable"] == 0)
ind.trigger.executed.clear(); e.publish("zigbee2mqtt/bulb", json.dumps({"update": {"state": "idle", "installed_version": 120, "latest_version": 120}}))
check("finished -> up to date + 'finished' event", bulb.states["firmwareStatus"] == "up to date" and bulb.states["firmwareInstalled"] == "120" and ind.trigger.executed == [33], ind.trigger.executed)
# restarts/retained values never fire events
ind.trigger.executed.clear(); p.fw.ents["z_bulb_update"]["prev_status"] = None
e.pending.append(("zigbee2mqtt/bulb", json.dumps({"update": {"state": "available", "installed_version": 120, "latest_version": 130}}).encode(), True)); e.drain()
check("retained/first sighting does not fire events but still records state", ind.trigger.executed == [] and bulb.states["firmwareStatus"] == "update available")
# robustness: odd / unknown payload shapes
for bad in ("not json at all", "{}", '{"update": "weird"}', "null", ""):
    e.publish("zigbee2mqtt/bulb", bad)
check("garbage payloads are survived", True)
# other payload styles
cfg2 = {"name": "Firmware", "unique_id": "esp_fw", "device": {"identifiers": ["esp1"], "name": "esp device"}, "state_topic": "esp/fw", "latest_version_topic": "esp/fw/latest", "command_topic": "esp/fw/install", "payload_install": "INSTALL"}
disc(e, "sensor", "x", "Temp", "esp device", "esp1", value_template="{{ value }}")
e.publish("homeassistant/update/esp1/fw/config", json.dumps(cfg2), retain=True)
e.publish("esp/fw", "1.0"); e.publish("esp/fw/latest", "1.1"); esp = e.dev("esp device Temp")
check("plain-text version topics (ESPHome style)", esp.states["firmwareStatus"] == "update available" and esp.states["firmwareInstalled"] == "1.0" and esp.states["firmwareLatest"] == "1.1", esp.states)
e.log.clear(); check("install uses the entity's own command + payload", p.fw.install("esp device") and ("esp/fw/install", "INSTALL", False) in e.log)
cfg3 = {"name": "Firmware", "unique_id": "flat_fw", "device": {"identifiers": ["flat1"], "name": "flat"}, "state_topic": "flat/state"}
e.publish("homeassistant/update/flat1/fw/config", json.dumps(cfg3), retain=True); e.publish("flat/state", json.dumps({"installed_version": "2.0", "latest_version": "2.1", "in_progress": True, "update_percentage": 7}))
check("flat JSON style with progress, no Indigo device is fine", p.fw.status_text(p.fw.ents["flat_fw"]) == "updating 7%")
# install / check against Zigbee2MQTT
e.publish("zigbee2mqtt/bulb", json.dumps({"update": {"state": "available", "installed_version": 120, "latest_version": 130}}))
e.log.clear(); records.clear(); ok_ = p.fw.install("bulb")
check("install publishes the entity's payload to the OTA topic", ok_ and ("zigbee2mqtt/bridge/request/device/ota_update/update", '{"id": "bulb"}', False) in e.log, e.log[-2:])
check("install warns about duration", any("up to an hour" in m for l, m in records))
check("install of an unknown device fails cleanly", p.fw.install("nope") is False)
p.fw.ents["z_bulb_update"]["status"] = "updating"; check("no second install while updating", p.fw.install("bulb") is False); p.fw.ents["z_bulb_update"]["status"] = "update available"
res = p.validateActionConfigUi({"zigbeeDevice": "bulb", "confirm": False}, "z2mFirmwareInstall", br.id); check("install action needs the confirm box", res[0] is False and "confirm" in res[2])
res = p.validateActionConfigUi({"zigbeeDevice": "", "confirm": True}, "z2mFirmwareInstall", br.id); check("...and a device", res[0] is False and "zigbeeDevice" in res[2])
check("valid install action accepted", p.validateActionConfigUi({"zigbeeDevice": "bulb", "confirm": True}, "z2mFirmwareInstall", br.id)[0] is True)
e.log.clear(); p.actionZ2MFirmwareInstall(types.SimpleNamespace(props={"zigbeeDevice": "bulb"}), br); check("install action works", any("ota_update/update" in t_ for t_, pl, r in e.log))
# check-all: sequential, skips offline, only Zigbee2MQTT entities
p.avail[bulb.id] = {"zigbee2mqtt/bulb/availability": False}; e.log.clear()
disc(e, "switch", "sw2", "Switch", "lamp2", "z_lamp2", command_topic="zigbee2mqtt/lamp2/set")
e.publish("homeassistant/update/z_lamp2/update/config", json.dumps({**upd, "unique_id": "z_lamp2_update", "device": {"identifiers": ["z_lamp2"], "name": "lamp2"}, "payload_install": '{"id": "lamp2"}'}), retain=True)
e.log.clear(); check("check starts", p.fw.check(None) is True)
for _ in range(200):
    if not p.fw.checking: break
    time.sleep(0.01)
sent = [json.loads(pl)["id"] for t_, pl, r in e.log if t_.endswith("ota_update/check")]
check("every online Zigbee device is checked, offline ones skipped, ESPHome-style ones ignored", sent == ["lamp2"], sent)
p.avail.pop(bulb.id)
e.log.clear(); p.fw.check(None, name="bulb")
for _ in range(200):
    if not p.fw.checking: break
    time.sleep(0.01)
check("a single device can be checked", [json.loads(pl)["id"] for t_, pl, r in e.log if t_.endswith("ota_update/check")] == ["bulb"])
records.clear(); e.publish("zigbee2mqtt/bridge/response/device/ota_update/check", json.dumps({"data": {"id": "bulb", "updateAvailable": True}, "status": "ok"}))
check("check response: update available", any("update available for \"bulb\"" in m for l, m in records))
records.clear(); e.publish("zigbee2mqtt/bridge/response/device/ota_update/check", json.dumps({"data": {"id": "tag"}, "status": "error", "error": "Failed to check (Device didn't respond to OTA request)"}))
check("check response: failure explained", any(l == "WARNING" and "didn't respond" in m for l, m in records), records)
records.clear(); e.publish("zigbee2mqtt/bridge/response/device/ota_update/update", json.dumps({"data": {"id": "bulb"}, "status": "error", "error": "Update failed (timeout)"}))
check("update response: failure logged as error", any(l == "ERROR" and "timeout" in m for l, m in records))
# lists / reports / removal
check("pickers: only updatable Zigbee devices", [n for n, _ in p.firmwareInstallList(targetId=br.id)] == ["bulb"] and ("", "- All devices -") == p.firmwareCheckList(targetId=br.id)[0])
check("event picker lists devices", ("bulb", "bulb") in p.firmwareEventDevices())
records.clear(); p.menuFirmwareShow(); p.menuFirmwareDiag(); check("report + diagnostic menus run", any("Firmware: bulb" in m for l, m in records) and any("Firmware entity" in m for l, m in records))
e.publish("homeassistant/update/z_bulb/update/config", "", retain=True)
check("clearing the discovery config removes the entity and its topics", "z_bulb_update" not in p.fw.ents and not any(u == "z_bulb_update" for ents_ in p.v_topic_map.values() for _, u, _ in ents_))
check("bridge summary refreshed", br.states["updatesAvailable"] == 1 or br.states["updatesAvailable"] == 0)
print(f"\n{ok} passed, {fail} failed"); sys.exit(1 if fail else 0)
