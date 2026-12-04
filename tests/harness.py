"""Fake `indigo` + in-memory loopback broker driving the real plugin code."""
import collections, itertools, json, logging, os, sys, tempfile, types

logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "MQTT Discovery.indigoPlugin", "Contents", "Server Plugin"))
ind = types.ModuleType("indigo")
class E:
    def __init__(s, n): s.n = n
    def __repr__(s): return s.n
def enum(p, *names): return types.SimpleNamespace(**{n: E(f"{p}.{n}") for n in names})
ind.kDeviceAction = enum("da", "TurnOn", "TurnOff", "Toggle", "SetBrightness", "BrightenBy", "DimBy", "SetColorLevels", "RequestStatus")
ind.kSpeedControlAction = enum("sc", "SetSpeedLevel", "SetSpeedIndex", "IncreaseSpeedIndex", "DecreaseSpeedIndex")
ind.kHvacMode = enum("hvac", "Off", "Heat", "Cool", "HeatCool", "ProgramHeat", "ProgramCool")
ind.kFanMode = enum("fan", "Auto", "AlwaysOn")
ind.kThermostatAction = enum("ta", "SetHvacMode", "SetFanMode", "SetHeatSetpoint", "SetCoolSetpoint", "IncreaseHeatSetpoint",
                             "DecreaseHeatSetpoint", "IncreaseCoolSetpoint", "DecreaseCoolSetpoint", "RequestStatusAll")
ind.kProtocol = types.SimpleNamespace(Plugin="Plugin")
ind.kStateImageSel = types.SimpleNamespace()
ind.kSensorDeviceSubType = enum("sub", "DoorWindow", "Humidity", "Illuminance", "Motion", "Presence", "Pressure", "Tamper", "Temperature", "Vibration")
ind.kRelayDeviceSubType = enum("rsub", "Outlet", "Switch")
ind.kDimmerDeviceSubType = enum("dsub", "Dimmer", "ColorDimmer", "Blind")
ind.Dict, ind.List = dict, list
class Dev: pass
class RelayDevice(Dev): pass
class DimmerDevice(Dev): pass
class SensorDevice(Dev): pass
class ThermostatDevice(Dev): pass
class SpeedControlDevice(Dev): pass
class CustomDevice(Dev): pass
ind.RelayDevice, ind.DimmerDevice, ind.SensorDevice = RelayDevice, DimmerDevice, SensorDevice
ind.ThermostatDevice, ind.SpeedControlDevice = ThermostatDevice, SpeedControlDevice
PID = "com.durosity.indigoplugin.mqttdiscovery"
TYPES = {"mqttSwitch": RelayDevice, "mqttButton": RelayDevice, "mqttLock": RelayDevice, "mqttDimmer": DimmerDevice,
         "mqttCover": DimmerDevice, "mqttFan": SpeedControlDevice, "mqttSensor": SensorDevice,
         "mqttBinarySensor": SensorDevice, "mqttClimate": ThermostatDevice}
_ids = itertools.count(1000)
class DevStore(dict):
    def iter(self, flt=None):
        out = list(self.values())
        if flt == "self": out = [d for d in out if d.pluginId == PID]
        elif flt and flt.startswith("self."): out = [d for d in out if d.pluginId == PID and d.deviceTypeId == flt[5:]]
        return out
    def __iter__(self): return iter(list(self.values()))
    def __getitem__(self, k):
        if isinstance(k, str):
            for d in self.values():
                if d.name == k: return d
            raise KeyError(k)
        return dict.__getitem__(self, k)
    def subscribeToChanges(self): pass
    folders = {}
    class folder:
        @staticmethod
        def create(name):
            f = types.SimpleNamespace(id=len(DevStore.folders) + 1, name=name); DevStore.folders[name] = f; return f
ind.devices = DevStore()
STATES = {"onOffState": False, "brightnessLevel": 0, "available": True, "rawValue": "", "attributes": "", "coverState": "",
          "lockState": "", "presetMode": "", "hvacAction": "", "value": "", "numberValue": 0.0, "sensorValue": 0.0,
          "speedLevel": 0, "speedIndex": 0, "temperatureInput1": 0.0, "humidityInput1": 0.0, "setpointHeat": 0.0,
          "setpointCool": 0.0, "hvacOperationMode": ind.kHvacMode.Off, "hvacFanMode": ind.kFanMode.Auto,
          "hvacHeaterIsOn": False, "hvacCoolerIsOn": False, "payload": "", "topic": "",
          "lastSeen": "", "linkQuality": 0, "firmwareStatus": "", "firmwareInstalled": "", "firmwareLatest": "",
          "lastAction": "", "lastActionTime": "", "actionDetail": "", "actionStep": 0.0}
NEW_STATES = ["lastSeen", "linkQuality", "firmwareStatus", "firmwareInstalled", "firmwareLatest", "lastAction", "lastActionTime", "actionDetail", "actionStep"]
BRIDGE_STATES = {"status": "", "process": "", "version": "", "coordinator": "", "deviceCount": 0, "permitJoin": False,
                 "lastJoined": "", "lastEvent": "", "lastBackup": "", "latestVersion": "", "updateAvailable": False, "updatesAvailable": 0, "updateList": ""}
def make_dev(cls, name, type_id, props, plugin_id, states=None, legacy=False):
    d = cls(); d.id = next(_ids); d.name = name; d.deviceTypeId = type_id; d._props = dict(props)
    d.pluginId = plugin_id; d.enabled = True; d.errorState = ""; d.model = "Test"
    d.states = dict(BRIDGE_STATES) if type_id == "mqttZ2MBridge" else dict(STATES)
    if props.get("SupportsRGB"): d.states.update(redLevel=0.0, greenLevel=0.0, blueLevel=0.0)
    if props.get("SupportsWhiteTemperature"): d.states["whiteTemperature"] = 0
    if props.get("SupportsBatteryLevel"): d.states["batteryLevel"] = 0
    if legacy:
        for k in NEW_STATES + ["updatesAvailable", "updateList"]: d.states.pop(k, None)
    if states: d.states.update(states)
    d.subType = None; d.replaced = 0; d.state_refreshes = 0
    d.supportsRGB = bool(props.get("SupportsRGB")); d.supportsWhiteTemperature = bool(props.get("SupportsWhiteTemperature"))
    d.supportsSensorValue = bool(props.get("SupportsSensorValue"))
    return d
Dev.pluginProps = property(lambda s: dict(s._props))
for a, k in (("brightness", "brightnessLevel"), ("onState", "onOffState"), ("sensorValue", "sensorValue"), ("speedLevel", "speedLevel"),
             ("heatSetpoint", "setpointHeat"), ("coolSetpoint", "setpointCool"), ("hvacMode", "hvacOperationMode"),
             ("hvacHeaterIsOn", "hvacHeaterIsOn"), ("hvacCoolerIsOn", "hvacCoolerIsOn")):
    setattr(Dev, a, property(lambda s, k=k: s.states[k]))
Dev.temperatures = property(lambda s: [s.states["temperatureInput1"]])
def u1(s, k, v, uiValue=None, decimalPlaces=None):
    if k not in s.states: raise KeyError(f"state {k} not defined on {s.name} ({s.deviceTypeId})")
    s.states[k] = v
    if k == "brightnessLevel" and isinstance(s, DimmerDevice): s.states["onOffState"] = v > 0
Dev.updateStateOnServer = u1
Dev.updateStatesOnServer = lambda s, l: [u1(s, x["key"], x["value"]) for x in l]
Dev.setErrorStateOnServer = lambda s, m: setattr(s, "errorState", m or "")
Dev.updateStateImageOnServer = lambda s, i: None
def rp(s, p):
    s._props = dict(p); s.prop_replacements = getattr(s, "prop_replacements", 0) + 1
    if p.get("SupportsBatteryLevel") and "batteryLevel" not in s.states: s.states["batteryLevel"] = 0  # Indigo adds the state
Dev.replacePluginPropsOnServer = rp
Dev.replaceOnServer = lambda s: setattr(s, "replaced", s.replaced + 1)
def slc(s):
    s.state_refreshes += 1
    for k in NEW_STATES + (["updatesAvailable", "updateList"] if s.deviceTypeId == "mqttZ2MBridge" else []):
        s.states.setdefault(k, BRIDGE_STATES.get(k, STATES.get(k)))
Dev.stateListOrDisplayStateIdChanged = slc
class Devs:
    calls = []
    @staticmethod
    def create(protocol, name, description, pluginId, deviceTypeId, props, folder):
        cls = TYPES.get(deviceTypeId, CustomDevice)
        d = make_dev(cls, name, deviceTypeId, props, pluginId); ind.devices[d.id] = d; return d
    @staticmethod
    def delete(d): ind.devices.pop(d.id, None)
    @staticmethod
    def turnOn(d, **k): d.states["onOffState"] = True; Devs.calls.append(("on", d.name))
    @staticmethod
    def turnOff(d, **k): d.states["onOffState"] = False; Devs.calls.append(("off", d.name))
ind.device = Devs
ind.dimmer = types.SimpleNamespace(setBrightness=lambda d, value: Devs.calls.append(("bri", d.name, value)),
                                   setColorLevels=lambda d, **k: Devs.calls.append(("color", d.name, k)))
ind.speedcontrol = types.SimpleNamespace(setSpeedLevel=lambda d, value: Devs.calls.append(("speed", d.name, value)))
ind.thermostat = types.SimpleNamespace(setHvacMode=lambda d, value: Devs.calls.append(("mode", d.name, value)),
                                       setHeatSetpoint=lambda d, value: Devs.calls.append(("heat", d.name, value)),
                                       setCoolSetpoint=lambda d, value: Devs.calls.append(("cool", d.name, value)))
ind.actionGroups = {7: types.SimpleNamespace(id=7, name="Goodnight")}
ind.actionGroup = types.SimpleNamespace(execute=lambda i: Devs.calls.append(("ag", i)))
ind.trigger = types.SimpleNamespace(executed=[], execute=lambda t: ind.trigger.executed.append(t.id))
TMP = tempfile.mkdtemp(prefix="indigo_")
ind.server = types.SimpleNamespace(getInstallFolderPath=lambda: TMP)
class PluginBase:
    class StopThread(Exception): pass
    def __init__(self, pluginId, pluginDisplayName, pluginVersion, pluginPrefs, **kw):
        self.pluginId, self.pluginPrefs = pluginId, dict(pluginPrefs)
        self.logger = logging.getLogger("plugin"); self.indigo_log_handler = logging.StreamHandler()
    def substitute(self, s): return s
    def sleep(self, s): pass
    def deviceUpdated(self, a, b): pass
    def deviceDeleted(self, d): pass
ind.PluginBase = PluginBase
sys.modules["indigo"] = ind

def match(flt, topic):
    f, t = flt.split("/"), topic.split("/")
    for i, p in enumerate(f):
        if p == "#": return True
        if i >= len(t): return False
        if p != "+" and p != t[i]: return False
    return len(f) == len(t)
import plugin as P
class Env:
    def __init__(self, prefs=None):
        base = {"brokerHost": "x", "brokerPort": "1883", "discoveryPrefix": "homeassistant", "folderName": "MQTT Discovery",
                "skipDisabled": True, "exportBaseTopic": "indigo", "exportRetain": True, "z2mMode": "external"}
        base.update(prefs or {})
        self.p = P.Plugin(PID, "MQTT Discovery", "1.00.0", base)
        self.retained, self.subs, self.log, self.pending, self.draining = {}, set(), [], collections.deque(), False
        self.p.connected = True; self.p.client = object()
        self.p._publish = self.publish; self.p._subscribe = self.subscribe
    def drain(self):
        if self.draining: return
        self.draining = True
        try:
            while self.pending:
                t, pl, rt = self.pending.popleft()
                if any(match(s, t) for s in self.subs): self.p._handle_message(t, pl, rt)
        finally: self.draining = False
    def publish(self, topic, payload, retain=False, qos=0, live=True):
        pl = payload.encode() if isinstance(payload, str) else payload
        self.log.append((topic, pl.decode(), retain))
        if retain:
            if pl: self.retained[topic] = pl
            else: self.retained.pop(topic, None)
        self.pending.append((topic, pl, False)); self.drain(); return True
    def subscribe(self, topics):
        for t in [t for t in topics if t and t not in self.p.subscribed]:
            self.p.subscribed.add(t); self.subs.add(t)
            for rt, rp in list(self.retained.items()):
                if match(t, rt): self.pending.append((rt, rp, True))
        self.drain()
    def dev(self, name): return ind.devices[name]
    def cmd(self, name, action_name, value=None, container="kDeviceAction"):
        d = self.dev(name)
        a = types.SimpleNamespace(deviceAction=getattr(getattr(ind, container), action_name), actionValue=value)
        self.p.actionControlDevice(a, d); self.drain(); return d
