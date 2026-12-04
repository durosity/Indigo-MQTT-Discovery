import os
import sys, types, json; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import *
ok = fail = 0
def check(l, c, x=""):
    global ok, fail
    if c: ok += 1; print("  PASS", l)
    else: fail += 1; print("  FAIL", l, x)
env = Env(); p = env.p; p._on_connected(); p.demo.start(); env.drain()
names = {d.name: d for d in ind.devices.values() if d.pluginId == PID}
check("demo creates 18 devices", len(names) == 18, len(names))
env.cmd("Demo Switch", "TurnOn"); check("switch round trip", names["Demo Switch"].states["onOffState"])
env.cmd("Demo RGB Light", "SetBrightness", 50); check("rgb light brightness", names["Demo RGB Light"].states["brightnessLevel"] == 50)
cl = names["Demo Thermostat"]; K = ind.kThermostatAction
p.actionControlThermostat(types.SimpleNamespace(thermostatAction=K.SetHvacMode, actionMode=ind.kHvacMode.Heat), cl); env.drain()
check("thermostat mode+heating", cl.states["hvacOperationMode"] == ind.kHvacMode.Heat and cl.states["hvacHeaterIsOn"])
env.cmd("Demo Blind", "SetBrightness", 30); check("cover position", names["Demo Blind"].states["brightnessLevel"] == 30)
env.cmd("Demo Fan", "SetSpeedLevel", 66, "kSpeedControlAction"); check("fan", names["Demo Fan"].states["speedLevel"] == 66)
env.cmd("Demo Door Lock", "TurnOff"); check("lock", names["Demo Door Lock"].states["lockState"] == "unlocked")
env.p.demo.toggle_availability(False); env.drain(); check("availability", names["Demo Switch"].errorState == "unavailable")
env.p.demo.toggle_availability(True); env.drain(); check("availability restored", names["Demo Switch"].errorState == "")
# demo battery entity: diagnostic, same device as the other demo entities -> battery should roll up to a parent
bat = names["Demo Battery"]
check("demo battery value arrived", bat.states["sensorValue"] > 0)
for d in names.values():
    if d.pluginProps.get("SupportsBatteryLevel"): p._process(("battery_sync", d.id))   # the 3s safety re-sync
parents = [d for d in names.values() if d.states.get("batteryLevel")]
check("battery shown natively on exactly one demo device", len(parents) == 1, [d.name for d in parents])
print(f"\n{ok} passed, {fail} failed"); sys.exit(1 if fail else 0)
