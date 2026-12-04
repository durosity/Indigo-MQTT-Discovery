# -*- coding: utf-8 -*-
"""Built-in virtual MQTT device. Lets you test every supported entity type with only a broker."""
import json
import random

BASE = "indigodemo"
DEV = {"identifiers": ["mqttdemo"], "name": "Demo", "manufacturer": "Durosity",
       "model": "Virtual test device", "sw_version": "1.0"}
ORIGIN = {"name": "MQTT Discovery Demo"}


def _c(obj, name, **kw):
    cfg = {"name": name, "unique_id": f"mqttdemo_{obj}", "availability_topic": f"{BASE}/status",
           "device": DEV, "origin": ORIGIN}
    cfg.update(kw)
    return cfg


def entities():
    """(component, object_id, config) for every demo entity."""
    b = BASE
    return [
        ("switch", "switch", _c("switch", "Switch", state_topic=f"{b}/switch/state", command_topic=f"{b}/switch/set")),
        ("light", "rgb", _c("rgb", "RGB Light", schema="json", brightness=True,
                            supported_color_modes=["rgb", "color_temp"],
                            state_topic=f"{b}/rgb/state", command_topic=f"{b}/rgb/set")),
        ("light", "lamp", _c("lamp", "Lamp", state_topic=f"{b}/lamp/state", command_topic=f"{b}/lamp/set",
                             brightness_state_topic=f"{b}/lamp/brightness", brightness_command_topic=f"{b}/lamp/brightness/set")),
        ("sensor", "temperature", _c("temperature", "Temperature", state_topic=f"{b}/env/state", device_class="temperature",
                                     unit_of_measurement="°C", value_template="{{ value_json.temperature }}")),
        ("sensor", "humidity", _c("humidity", "Humidity", state_topic=f"{b}/env/state", device_class="humidity",
                                  unit_of_measurement="%", value_template="{{ value_json.humidity }}")),
        ("sensor", "battery", _c("battery", "Battery", state_topic=f"{b}/env/state", device_class="battery",
                                 unit_of_measurement="%", entity_category="diagnostic",
                                 value_template="{{ value_json.battery }}")),
        ("sensor", "presses", _c("presses", "Button Presses", state_topic=f"{b}/presses")),
        ("binary_sensor", "motion", _c("motion", "Motion", state_topic=f"{b}/motion/state", device_class="motion")),
        ("device_tracker", "tracker", _c("tracker", "Phone", state_topic=f"{b}/tracker/state")),
        ("climate", "climate", _c("climate", "Thermostat", modes=["off", "heat", "cool", "heat_cool"],
                                  fan_modes=["auto", "low", "high"],
                                  mode_state_topic=f"{b}/climate/mode", mode_command_topic=f"{b}/climate/mode/set",
                                  temperature_state_topic=f"{b}/climate/target", temperature_command_topic=f"{b}/climate/target/set",
                                  current_temperature_topic=f"{b}/climate/current", current_humidity_topic=f"{b}/climate/humidity",
                                  action_topic=f"{b}/climate/action", fan_mode_state_topic=f"{b}/climate/fan",
                                  fan_mode_command_topic=f"{b}/climate/fan/set", temperature_unit="C")),
        ("cover", "cover", _c("cover", "Blind", device_class="blind", command_topic=f"{b}/cover/set",
                              state_topic=f"{b}/cover/state", position_topic=f"{b}/cover/position",
                              set_position_topic=f"{b}/cover/position/set")),
        ("fan", "fan", _c("fan", "Fan", command_topic=f"{b}/fan/set", state_topic=f"{b}/fan/state",
                          percentage_command_topic=f"{b}/fan/percentage/set", percentage_state_topic=f"{b}/fan/percentage",
                          preset_modes=["eco", "sleep"], preset_mode_command_topic=f"{b}/fan/preset/set",
                          preset_mode_state_topic=f"{b}/fan/preset")),
        ("lock", "lock", _c("lock", "Door Lock", command_topic=f"{b}/lock/set", state_topic=f"{b}/lock/state")),
        ("number", "number", _c("number", "Target Level", command_topic=f"{b}/number/set", state_topic=f"{b}/number",
                                min=0, max=100, step=5, unit_of_measurement="%")),
        ("select", "select", _c("select", "Mode", command_topic=f"{b}/select/set", state_topic=f"{b}/select",
                                options=["Eco", "Comfort", "Boost"])),
        ("text", "text", _c("text", "Message", command_topic=f"{b}/text/set", state_topic=f"{b}/text")),
        ("button", "button", _c("button", "Press Me", command_topic=f"{b}/button/set", payload_press="PRESS")),
        ("scene", "scene", _c("scene", "Scene", command_topic=f"{b}/scene/set", payload_on="ON")),
    ]


class DemoSim:
    """Acts like a real device: answers commands by publishing state back."""

    def __init__(self, plugin):
        self.p = plugin
        self.active = False
        self.presses = 0
        self.s = {"rgb": {"state": "OFF", "brightness": 255, "color_mode": "color_temp", "color_temp": 300},
                  "lamp": ("OFF", 255), "mode": "off", "target": 21.0, "fan": "auto", "cover": 100, "temp": 20.5}

    def _pub(self, rel, payload, retain=True):
        self.p._publish(f"{BASE}/{rel}", payload if isinstance(payload, str) else json.dumps(payload), retain=retain)

    def start(self):
        prefix = self.p._prefix()
        self._pub("status", "online")
        for comp, obj, cfg in entities():
            self.p._publish(f"{prefix}/{comp}/mqttdemo/{obj}/config", json.dumps(cfg), retain=True)
        self.p._subscribe([f"{BASE}/#"])
        self.active = True
        self._initial()
        self.p.logger.info("Demo entities published - devices will appear shortly")

    def stop(self):
        prefix = self.p._prefix()
        for comp, obj, _ in entities():
            self.p._publish(f"{prefix}/{comp}/mqttdemo/{obj}/config", "", retain=True)
        self.active = False
        self.p.logger.info("Demo entity discovery configs cleared (devices stay in Indigo until deleted)")

    def _initial(self):
        self._pub("switch/state", "OFF")
        self._pub("rgb/state", self.s["rgb"])
        self._pub("lamp/state", "OFF")
        self._pub("lamp/brightness", "255")
        self._pub("motion/state", "OFF")
        self._pub("tracker/state", "home")
        self._pub("climate/mode", "off")
        self._pub("climate/target", "21")
        self._pub("climate/current", "20.5")
        self._pub("climate/humidity", "45")
        self._pub("climate/action", "off")
        self._pub("climate/fan", "auto")
        self._pub("cover/state", "open")
        self._pub("cover/position", "100")
        self._pub("fan/state", "OFF")
        self._pub("fan/percentage", "0")
        self._pub("fan/preset", "eco")
        self._pub("lock/state", "LOCKED")
        self._pub("number", "50")
        self._pub("select", "Eco")
        self._pub("text", "Hello from the demo device")
        self._pub("presses", "0")
        self.tick()

    def toggle_availability(self, online):
        self._pub("status", "online" if online else "offline")

    def tick(self):
        self.s["temp"] = round(self.s["temp"] + random.uniform(-0.3, 0.3), 1)
        self._pub("env/state", {"temperature": self.s["temp"], "humidity": random.randint(40, 55),
                                "battery": random.randint(85, 100)})
        self._pub("motion/state", random.choice(["ON", "OFF", "OFF"]))

    def handle(self, topic, text):
        if not (self.active and topic.startswith(BASE + "/") and topic.endswith("/set")):
            return False
        rel, text = topic[len(BASE) + 1:-4], text.strip()
        s = self.s
        if rel in ("switch", "scene"):
            if rel == "switch":
                self._pub("switch/state", text.upper())
        elif rel == "rgb":
            data = json.loads(text)
            s["rgb"].update({k: v for k, v in data.items() if k in ("state", "brightness", "color", "color_temp")})
            if "color" in data:
                s["rgb"]["color_mode"] = "rgb"
            elif "color_temp" in data:
                s["rgb"]["color_mode"] = "color_temp"
            self._pub("rgb/state", s["rgb"])
        elif rel == "lamp":
            self._pub("lamp/state", text.upper())
        elif rel == "lamp/brightness":
            self._pub("lamp/brightness", text)
            self._pub("lamp/state", "ON" if int(float(text)) > 0 else "OFF")
        elif rel == "climate/mode":
            s["mode"] = text
            self._pub("climate/mode", text)
            self._pub("climate/action", {"heat": "heating", "cool": "cooling"}.get(text, "off" if text == "off" else "idle"))
        elif rel == "climate/target":
            self._pub("climate/target", text)
        elif rel == "climate/fan":
            self._pub("climate/fan", text)
        elif rel == "cover":
            if text.upper() in ("OPEN", "CLOSE"):
                pos = 100 if text.upper() == "OPEN" else 0
                self._pub("cover/state", "open" if pos else "closed")
                self._pub("cover/position", str(pos))
        elif rel == "cover/position":
            self._pub("cover/position", text)
            self._pub("cover/state", "open" if int(float(text)) > 0 else "closed")
        elif rel == "fan":
            self._pub("fan/state", text.upper())
            if text.upper() == "OFF":
                self._pub("fan/percentage", "0")
        elif rel == "fan/percentage":
            self._pub("fan/percentage", text)
            self._pub("fan/state", "ON" if int(float(text)) > 0 else "OFF")
        elif rel == "fan/preset":
            self._pub("fan/preset", text)
        elif rel == "lock":
            up = text.upper()
            self._pub("lock/state", "LOCKED" if up == "LOCK" else "UNLOCKED")
        elif rel in ("number", "select", "text"):
            self._pub(rel, text)
        elif rel == "button":
            self.presses += 1
            self._pub("presses", str(self.presses))
        return True
