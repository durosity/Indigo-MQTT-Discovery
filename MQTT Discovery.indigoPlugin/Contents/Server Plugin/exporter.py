# -*- coding: utf-8 -*-
"""Indigo -> MQTT: publish Indigo devices/action groups via Home Assistant discovery."""
import json

import indigo

from mqttutil import ORIGIN_NAME

ORIGIN = {"name": ORIGIN_NAME, "support_url": "https://github.com/durosity/Indigo-MQTT-Discovery"}


class Exporter:
    def __init__(self, plugin):
        self.p = plugin
        self.selected = {}   # exporter dev id -> {"devices": set, "groups": set}
        self.entities = {}   # exporter dev id -> {key: discovery_topic}
        self.last = {}       # state topic -> last payload (dedupe)

    # ------------------------------------------------------------- helpers
    @property
    def base(self):
        return (self.p.pluginPrefs.get("exportBaseTopic") or "indigo").strip().strip("/")

    @property
    def retain(self):
        return bool(self.p.pluginPrefs.get("exportRetain", True))

    def _fahrenheit(self):
        return bool(self.p.pluginPrefs.get("convertToFahrenheit", False))

    def active_ids(self):
        ids = set()
        for sel in self.selected.values():
            ids |= sel["devices"]
        return ids

    @staticmethod
    def _kind(dev):
        for kind, cls in (("dimmer", "DimmerDevice"), ("relay", "RelayDevice"),
                          ("sensor", "SensorDevice"), ("thermostat", "ThermostatDevice"),
                          ("fan", "SpeedControlDevice")):
            c = getattr(indigo, cls, None)
            if c is not None and isinstance(dev, c):
                return kind
        return None

    def subscription_topics(self):
        b = self.base
        return [f"{b}/+/set", f"{b}/+/+/set", f"{b}/ag/+/press"]

    # ------------------------------------------------------------ lifecycle
    def configure(self, exp_dev):
        props = exp_dev.pluginProps

        def ids(key):
            out = set()
            for v in props.get(key) or []:
                try:
                    out.add(int(v))
                except (TypeError, ValueError):
                    pass
            return out
        own = {d.id for d in indigo.devices.iter("self")}
        self.selected[exp_dev.id] = {
            "devices": ids("exportDevices") - own,
            "groups": ids("exportActionGroups"),
        }
        if self.p.connected:
            self.sync(exp_dev.id)
        else:
            self._status(exp_dev.id, "waiting for broker")

    def remove(self, exp_id):
        if self.p.connected:
            for topic in self.entities.get(exp_id, {}).values():
                self.p._publish(topic, "", retain=True)
        self.entities.pop(exp_id, None)
        self.selected.pop(exp_id, None)

    def on_connect(self):
        self.p._subscribe(self.subscription_topics())
        self.p._publish(f"{self.base}/status", "online", retain=True)
        self.last.clear()
        for exp_id in list(self.selected):
            self.sync(exp_id)

    def publish_all(self):
        self.last.clear()
        for exp_id in list(self.selected):
            self.sync(exp_id)

    def _status(self, exp_id, text):
        try:
            dev = indigo.devices[exp_id]
            dev.updateStateOnServer("status", text)
        except (KeyError, ValueError):
            pass

    def sync(self, exp_id):
        sel = self.selected.get(exp_id)
        if sel is None:
            return
        wanted = {}
        for dev_id in sel["devices"]:
            try:
                dev = indigo.devices[dev_id]
            except (KeyError, ValueError):
                continue
            desc = self._describe(dev)
            if desc:
                wanted[("dev", dev_id)] = (desc[0], f"indigo_{dev_id}", desc[1], self._states(dev))
        for gid in sel["groups"]:
            try:
                grp = indigo.actionGroups[gid]
            except (KeyError, ValueError):
                continue
            wanted[("ag", gid)] = ("button", f"indigo_ag_{gid}", self._group_cfg(grp), {})

        prefix = self.p._prefix()
        old = self.entities.get(exp_id, {})
        new = {}
        for key, (comp, uid, cfg, states) in wanted.items():
            topic = f"{prefix}/{comp}/{uid}/config"
            new[key] = topic
            self.p._publish(topic, json.dumps(cfg), retain=self.retain)
            for t, payload in states.items():
                self._pub_state(t, payload, force=True)
        for key, topic in old.items():
            if key not in new:
                self.p._publish(topic, "", retain=True)
        self.entities[exp_id] = new
        self._status(exp_id, f"exporting {len(new)} item(s)")
        self.p.logger.info(f"Exporter: {len(new)} item(s) published")

    def _pub_state(self, topic, payload, force=False):
        if not force and self.last.get(topic) == payload:
            return
        self.last[topic] = payload
        self.p._publish(topic, payload, retain=self.retain)

    # --------------------------------------------------------- state changes
    def device_updated(self, orig, new):
        if not self.p.connected or new.id not in self.active_ids():
            return
        for topic, payload in self._states(new).items():
            self._pub_state(topic, payload)

    # ------------------------------------------------------------ descriptors
    def _info(self, dev):
        return {"identifiers": [f"indigo_{dev.id}"], "name": dev.name,
                "manufacturer": "Indigo", "model": getattr(dev, "model", "") or "Indigo device"}

    def _common(self, dev):
        b = self.base
        return {"name": None, "unique_id": f"indigo_{dev.id}", "availability_topic": f"{b}/status",
                "device": self._info(dev), "origin": ORIGIN}

    def _group_cfg(self, grp):
        return {"name": grp.name, "unique_id": f"indigo_ag_{grp.id}",
                "command_topic": f"{self.base}/ag/{grp.id}/press", "payload_press": "PRESS",
                "availability_topic": f"{self.base}/status", "origin": ORIGIN,
                "device": {"identifiers": ["indigo_action_groups"], "name": "Indigo Action Groups",
                           "manufacturer": "Indigo"}}

    def _describe(self, dev):
        kind = self._kind(dev)
        b, i = self.base, dev.id
        cfg = self._common(dev)
        if kind == "relay":
            cfg.update({"state_topic": f"{b}/{i}/state", "command_topic": f"{b}/{i}/set",
                        "payload_on": "ON", "payload_off": "OFF"})
            return ("switch", cfg)
        if kind == "dimmer":
            modes = []
            if getattr(dev, "supportsRGB", False):
                modes.append("rgb")
            if getattr(dev, "supportsWhiteTemperature", False):
                modes.append("color_temp")
            cfg.update({"schema": "json", "state_topic": f"{b}/{i}/state", "command_topic": f"{b}/{i}/set",
                        "brightness": True, "brightness_scale": 100,
                        "supported_color_modes": modes or ["brightness"]})
            return ("light", cfg)
        if kind == "sensor":
            if getattr(dev, "supportsSensorValue", False):
                cfg.update({"state_topic": f"{b}/{i}/state", "state_class": "measurement"})
                return ("sensor", cfg)
            cfg.update({"state_topic": f"{b}/{i}/state", "payload_on": "ON", "payload_off": "OFF"})
            return ("binary_sensor", cfg)
        if kind == "thermostat":
            cfg.update({
                "modes": ["off", "heat", "cool", "heat_cool"],
                "mode_state_topic": f"{b}/{i}/mode", "mode_command_topic": f"{b}/{i}/mode/set",
                "current_temperature_topic": f"{b}/{i}/temperature",
                "temperature_state_topic": f"{b}/{i}/target", "temperature_command_topic": f"{b}/{i}/target/set",
                "temperature_low_state_topic": f"{b}/{i}/heat_setpoint",
                "temperature_low_command_topic": f"{b}/{i}/heat_setpoint/set",
                "temperature_high_state_topic": f"{b}/{i}/cool_setpoint",
                "temperature_high_command_topic": f"{b}/{i}/cool_setpoint/set",
                "action_topic": f"{b}/{i}/action",
                "temperature_unit": "F" if self._fahrenheit() else "C",
            })
            return ("climate", cfg)
        if kind == "fan":
            cfg.update({"state_topic": f"{b}/{i}/state", "command_topic": f"{b}/{i}/set",
                        "percentage_state_topic": f"{b}/{i}/percentage",
                        "percentage_command_topic": f"{b}/{i}/percentage/set",
                        "speed_range_min": 1, "speed_range_max": 100})
            return ("fan", cfg)
        return None

    def _states(self, dev):
        kind = self._kind(dev)
        b, i = self.base, dev.id
        on = lambda v: "ON" if v else "OFF"
        if kind == "relay":
            return {f"{b}/{i}/state": on(dev.onState)}
        if kind == "dimmer":
            d = {"state": on(dev.onState), "brightness": int(dev.brightness)}
            st = dev.states
            if getattr(dev, "supportsRGB", False) and "redLevel" in st:
                d["color_mode"] = "rgb"
                d["color"] = {"r": int(round(st["redLevel"] * 2.55)), "g": int(round(st["greenLevel"] * 2.55)),
                              "b": int(round(st["blueLevel"] * 2.55))}
            elif getattr(dev, "supportsWhiteTemperature", False) and st.get("whiteTemperature"):
                d["color_mode"] = "color_temp"
                d["color_temp"] = int(round(1000000.0 / float(st["whiteTemperature"])))
            return {f"{b}/{i}/state": json.dumps(d)}
        if kind == "sensor":
            if getattr(dev, "supportsSensorValue", False):
                return {f"{b}/{i}/state": str(dev.sensorValue)}
            return {f"{b}/{i}/state": on(dev.onState)}
        if kind == "fan":
            return {f"{b}/{i}/state": on(dev.onState),
                    f"{b}/{i}/percentage": str(int(dev.states.get("speedLevel", 0)))}
        if kind == "thermostat":
            k = indigo.kHvacMode
            mode = "off"
            if dev.hvacMode == k.Heat:
                mode = "heat"
            elif dev.hvacMode == k.Cool:
                mode = "cool"
            elif dev.hvacMode == k.HeatCool:
                mode = "heat_cool"
            heat, cool = dev.heatSetpoint, dev.coolSetpoint
            target = heat if mode == "heat" else cool if mode == "cool" else (heat + cool) / 2.0
            action = "heating" if dev.hvacHeaterIsOn else "cooling" if dev.hvacCoolerIsOn else (
                "off" if mode == "off" else "idle")
            out = {f"{b}/{i}/mode": mode, f"{b}/{i}/target": str(target),
                   f"{b}/{i}/heat_setpoint": str(heat), f"{b}/{i}/cool_setpoint": str(cool),
                   f"{b}/{i}/action": action}
            if dev.temperatures:
                out[f"{b}/{i}/temperature"] = str(dev.temperatures[0])
            return out
        return {}

    # -------------------------------------------------------------- commands
    def handle_command(self, topic, text):
        base = self.base + "/"
        if not topic.startswith(base):
            return False
        parts = topic[len(base):].split("/")
        text = text.strip()
        try:
            if parts[0] == "ag" and len(parts) == 3 and parts[2] == "press":
                gid = int(parts[1])
                if any(gid in s["groups"] for s in self.selected.values()):
                    indigo.actionGroup.execute(gid)
                    self.p.logger.info(f'MQTT executed action group "{indigo.actionGroups[gid].name}"')
                return True
            dev_id = int(parts[0])
        except (ValueError, KeyError, IndexError):
            return False
        if dev_id not in self.active_ids() or parts[-1] != "set":
            return False
        try:
            dev = indigo.devices[dev_id]
            self._command(dev, parts[1:-1], text)
        except Exception as exc:
            self.p.logger.error(f"Exporter command failed on {topic}: {exc}")
            self.p.logger.debug("Traceback", exc_info=True)
        return True

    def _command(self, dev, sub, text):
        kind = self._kind(dev)
        up = text.upper()
        self.p.logger.debug(f'MQTT command for "{dev.name}" {sub or "set"}: {text}')
        if kind in ("relay", "fan") and not sub:
            (indigo.device.turnOn if up == "ON" else indigo.device.turnOff)(dev)
        elif kind == "dimmer":
            data = json.loads(text) if text.startswith("{") else {"state": up}
            color, ct = data.get("color"), data.get("color_temp")
            if color and all(k in color for k in ("r", "g", "b")):
                indigo.dimmer.setColorLevels(dev, redLevel=color["r"] / 2.55, greenLevel=color["g"] / 2.55,
                                             blueLevel=color["b"] / 2.55)
            elif ct:
                indigo.dimmer.setColorLevels(dev, whiteTemperature=int(1000000 / float(ct)))
            if data.get("brightness") is not None:
                indigo.dimmer.setBrightness(dev, value=int(data["brightness"]))
            elif str(data.get("state", "")).upper() == "ON" and not color and not ct:
                indigo.device.turnOn(dev)
            if str(data.get("state", "")).upper() == "OFF":
                indigo.device.turnOff(dev)
        elif kind == "fan" and sub == ["percentage"]:
            indigo.speedcontrol.setSpeedLevel(dev, value=int(float(text)))
        elif kind == "thermostat":
            k = indigo.kHvacMode
            if sub == ["mode"]:
                mode = {"off": k.Off, "heat": k.Heat, "cool": k.Cool, "heat_cool": k.HeatCool,
                        "auto": k.HeatCool}.get(text.lower())
                if mode is not None:
                    indigo.thermostat.setHvacMode(dev, value=mode)
            elif sub == ["heat_setpoint"]:
                indigo.thermostat.setHeatSetpoint(dev, value=float(text))
            elif sub == ["cool_setpoint"]:
                indigo.thermostat.setCoolSetpoint(dev, value=float(text))
            elif sub == ["target"]:
                if dev.hvacMode == k.Cool:
                    indigo.thermostat.setCoolSetpoint(dev, value=float(text))
                else:
                    indigo.thermostat.setHeatSetpoint(dev, value=float(text))
