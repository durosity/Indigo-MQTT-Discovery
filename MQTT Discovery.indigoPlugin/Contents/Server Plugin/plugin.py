#! /usr/bin/env python
# -*- coding: utf-8 -*-
"""
MQTT Discovery - Indigo plugin by Durosity

Zero-config MQTT for Indigo, modelled on Home Assistant:
  * Inbound:  MQTT Discovery messages automatically become native Indigo devices.
  * Outbound: selected Indigo devices / action groups are published via discovery.
"""

import json
import logging
import os
import queue
import subprocess
import threading
import time

import indigo

import paho.mqtt.client as mqtt

from demo import DemoSim
from exporter import Exporter
from firmware import Firmware
from z2m import Zigbee2MQTT
from mqttutil import (ORIGIN_NAME, SUPPORTED_COMPONENTS, Renderer, convert_temp, expand_device_payload,
                      fmt_num, hs_to_rgb, normalise_config, rgb_to_hs, rgb_to_xy, xy_to_rgb)

# Which config keys hold subscribable state topics, per component
STATE_KEYS = {
    "switch": ("state_topic",), "siren": ("state_topic",),
    "light": ("state_topic", "brightness_state_topic", "rgb_state_topic", "color_temp_state_topic"),
    "sensor": ("state_topic",), "binary_sensor": ("state_topic",), "device_tracker": ("state_topic",),
    "climate": ("mode_state_topic", "temperature_state_topic", "temperature_high_state_topic",
                "temperature_low_state_topic", "current_temperature_topic", "current_humidity_topic",
                "fan_mode_state_topic", "action_topic"),
    "cover": ("state_topic", "position_topic"),
    "fan": ("state_topic", "percentage_state_topic", "preset_mode_state_topic"),
    "lock": ("state_topic",), "button": (), "scene": (),
    "number": ("state_topic",), "select": ("state_topic",), "text": ("state_topic",),
}
# component -> inbound handler suffix
HANDLER = {"siren": "switch", "device_tracker": "binary_sensor", "number": "control",
           "select": "control", "text": "control", "scene": "button"}

BINARY_ICONS = {
    "motion": ("MotionSensor", "MotionSensorTripped"), "occupancy": ("MotionSensor", "MotionSensorTripped"),
    "presence": ("MotionSensor", "MotionSensorTripped"), "door": ("DoorSensorClosed", "DoorSensorOpened"),
    "garage_door": ("DoorSensorClosed", "DoorSensorOpened"), "window": ("WindowSensorClosed", "WindowSensorOpened"),
    "opening": ("DoorSensorClosed", "DoorSensorOpened"),
}
# Which sibling entity of a physical device carries the native Indigo battery level (lower = preferred)
BATTERY_PRIORITY = {"mqttClimate": 0, "mqttDimmer": 0, "mqttSwitch": 0, "mqttCover": 0, "mqttFan": 0, "mqttLock": 0,
                    "mqttBinarySensor": 1, "mqttSensor": 2, "mqttButton": 3}
# one state per device type that only exists in newer versions (used to refresh existing devices' state lists)
REQUIRED_STATE = {"mqttZ2MBridge": "updatesAvailable", "mqttSensor": "actionStep"}
NO_COMMON_STATES = ("mqttExporter", "mqttRaw", "mqttControl")
SENSOR_ICONS = {"temperature": "TemperatureSensorOn", "humidity": "HumiditySensorOn",
                "illuminance": "LightSensorOn", "power": "EnergyMeterOn", "energy": "EnergyMeterOn"}


def _is(action, name):
    """True if action.deviceAction equals the named enum in any of Indigo's action containers."""
    for cont in ("kDeviceAction", "kDimmerRelayAction", "kSpeedControlAction"):
        c = getattr(indigo, cont, None)
        v = getattr(c, name, None) if c is not None else None
        if v is not None and action.deviceAction == v:
            return True
    return False


class Plugin(indigo.PluginBase):

    # ------------------------------------------------------------------ setup
    def __init__(self, pluginId, pluginDisplayName, pluginVersion, pluginPrefs, **kwargs):
        super().__init__(pluginId, pluginDisplayName, pluginVersion, pluginPrefs, **kwargs)
        self.debug = bool(pluginPrefs.get("showDebug", False))
        self._apply_log_level()

        self.lock = threading.RLock()
        self.q = queue.Queue()
        self.client = None
        self.connected = False
        self.r = Renderer(self.logger)

        self.cfgs = {}          # dev.id -> normalised config
        self.key_to_dev = {}    # mqttKey -> dev.id
        self.disco_to_dev = {}  # discovery topic -> dev.id
        self.topic_map = {}     # topic -> {(dev.id, role)}
        self.subscribed = set()
        self.avail = {}         # dev.id -> {topic: bool}
        self.removed = set()
        self.light_on = {}
        self._warned = set()
        self.exporter = Exporter(self)
        self.demo = DemoSim(self)
        self.z2m = Zigbee2MQTT(self)
        self.triggers = {}
        self._retain = False
        self.seen_actions = {}
        self.ident_of = {}       # dev.id -> physical device identifier
        self.fw = Firmware(self)
        self.v_topic_map = {}    # topic -> {(owner, uid, role)} for entities without an Indigo device
        self.z2m_extra = {}      # extra Zigbee2MQTT instances by base topic
        self._primary_cache = {}
        self._seen_at = {}
        self._state_refreshed = set()
        self.battery_pct = {}    # physical device identifier -> last battery %
        self.battery_prev = {}   # dev.id -> last battery % applied

    def _apply_log_level(self):
        level = {"warning": logging.WARNING, "debug": logging.DEBUG}.get(self.pluginPrefs.get("logLevel", "info"), logging.INFO)
        self.indigo_log_handler.setLevel(logging.DEBUG if self.debug else level)

    def startup(self):
        indigo.devices.subscribeToChanges()
        self.z2m.on_startup()
        self._z2m_sync_extras()
        self._connect()

    def shutdown(self):
        self.z2m.shutdown()
        self._disconnect()

    def deviceUpdated(self, origDev, newDev):
        indigo.PluginBase.deviceUpdated(self, origDev, newDev)
        if self.connected and newDev.pluginId != self.pluginId:
            try:
                self.exporter.device_updated(origDev, newDev)
            except Exception as exc:
                self.logger.debug(f"Export update failed: {exc}")

    # ------------------------------------------------------------- connection
    def _prefix(self):
        return (self.pluginPrefs.get("discoveryPrefix") or "homeassistant").strip().strip("/")

    def _connect(self):
        self._disconnect()
        host = (self.pluginPrefs.get("brokerHost") or "localhost").strip()
        try:
            port = int(self.pluginPrefs.get("brokerPort") or 1883)
        except ValueError:
            port = 1883
        user = self.pluginPrefs.get("brokerUsername") or ""
        pw = self.pluginPrefs.get("brokerPassword") or ""

        protocol = {"3": mqtt.MQTTv31, "5": mqtt.MQTTv5}.get(str(self.pluginPrefs.get("mqttProtocol", "4")), mqtt.MQTTv311)
        client_id = (self.pluginPrefs.get("mqttClientId") or "indigo-mqtt-discovery").strip()
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=protocol)
        if user:
            client.username_pw_set(user, pw)
        if self.pluginPrefs.get("useTLS", False):
            client.tls_set()
        client.will_set(f"{self.exporter.base}/status", "offline", retain=True)
        client.reconnect_delay_set(min_delay=1, max_delay=60)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        self.client = client

        self.logger.info(f"Connecting to MQTT broker at {host}:{port}")
        try:
            client.connect_async(host, port, keepalive=60)
            client.loop_start()
        except Exception as exc:
            self.logger.error(f"Could not start MQTT client: {exc}")

    def _disconnect(self):
        client, self.client = self.client, None
        was = self.connected
        self.connected = False
        self.subscribed.clear()
        if client:
            try:
                if was:
                    client.publish(f"{self.exporter.base}/status", "offline", retain=True).wait_for_publish(1)
                client.disconnect()
                client.loop_stop()
            except Exception:
                pass

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code.is_failure:
            self.q.put(("error", f"Broker refused connection: {reason_code}"))
        else:
            self.q.put(("connected",))

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties=None):
        self.q.put(("disconnected", str(reason_code)))

    def _on_message(self, client, userdata, msg):
        self.q.put(("msg", msg.topic, bytes(msg.payload), bool(msg.retain)))

    def _publish(self, topic, payload, retain=False, qos=0):
        if not (self.client and self.connected):
            self.logger.error("Cannot publish - not connected to the broker")
            return False
        self.client.publish(topic, payload, qos=qos, retain=retain)
        self.logger.debug(f"Published {payload!r} to {topic}")
        return True

    def _subscribe(self, topics):
        if not (self.client and self.connected):
            return
        new = [t for t in dict.fromkeys(topics) if t and t not in self.subscribed]
        if new:
            self.client.subscribe([(t, 0) for t in new])
            self.subscribed.update(new)
            self.logger.debug(f"Subscribed to {new}")

    # ---------------------------------------------------------- worker thread
    def runConcurrentThread(self):
        last_tick = time.time()
        try:
            while True:
                try:
                    item = self.q.get(timeout=0.5)
                except queue.Empty:
                    item = None
                if item:
                    try:
                        self._process(item)
                    except Exception as exc:
                        self.logger.error(f"Error processing {item[0]}: {exc}")
                        self.logger.debug("Traceback", exc_info=True)
                for inst in self._z2m_instances():
                    inst.poll()
                if self.demo.active and self.connected and time.time() - last_tick > 15:
                    last_tick = time.time()
                    self.demo.tick()
                self.sleep(0.01)
        except self.StopThread:
            pass

    def _process(self, item):
        kind = item[0]
        if kind == "msg":
            self._handle_message(item[1], item[2], item[3] if len(item) > 3 else False)
        elif kind == "connected":
            self._on_connected()
        elif kind == "disconnected":
            if self.connected:
                self.logger.warning(f"Disconnected from broker ({item[1]}) - will keep retrying")
            self.connected = False
            self.subscribed.clear()
            self._refresh_all()
        elif kind == "error":
            self.logger.error(item[1])
        elif kind == "battery_sync":
            try:
                self._sync_battery(indigo.devices[item[1]])
            except (KeyError, ValueError):
                pass
        elif kind == "button_reset":
            try:
                indigo.devices[item[1]].updateStateOnServer("onOffState", False)
            except (KeyError, ValueError):
                pass

    def _on_connected(self):
        self.connected = True
        self.subscribed.clear()
        self.logger.info("Connected to MQTT broker")
        with self.lock:
            topics = [f"{self._prefix()}/#"] + list(self.topic_map.keys())
        if self.demo.active:
            topics.append("indigodemo/#")
        for inst in self._z2m_instances():
            if inst.mode() != "off":
                topics.append(f"{inst.base()}/bridge/#")
        with self.lock:
            topics += list(self.v_topic_map.keys())
        self._subscribe(topics)
        self.exporter.on_connect()
        self.z2m.on_mqtt_connected()
        self._refresh_all()

    # ------------------------------------------------------- device lifecycle
    def deviceStartComm(self, dev):
        if dev.deviceTypeId == "mqttExporter":
            self.exporter.configure(dev)
            return
        if dev.deviceTypeId == "mqttZ2MBridge":
            self._ensure_states(dev)
            self._z2m_for_dev(dev).bind_bridge(dev)
            return
        self._ensure_states(dev)
        self._register(dev)
        self._refresh_error(dev)
        self._sync_battery(dev)
        cfg = self.cfgs.get(dev.id)
        if cfg is not None:
            self._apply_subtype(dev, cfg)
            self.fw.refresh_parent(self.ident_of.get(dev.id))

    def deviceStopComm(self, dev):
        if dev.deviceTypeId not in ("mqttExporter", "mqttZ2MBridge"):
            self._unregister(dev.id)

    def deviceDeleted(self, dev):
        if dev.deviceTypeId == "mqttExporter":
            self.exporter.remove(dev.id)
        elif dev.deviceTypeId == "mqttZ2MBridge":
            for inst in self._z2m_instances():
                inst.unbind_bridge(dev.id)
        else:
            self._unregister(dev.id, forget=True)
        super().deviceDeleted(dev)

    def validateDeviceConfigUi(self, valuesDict, typeId, devId):
        if typeId == "mqttRaw" and not (valuesDict.get("stateTopic") or valuesDict.get("commandTopic")):
            errors = indigo.Dict()
            errors["stateTopic"] = "Enter a state topic and/or a command topic"
            return (False, valuesDict, errors)
        return (True, valuesDict)

    def exportableDevices(self, filter="", valuesDict=None, typeId="", targetId=0):
        out = []
        for dev in indigo.devices:
            if dev.pluginId == self.pluginId or self.exporter._kind(dev) is None:
                continue
            out.append((str(dev.id), dev.name))
        return sorted(out, key=lambda x: x[1].lower())

    def _register(self, dev):
        self._unregister(dev.id)
        props = dev.pluginProps
        if dev.deviceTypeId == "mqttRaw":
            cfg = {"state_topic": props.get("stateTopic") or None,
                   "value_template": props.get("valueTemplate") or None,
                   "command_topic": props.get("commandTopic") or None,
                   "retain": bool(props.get("retain", False)), "availability": []}
            component = "raw"
        else:
            try:
                cfg = json.loads(props.get("config") or "{}")
            except ValueError:
                self.logger.error(f'"{dev.name}": stored config is invalid')
                return
            component = props.get("component", "")
            with self.lock:
                self.ident_of[dev.id] = self._device_ident(cfg)
                if props.get("mqttKey"):
                    self.key_to_dev[props["mqttKey"]] = dev.id
                if props.get("discoveryTopic"):
                    self.disco_to_dev[props["discoveryTopic"]] = dev.id

        topics = []
        with self.lock:
            self.cfgs[dev.id] = cfg

            def add(topic, role):
                if topic:
                    self.topic_map.setdefault(topic, set()).add((dev.id, role))
                    topics.append(topic)

            if component == "raw":
                add(cfg.get("state_topic"), "raw")
            else:
                for key in STATE_KEYS.get(component, ()):
                    add(cfg.get(key), key)
                add(cfg.get("json_attributes_topic"), "json_attributes_topic")
            for entry in self._avail_entries(cfg):
                add(entry["topic"], "avail")
        self._subscribe(topics)

    def _unregister(self, dev_id, forget=False):
        self._primary_cache.clear()
        with self.lock:
            for topic in list(self.topic_map.keys()):
                remaining = {x for x in self.topic_map[topic] if x[0] != dev_id}
                if remaining:
                    self.topic_map[topic] = remaining
                else:
                    del self.topic_map[topic]
            self.cfgs.pop(dev_id, None)
            self.avail.pop(dev_id, None)
            self.light_on.pop(dev_id, None)
            if forget:
                self.removed.discard(dev_id)
                self.ident_of.pop(dev_id, None)
                self.battery_prev.pop(dev_id, None)
                for mapping in (self.key_to_dev, self.disco_to_dev):
                    for k in [k for k, v in mapping.items() if v == dev_id]:
                        del mapping[k]

    # -------------------------------------------------------------- discovery
    def _handle_message(self, topic, payload, retain=False):
        text = payload.decode("utf-8", "replace")
        prefix = self._prefix()
        self._retain = retain
        if self.pluginPrefs.get("logMqtt", False):
            self.logger.info(f"MQTT {topic} {text[:400]}")
        for inst in self._z2m_instances():
            if inst.mode() != "off" and topic.startswith(inst.base() + "/bridge/"):
                try:
                    inst.handle_bridge(topic, text)
                except Exception as exc:
                    self.logger.debug(f"Bridge message error on {topic}: {exc}")
        if self.exporter.handle_command(topic, text):
            return
        if topic == f"{prefix}/status" and text.strip().lower() == "online":
            self.logger.debug("Home Assistant birth message - republishing exports")
            self.exporter.publish_all()
        if self.demo.active:
            self.demo.handle(topic, text)
        if topic.startswith(prefix + "/") and topic.endswith("/config"):
            self._handle_discovery(topic, text)

        with self.lock:
            targets = list(self.topic_map.get(topic, ()))
        for dev_id, role in targets:
            try:
                dev = indigo.devices[dev_id]
            except (KeyError, ValueError):
                continue
            try:
                self._dispatch(dev, role, topic, text)
            except Exception as exc:
                self.logger.error(f'"{dev.name}": error handling {topic}: {exc}')
                self.logger.debug("Traceback", exc_info=True)
        with self.lock:
            vtargets = list(self.v_topic_map.get(topic, ()))
        for owner, uid, role in vtargets:
            try:
                if owner == "fw":
                    self.fw.handle(uid, role, text, retain)
            except Exception as exc:
                self.logger.debug(f"Firmware message error on {topic}: {exc}")

    def _handle_discovery(self, topic, text):
        parts = topic[len(self._prefix()) + 1:].split("/")
        if len(parts) < 3 or parts[-1] != "config":
            return
        component = parts[0]
        if not text.strip():
            self._discovery_removed(topic)
            return
        try:
            raw = json.loads(text)
        except ValueError:
            self.logger.warning(f"Discovery: invalid JSON on {topic}")
            return
        if not isinstance(raw, dict):
            return
        if component == "device":
            for comp, obj_id, cfg in expand_device_payload(raw):
                self._apply_discovery(comp, f"{topic}#{obj_id}", cfg)
            return
        self._apply_discovery(component, topic, normalise_config(raw))

    def _apply_discovery(self, component, topic, cfg):
        if cfg.get("origin", {}).get("name") == ORIGIN_NAME:
            return  # our own exports echoing back
        if component not in SUPPORTED_COMPONENTS:
            if component not in self._warned:
                self._warned.add(component)
                self.logger.info(f'Discovery: "{component}" entities are not supported - skipping')
            return
        ids = cfg.get("device", {}).get("identifiers")
        ids = " ".join(map(str, ids)) if isinstance(ids, list) else str(ids or "")
        if (self.z2m.mode() != "off" and self.pluginPrefs.get("skipZ2MBridge", True)
                and "zigbee2mqtt_bridge" in ids.lower()):
            return  # replaced by the native Zigbee2MQTT bridge device
        if self._is_ignored(cfg):
            self.logger.debug(f"Discovery: ignoring {cfg.get('unique_id') or topic} (on the ignore list)")
            return
        if self.pluginPrefs.get("skipDisabled", True) and cfg.get("enabled_by_default") is False:
            self.logger.debug(f"Discovery: skipping disabled-by-default entity {cfg.get('unique_id') or topic}")
            return
        if (self.pluginPrefs.get("skipDiagnostic", False) and cfg.get("entity_category") == "diagnostic"
                and cfg.get("device_class") != "battery"):
            return

        if component == "update":
            self.fw.register(cfg.get("unique_id") or topic, topic, cfg)
            return

        key = cfg.get("unique_id") or topic
        dev = None
        with self.lock:
            dev_id = self.key_to_dev.get(key)
        if dev_id:
            try:
                dev = indigo.devices[dev_id]
            except (KeyError, ValueError):
                with self.lock:
                    self.key_to_dev.pop(key, None)

        cfg_json = json.dumps(cfg, sort_keys=True)
        if dev:
            props = dev.pluginProps
            if props.get("config") != cfg_json:
                props["config"] = cfg_json
                props["discoveryTopic"] = topic
                props.update(self._type_props(dev.deviceTypeId, cfg))
                dev.replacePluginPropsOnServer(props)  # restarts comm -> re-register
                self.logger.debug(f'Discovery: updated config for "{dev.name}"')
            if dev.id in self.removed:
                self.removed.discard(dev.id)
                self._refresh_error(dev)
            return
        self._create_device(component, key, topic, cfg, cfg_json)

    def _discovery_removed(self, topic):
        self.fw.remove_discovery(topic)
        with self.lock:
            ids = [v for k, v in self.disco_to_dev.items() if k == topic or k.startswith(topic + "#")]
        for dev_id in ids:
            try:
                dev = indigo.devices[dev_id]
            except (KeyError, ValueError):
                continue
            if self.pluginPrefs.get("deleteRemoved", False):
                self.logger.info(f'Discovery: deleting "{dev.name}" (removed from broker)')
                indigo.device.delete(dev)
            else:
                self.removed.add(dev.id)
                self.logger.info(f'Discovery: "{dev.name}" was removed from the broker (device kept)')
                self._refresh_error(dev)

    # --- device creation
    @staticmethod
    def _light_color_support(cfg):
        modes = cfg.get("supported_color_modes") or []
        rgb = (any(m in modes for m in ("rgb", "rgbw", "rgbww", "xy", "hs")) or bool(cfg.get("rgb_command_topic"))
               or bool(cfg.get("rgb") or cfg.get("xy") or cfg.get("hs")))
        ct = "color_temp" in modes or bool(cfg.get("color_temp_command_topic")) or bool(cfg.get("color_temp"))
        return rgb, ct

    def _device_type_for(self, component, cfg):
        if component in ("sensor",):
            return "mqttSensor"
        if component in ("binary_sensor", "device_tracker"):
            return "mqttBinarySensor"
        if component == "light":
            rgb, ct = self._light_color_support(cfg)
            modes = cfg.get("supported_color_modes") or []
            dimmable = (cfg.get("brightness_command_topic") or cfg.get("brightness_state_topic")
                        or (cfg.get("schema") == "json" and (cfg.get("brightness") or [m for m in modes if m != "onoff"]))
                        or rgb or ct)
            return "mqttDimmer" if dimmable else "mqttSwitch"
        return {"climate": "mqttClimate", "cover": "mqttCover", "fan": "mqttFan", "lock": "mqttLock",
                "button": "mqttButton", "scene": "mqttButton", "number": "mqttControl",
                "select": "mqttControl", "text": "mqttControl"}.get(component, "mqttSwitch")

    def _type_props(self, dtype, cfg):
        if dtype == "mqttSensor":
            return {"SupportsSensorValue": True, "SupportsOnState": False}
        if dtype == "mqttBinarySensor":
            return {"SupportsSensorValue": False, "SupportsOnState": True}
        if dtype == "mqttDimmer":
            rgb, ct = self._light_color_support(cfg)
            props = {"SupportsColor": rgb or ct, "SupportsRGB": rgb, "SupportsWhite": False,
                     "SupportsTwoWhiteLevels": False, "SupportsWhiteTemperature": ct}
            if ct:
                kmin = cfg.get("min_kelvin") or int(1000000 / float(cfg.get("max_mireds") or 500))
                kmax = cfg.get("max_kelvin") or int(1000000 / float(cfg.get("min_mireds") or 153))
                props.update({"WhiteTemperatureMin": int(kmin), "WhiteTemperatureMax": int(kmax)})
            return props
        if dtype == "mqttClimate":
            modes = cfg.get("modes") or ["auto", "off", "cool", "heat", "dry", "fan_only"]
            heat = any(m in modes for m in ("heat", "heat_cool", "auto")) or bool(cfg.get("temperature_low_command_topic"))
            cool = any(m in modes for m in ("cool", "heat_cool", "auto")) or bool(cfg.get("temperature_high_command_topic"))
            return {"NumTemperatureInputs": 1,
                    "NumHumidityInputs": 1 if cfg.get("current_humidity_topic") else 0,
                    "SupportsHeatSetpoint": heat, "SupportsCoolSetpoint": cool,
                    "SupportsHvacOperationMode": True, "SupportsHvacFanMode": bool(cfg.get("fan_modes")),
                    "ShowCoolHeatEquipmentStateUI": bool(cfg.get("action_topic"))}
        return {}

    def _create_device(self, component, key, topic, cfg, cfg_json):
        dtype = self._device_type_for(component, cfg)
        dd = cfg.get("device", {})
        dname, ename = dd.get("name"), cfg.get("name")
        if dname and ename and not str(ename).lower().startswith(str(dname).lower()):
            base = f"{dname} {ename}"
        else:
            base = ename or dname or key
        name = self._unique_name(str(base))
        desc = " ".join(str(x) for x in (dd.get("manufacturer"), dd.get("model")) if x)

        props = {"mqttKey": key, "component": component, "config": cfg_json, "discoveryTopic": topic,
                 "SupportsStatusRequest": False}
        props.update(self._type_props(dtype, cfg))
        dev = indigo.device.create(
            protocol=indigo.kProtocol.Plugin, name=name, description=desc, pluginId=self.pluginId,
            deviceTypeId=dtype, props=props, folder=self._folder_id())
        with self.lock:
            self.key_to_dev[key] = dev.id
            self.disco_to_dev[topic] = dev.id
        self.logger.info(f'Created {component} device "{name}"')
        self._register(dev)
        self._refresh_error(dev)
        self._rebalance_battery(self.ident_of.get(dev.id))
        self._apply_subtype(dev, cfg)
        self.fw.refresh_parent(self.ident_of.get(dev.id))

    def _unique_name(self, base):
        name, n = base, 2
        while True:
            try:
                indigo.devices[name]
            except (KeyError, ValueError):
                return name
            name = f"{base} ({n})"
            n += 1

    def _folder_id(self):
        name = (self.pluginPrefs.get("folderName") or "").strip()
        if not name:
            return 0
        try:
            return indigo.devices.folders[name].id
        except (KeyError, ValueError):
            return indigo.devices.folder.create(name).id

    # ----------------------------------------------------------- availability
    @staticmethod
    def _avail_entries(cfg):
        entries = []
        on_pl = cfg.get("payload_available", "online")
        off_pl = cfg.get("payload_not_available", "offline")
        if cfg.get("availability_topic"):
            entries.append({"topic": cfg["availability_topic"], "payload_available": on_pl,
                            "payload_not_available": off_pl, "value_template": cfg.get("availability_template")})
        for a in cfg.get("availability") or []:
            if a.get("topic"):
                entries.append({"topic": a["topic"], "payload_available": a.get("payload_available", on_pl),
                                "payload_not_available": a.get("payload_not_available", off_pl),
                                "value_template": a.get("value_template")})
        return entries

    def _handle_avail(self, dev, cfg, topic, text):
        for e in self._avail_entries(cfg):
            if e["topic"] != topic:
                continue
            val = self.r.render(e["value_template"], text) if e.get("value_template") else text.strip()
            if val == str(e["payload_available"]):
                self.avail.setdefault(dev.id, {})[topic] = True
            elif val == str(e["payload_not_available"]):
                self.avail.setdefault(dev.id, {})[topic] = False
        self._refresh_error(dev)

    def _refresh_error(self, dev):
        if dev.deviceTypeId in ("mqttExporter", "mqttZ2MBridge"):
            return
        if not self.connected:
            msg = "broker offline"
        elif dev.id in self.removed:
            msg = "removed from discovery"
        elif any(v is False for v in self.avail.get(dev.id, {}).values()):
            msg = "unavailable"
        else:
            msg = ""
        if (dev.errorState or "") != msg:
            dev.setErrorStateOnServer(msg or None)
        if dev.states.get("available") != (msg == ""):
            dev.updateStateOnServer("available", msg == "")

    def _refresh_all(self):
        for dev in indigo.devices.iter("self"):
            if dev.enabled:
                self._refresh_error(dev)

    # ------------------------------------------------------------ small utils
    def _render(self, template, text):
        return self.r.render(template, text)

    def _fahrenheit(self):
        return bool(self.pluginPrefs.get("convertToFahrenheit", False))

    def _t_in(self, value, src="C"):
        """Device temperature -> Indigo's units."""
        return convert_temp(value, (src or "C").upper()[-1], "F" if self._fahrenheit() else "C")

    def _t_out(self, value, dst="C"):
        """Indigo's units -> device temperature."""
        return convert_temp(value, "F" if self._fahrenheit() else "C", (dst or "C").upper()[-1])

    def _t_unit(self):
        return "°F" if self._fahrenheit() else "°C"

    @staticmethod
    def _to_bool(val, cfg):
        if val is None:
            return None
        on = str(cfg.get("state_on", cfg.get("payload_on", "ON"))).upper()
        off = str(cfg.get("state_off", cfg.get("payload_off", "OFF"))).upper()
        v = str(val).strip().upper()
        return True if v == on else False if v == off else None

    @staticmethod
    def _scale(cfg):
        try:
            return float(cfg.get("brightness_scale", 255)) or 255.0
        except (TypeError, ValueError):
            return 255.0

    @staticmethod
    def _pct(val, scale):
        try:
            return max(0, min(100, int(round(float(val) / scale * 100))))
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _set(dev, key, value, **kw):
        if key in dev.states:
            dev.updateStateOnServer(key, value, **kw)

    def _set_icon(self, dev, name):
        img = getattr(indigo.kStateImageSel, name, None)
        if img is not None:
            dev.updateStateImageOnServer(img)

    # ------------------------------------------------------------ state input
    def _dispatch(self, dev, role, topic, text):
        cfg = self.cfgs.get(dev.id)
        if cfg is None:
            return
        if role != "avail":
            self._touch(dev, text)
        if role == "avail":
            self._handle_avail(dev, cfg, topic, text)
        elif role == "json_attributes_topic":
            val = self._render(cfg.get("json_attributes_template"), text)
            try:
                json.loads(val)
                dev.updateStateOnServer("attributes", val)
            except (TypeError, ValueError):
                pass
        elif role == "raw":
            val = self._render(cfg.get("value_template"), text)
            if val is not None:
                dev.updateStatesOnServer([{"key": "payload", "value": val}, {"key": "topic", "value": topic}])
        else:
            comp = dev.pluginProps.get("component", "")
            handler = getattr(self, "_in_" + HANDLER.get(comp, comp), None)
            if handler:
                handler(dev, cfg, role, text)

    def _in_switch(self, dev, cfg, role, text):
        val = self._render(cfg.get("value_template"), text)
        state = self._to_bool(val, cfg)
        if state is None:
            self.logger.debug(f'"{dev.name}": unrecognised state payload {val!r}')
            return
        dev.updateStateOnServer("onOffState", state)
        dev.updateStateOnServer("rawValue", val)

    def _in_button(self, dev, cfg, role, text):
        pass  # command-only

    # --- light (brightness, RGB, colour temperature)
    def _apply_rgb(self, dev, r, g, b):
        for k, v in (("redLevel", r), ("greenLevel", g), ("blueLevel", b)):
            self._set(dev, k, max(0.0, min(100.0, v / 255.0 * 100.0)))

    def _apply_mireds(self, dev, mireds):
        try:
            self._set(dev, "whiteTemperature", int(round(1000000.0 / float(mireds))))
        except (TypeError, ValueError, ZeroDivisionError):
            pass

    def _in_light(self, dev, cfg, role, text):
        dimmer = dev.deviceTypeId == "mqttDimmer"
        scale = self._scale(cfg)
        if role == "brightness_state_topic":
            pct = self._pct(self._render(cfg.get("brightness_value_template"), text), scale)
            if dimmer and pct is not None and self.light_on.get(dev.id) is not False:
                dev.updateStateOnServer("brightnessLevel", pct)
            return
        if role == "rgb_state_topic":
            val = self._render(cfg.get("rgb_value_template"), text) or ""
            try:
                r, g, b = [float(x) for x in val.strip("()[] ").split(",")[:3]]
                self._apply_rgb(dev, r, g, b)
            except ValueError:
                pass
            return
        if role == "color_temp_state_topic":
            self._apply_mireds(dev, self._render(cfg.get("color_temp_value_template"), text))
            return

        brightness = None
        if cfg.get("schema") == "json":
            try:
                data = json.loads(text)
            except ValueError:
                return
            if not isinstance(data, dict):
                return
            on = self._to_bool(data["state"], {}) if data.get("state") is not None else None
            if data.get("brightness") is not None:
                brightness = self._pct(data["brightness"], scale)
            color = data.get("color")
            if isinstance(color, dict):
                if all(k in color for k in ("r", "g", "b")):
                    self._apply_rgb(dev, color["r"], color["g"], color["b"])
                elif all(k in color for k in ("x", "y")):
                    self._apply_rgb(dev, *xy_to_rgb(float(color["x"]), float(color["y"])))
                elif all(k in color for k in ("h", "s")):
                    self._apply_rgb(dev, *hs_to_rgb(float(color["h"]), float(color["s"])))
            if data.get("color_temp") is not None:
                self._apply_mireds(dev, data["color_temp"])
        else:
            val = self._render(cfg.get("state_value_template") or cfg.get("value_template"), text)
            on = self._to_bool(val, cfg)

        if on is not None:
            self.light_on[dev.id] = on
        if not dimmer:
            if on is not None:
                dev.updateStateOnServer("onOffState", on)
            return
        if on is False:
            dev.updateStateOnServer("brightnessLevel", 0)
        elif brightness is not None:
            dev.updateStateOnServer("brightnessLevel", brightness)
        elif on is True and dev.brightness == 0:
            dev.updateStateOnServer("brightnessLevel", 100)

    # --- sensor / binary sensor
    @staticmethod
    def _is_action_sensor(cfg):
        return (str(cfg.get("name") or "").strip().lower() == "action"
                or "_action_" in str(cfg.get("unique_id") or "")
                or "value_json.action" in str(cfg.get("value_template") or ""))

    _NEG = ("counter", "anti", "down", "left", "decrease", "minus", "dim")
    _POS = ("clockwise", "up", "right", "increase", "plus", "bright")

    def _fire_action(self, dev, cfg, action, text=""):
        self.seen_actions.setdefault(dev.id, set()).add(action)
        self.logger.info(f'"{dev.name}" action: {action}')
        detail, mag = {}, None
        try:
            data = json.loads(text)
        except ValueError:
            data = None
        if isinstance(data, dict):
            detail = {k: v for k, v in data.items() if k.startswith("action_")}
            for key in ("action_step_size", "action_rate", "action_amount", "action_angle"):
                try:
                    mag = float(data[key])
                    break
                except (KeyError, TypeError, ValueError):
                    continue
        low = action.lower()
        sign = -1 if any(w in low for w in self._NEG) else 1 if any(w in low for w in self._POS) else 0
        step = sign * (mag if mag is not None else 1) if sign else 0
        self._set(dev, "lastAction", action)
        self._set(dev, "lastActionTime", time.strftime("%Y-%m-%d %H:%M:%S"))
        self._set(dev, "actionDetail", json.dumps(detail) if detail else "")
        self._set(dev, "actionStep", float(step))
        for trig in list(self.triggers.values()):
            if trig.pluginTypeId != "buttonAction":
                continue
            props = trig.pluginProps
            if props.get("deviceId") and str(props["deviceId"]) != str(dev.id):
                continue
            want = (props.get("actionName") or "").strip()
            if want and want.lower() != action.lower():
                continue
            indigo.trigger.execute(trig)

    def _in_sensor(self, dev, cfg, role, text):
        val = self._render(cfg.get("value_template"), text)
        if val is None:
            return
        if self._is_action_sensor(cfg) and not self._retain:
            self._fire_action(dev, cfg, val, text)
        unit = cfg.get("unit_of_measurement") or ""
        try:
            num = float(val)
        except ValueError:
            dev.updateStatesOnServer([{"key": "sensorValue", "value": 0, "uiValue": val},
                                      {"key": "rawValue", "value": val}])
            return
        if cfg.get("device_class") == "battery":
            self._battery_update(dev, max(0, min(100, int(round(num)))))
        if cfg.get("device_class") == "temperature" and unit.strip("° ").upper() in ("C", "F"):
            num = self._t_in(num, unit.strip("° "))
            unit = self._t_unit()
        places = cfg.get("suggested_display_precision")
        ui = (fmt_num(num, int(places)) if isinstance(places, int) else fmt_num(num)) + (f" {unit}" if unit else "")
        dev.updateStatesOnServer([{"key": "sensorValue", "value": num, "uiValue": ui},
                                  {"key": "rawValue", "value": val}])
        icon = SENSOR_ICONS.get(cfg.get("device_class"))
        if icon:
            self._set_icon(dev, icon)

    def _in_binary_sensor(self, dev, cfg, role, text):
        val = self._render(cfg.get("value_template"), text)
        if dev.pluginProps.get("component") == "device_tracker":
            v = (val or "").lower()
            state = (True if v == str(cfg.get("payload_home", "home")).lower()
                     else False if v == str(cfg.get("payload_not_home", "not_home")).lower() else None)
        else:
            state = self._to_bool(val, cfg)
        if state is None:
            return
        dev.updateStatesOnServer([{"key": "onOffState", "value": state}, {"key": "rawValue", "value": val}])
        off_img, on_img = BINARY_ICONS.get(cfg.get("device_class"), ("SensorOff", "SensorOn"))
        self._set_icon(dev, on_img if state else off_img)

    # --- climate -> thermostat
    def _in_climate(self, dev, cfg, role, text):
        src = cfg.get("temperature_unit") or "C"
        k = indigo.kHvacMode
        keymap = {"mode_state_topic": "mode_state_template", "temperature_state_topic": "temperature_state_template",
                  "temperature_high_state_topic": "temperature_high_state_template",
                  "temperature_low_state_topic": "temperature_low_state_template",
                  "current_temperature_topic": "current_temperature_template",
                  "current_humidity_topic": "current_humidity_template",
                  "fan_mode_state_topic": "fan_mode_state_template", "action_topic": "action_template"}
        val = self._render(cfg.get(keymap.get(role)), text)
        if val is None:
            return

        def num():
            try:
                return float(val)
            except ValueError:
                return None

        if role == "mode_state_topic":
            mode = {"off": k.Off, "heat": k.Heat, "cool": k.Cool, "auto": k.HeatCool,
                    "heat_cool": k.HeatCool}.get(val.lower())
            if mode is not None:
                dev.updateStateOnServer("hvacOperationMode", mode)
        elif role == "current_temperature_topic" and num() is not None:
            t = self._t_in(num(), src)
            dev.updateStateOnServer("temperatureInput1", t, uiValue=f"{fmt_num(t, 1)} {self._t_unit()}")
        elif role == "current_humidity_topic" and num() is not None:
            self._set(dev, "humidityInput1", num(), uiValue=f"{fmt_num(num(), 0)}%")
        elif role in ("temperature_state_topic", "temperature_low_state_topic", "temperature_high_state_topic"):
            if num() is None:
                return
            t = self._t_in(num(), src)
            if role != "temperature_high_state_topic":
                self._set(dev, "setpointHeat", t, uiValue=f"{fmt_num(t, 1)} {self._t_unit()}")
            if role != "temperature_low_state_topic":
                self._set(dev, "setpointCool", t, uiValue=f"{fmt_num(t, 1)} {self._t_unit()}")
        elif role == "fan_mode_state_topic":
            dev.updateStateOnServer("hvacFanMode", indigo.kFanMode.Auto if val.lower() == "auto" else indigo.kFanMode.AlwaysOn)
        elif role == "action_topic":
            a = val.lower()
            dev.updateStatesOnServer([{"key": "hvacHeaterIsOn", "value": a == "heating"},
                                      {"key": "hvacCoolerIsOn", "value": a == "cooling"},
                                      {"key": "hvacAction", "value": a}])

    # --- cover -> dimmer (position = brightness)
    def _in_cover(self, dev, cfg, role, text):
        if role == "position_topic":
            val = self._render(cfg.get("position_template"), text)
            try:
                pos = float(val)
            except (TypeError, ValueError):
                return
            op, cl = float(cfg.get("position_open", 100)), float(cfg.get("position_closed", 0))
            pct = 0 if op == cl else int(round(max(0.0, min(100.0, (pos - cl) / (op - cl) * 100.0))))
            dev.updateStateOnServer("brightnessLevel", pct)
            return
        val = (self._render(cfg.get("value_template"), text) or "").lower()
        names = {str(cfg.get(k, d)).lower(): d for k, d in
                 (("state_open", "open"), ("state_closed", "closed"), ("state_opening", "opening"),
                  ("state_closing", "closing"), ("state_stopped", "stopped"))}
        state = names.get(val)
        if state is None:
            return
        dev.updateStateOnServer("coverState", state)
        if not cfg.get("position_topic"):
            if state == "open":
                dev.updateStateOnServer("brightnessLevel", 100)
            elif state == "closed":
                dev.updateStateOnServer("brightnessLevel", 0)

    # --- fan -> speed control
    def _in_fan(self, dev, cfg, role, text):
        rng = float(cfg.get("speed_range_max", 100) or 100)
        if role == "preset_mode_state_topic":
            val = self._render(cfg.get("preset_mode_value_template"), text)
            if val:
                self._set(dev, "presetMode", val)
            return
        if role == "percentage_state_topic":
            val = self._render(cfg.get("percentage_value_template"), text)
            pct = self._pct(val, rng)
            if pct is None:
                return
            idx = 0 if pct == 0 else 1 if pct <= 33 else 2 if pct <= 66 else 3
            dev.updateStatesOnServer([{"key": "speedLevel", "value": pct}, {"key": "speedIndex", "value": idx}])
            if pct > 0:
                dev.updateStateOnServer("onOffState", True)
            return
        val = self._render(cfg.get("state_value_template") or cfg.get("value_template"), text)
        state = self._to_bool(val, cfg)
        if state is None:
            return
        dev.updateStateOnServer("onOffState", state)
        if not state:
            dev.updateStatesOnServer([{"key": "speedLevel", "value": 0}, {"key": "speedIndex", "value": 0}])

    # --- lock -> relay (on = locked)
    def _in_lock(self, dev, cfg, role, text):
        val = (self._render(cfg.get("value_template"), text) or "").upper()
        names = {str(cfg.get("state_locked", "LOCKED")).upper(): "locked",
                 str(cfg.get("state_unlocked", "UNLOCKED")).upper(): "unlocked",
                 str(cfg.get("state_locking", "LOCKING")).upper(): "locking",
                 str(cfg.get("state_unlocking", "UNLOCKING")).upper(): "unlocking",
                 str(cfg.get("state_jammed", "JAMMED")).upper(): "jammed"}
        state = names.get(val)
        if not state:
            return
        locked = state in ("locked", "locking")
        dev.updateStateOnServer("onOffState", locked, uiValue=state)
        dev.updateStateOnServer("lockState", state)
        self._set_icon(dev, "Locked" if locked else "Unlocked")

    # --- number / select / text
    def _in_control(self, dev, cfg, role, text):
        val = self._render(cfg.get("value_template"), text)
        if val is None:
            return
        comp = dev.pluginProps.get("component")
        unit = cfg.get("unit_of_measurement") or ""
        if comp == "number":
            try:
                num = float(val)
            except ValueError:
                return
            dev.updateStatesOnServer([{"key": "value", "value": val, "uiValue": fmt_num(num) + (f" {unit}" if unit else "")},
                                      {"key": "numberValue", "value": num}])
        else:
            dev.updateStateOnServer("value", val)

    # ----------------------------------------------------------- command out
    def _pub_cfg(self, cfg, topic, payload):
        return self._publish(topic, payload, bool(cfg.get("retain", False)), int(cfg.get("qos", 0) or 0))

    def actionControlDevice(self, action, dev):
        cfg = self.cfgs.get(dev.id)
        if not cfg:
            self.logger.error(f'"{dev.name}" is not ready')
            return
        if _is(action, "RequestStatus"):
            self.logger.info(f'"{dev.name}" state is tracked live from the broker')
            return
        turn_on = level = None
        st = dev.states
        if _is(action, "TurnOn"):
            turn_on = True
        elif _is(action, "TurnOff"):
            turn_on = False
        elif _is(action, "Toggle"):
            turn_on = not dev.onState
        elif _is(action, "SetBrightness"):
            level = int(action.actionValue)
            turn_on = level > 0
        elif _is(action, "BrightenBy"):
            level, turn_on = min(100, dev.brightness + int(action.actionValue)), True
        elif _is(action, "DimBy"):
            level = max(0, dev.brightness - int(action.actionValue))
            turn_on = level > 0
        elif _is(action, "SetColorLevels"):
            self._cmd_color(dev, cfg, action.actionValue)
            return
        elif _is(action, "SetSpeedLevel"):
            level = int(action.actionValue)
            turn_on = level > 0
        elif _is(action, "SetSpeedIndex"):
            level = int(round(int(action.actionValue) / 3.0 * 100))
            turn_on = level > 0
        elif _is(action, "IncreaseSpeedIndex"):
            level = int(round(min(3, st.get("speedIndex", 0) + int(action.actionValue)) / 3.0 * 100))
            turn_on = level > 0
        elif _is(action, "DecreaseSpeedIndex"):
            level = int(round(max(0, st.get("speedIndex", 0) - int(action.actionValue)) / 3.0 * 100))
            turn_on = level > 0
        else:
            self.logger.warning(f'"{dev.name}": unsupported action')
            return
        fn = {"mqttSwitch": self._cmd_switch, "mqttDimmer": self._cmd_light, "mqttCover": self._cmd_cover,
              "mqttFan": self._cmd_fan, "mqttLock": self._cmd_lock, "mqttButton": self._cmd_button}.get(dev.deviceTypeId)
        if fn:
            fn(dev, cfg, turn_on, level)

    def _log_sent(self, dev, label):
        self.logger.info(f'sent "{dev.name}" {label}')

    def _cmd_switch(self, dev, cfg, on, level):
        topic = cfg.get("command_topic")
        if not topic:
            self.logger.warning(f'"{dev.name}" is read-only (no command topic)')
            return
        payload = str(cfg.get("payload_on", "ON") if on else cfg.get("payload_off", "OFF"))
        payload = self.r.render_cmd(cfg.get("command_template"), payload)
        if self._pub_cfg(cfg, topic, payload):
            self._log_sent(dev, "on" if on else "off")
            if not cfg.get("state_topic"):
                dev.updateStateOnServer("onOffState", on)

    def _cmd_light(self, dev, cfg, on, level):
        topic = cfg.get("command_topic")
        if not topic:
            self.logger.warning(f'"{dev.name}" is read-only (no command topic)')
            return
        scale = self._scale(cfg)
        if cfg.get("schema") == "json":
            data = {"state": "ON" if on else "OFF"}
            if on and level is not None:
                data["brightness"] = int(round(level / 100.0 * scale))
            ok = self._pub_cfg(cfg, topic, json.dumps(data))
        else:
            ok = self._pub_cfg(cfg, topic, str(cfg.get("payload_on", "ON") if on else cfg.get("payload_off", "OFF")))
            bt = cfg.get("brightness_command_topic")
            if ok and on and level is not None and bt:
                val = self.r.render_cmd(cfg.get("brightness_command_template"), int(round(level / 100.0 * scale)))
                self._pub_cfg(cfg, bt, str(val))
        if ok:
            self._log_sent(dev, "off" if not on else (f"on to {level}%" if level is not None else "on"))
            if not cfg.get("state_topic") and not cfg.get("brightness_state_topic"):
                dev.updateStateOnServer("brightnessLevel", level if level is not None else (100 if on else 0))

    def _cmd_color(self, dev, cfg, vals):
        topic = cfg.get("command_topic")
        if not topic:
            return
        g = lambda k: float(vals.get(k) or 0)
        rl, gl, bl, wt = g("redLevel"), g("greenLevel"), g("blueLevel"), g("whiteTemperature")
        use_ct = wt > 0 and not (rl or gl or bl)
        rgb = [int(round(x / 100.0 * 255)) for x in (rl, gl, bl)]
        if cfg.get("schema") == "json":
            data = {"state": "ON"}
            if use_ct:
                data["color_temp"] = int(round(1000000.0 / wt))
            else:
                modes = cfg.get("supported_color_modes") or []
                if "rgb" in modes or not modes or cfg.get("rgb"):
                    data["color"] = dict(zip("rgb", rgb))
                elif "xy" in modes:
                    data["color"] = dict(zip("xy", rgb_to_xy(*rgb)))
                else:
                    data["color"] = dict(zip("hs", rgb_to_hs(*rgb)))
            ok = self._pub_cfg(cfg, topic, json.dumps(data))
        elif use_ct and cfg.get("color_temp_command_topic"):
            ok = self._pub_cfg(cfg, cfg["color_temp_command_topic"], str(int(round(1000000.0 / wt))))
        elif cfg.get("rgb_command_topic"):
            ok = self._pub_cfg(cfg, cfg["rgb_command_topic"],
                               str(self.r.render_cmd(cfg.get("rgb_command_template"), ",".join(map(str, rgb)))))
        else:
            self.logger.warning(f'"{dev.name}" does not support colour commands')
            return
        if ok:
            self._log_sent(dev, "colour")

    def _cmd_cover(self, dev, cfg, on, level):
        topic = cfg.get("command_topic")
        spt = cfg.get("set_position_topic")
        if level is not None and spt:
            op, cl = float(cfg.get("position_open", 100)), float(cfg.get("position_closed", 0))
            pos = int(round(cl + level / 100.0 * (op - cl)))
            ok = self._pub_cfg(cfg, spt, str(self.r.render_cmd(cfg.get("set_position_template"), pos)))
        elif topic:
            ok = self._pub_cfg(cfg, topic, str(cfg.get("payload_open", "OPEN") if on else cfg.get("payload_close", "CLOSE")))
        else:
            self.logger.warning(f'"{dev.name}" is read-only (no command topic)')
            return
        if ok:
            self._log_sent(dev, "open" if on else "close")
            if not cfg.get("state_topic") and not cfg.get("position_topic"):
                dev.updateStateOnServer("brightnessLevel", level if level is not None else (100 if on else 0))

    def _cmd_fan(self, dev, cfg, on, level):
        topic, pct_topic = cfg.get("command_topic"), cfg.get("percentage_command_topic")
        rng = float(cfg.get("speed_range_max", 100) or 100)
        ok = False
        if level is not None and level > 0 and pct_topic:
            val = self.r.render_cmd(cfg.get("percentage_command_template"), int(round(level / 100.0 * rng)))
            ok = self._pub_cfg(cfg, pct_topic, str(val))
        elif topic:
            ok = self._pub_cfg(cfg, topic, str(cfg.get("payload_on", "ON") if on else cfg.get("payload_off", "OFF")))
        else:
            self.logger.warning(f'"{dev.name}" is read-only (no command topic)')
        if ok:
            self._log_sent(dev, f"speed {level}%" if level else ("on" if on else "off"))
            if not cfg.get("state_topic") and not cfg.get("percentage_state_topic"):
                dev.updateStateOnServer("onOffState", on)

    def _cmd_lock(self, dev, cfg, on, level):
        topic = cfg.get("command_topic")
        if not topic:
            self.logger.warning(f'"{dev.name}" is read-only (no command topic)')
            return
        payload = str(cfg.get("payload_lock", "LOCK") if on else cfg.get("payload_unlock", "UNLOCK"))
        if self._pub_cfg(cfg, topic, payload):
            self._log_sent(dev, "lock" if on else "unlock")

    def _cmd_button(self, dev, cfg, on, level):
        if not on:
            return
        topic = cfg.get("command_topic")
        if not topic:
            return
        payload = str(cfg.get("payload_press") or cfg.get("payload_on") or "PRESS")
        if self._pub_cfg(cfg, topic, payload):
            self._log_sent(dev, "pressed")
            dev.updateStateOnServer("onOffState", True)
            t = threading.Timer(1.0, lambda: self.q.put(("button_reset", dev.id)))
            t.daemon = True
            t.start()

    # --- thermostat commands
    def _ha_mode_for(self, cfg, hvac_mode):
        k = indigo.kHvacMode
        modes = cfg.get("modes") or ["auto", "off", "cool", "heat", "dry", "fan_only"]
        if hvac_mode == k.Off:
            cand = ["off"]
        elif hvac_mode == k.Heat or hvac_mode == getattr(k, "ProgramHeat", None):
            cand = ["heat"]
        elif hvac_mode == k.Cool or hvac_mode == getattr(k, "ProgramCool", None):
            cand = ["cool"]
        else:
            cand = ["heat_cool", "auto"]
        return next((c for c in cand if c in modes), None)

    def _climate_publish(self, cfg, topic_key, tpl_key, value):
        topic = cfg.get(topic_key)
        if not topic:
            return False
        return self._pub_cfg(cfg, topic, str(self.r.render_cmd(cfg.get(tpl_key), value)))

    def _climate_setpoint(self, dev, cfg, which, local_value):
        value = fmt_num(self._t_out(local_value, cfg.get("temperature_unit")))
        heat_cool = dev.states.get("hvacOperationMode") == indigo.kHvacMode.HeatCool
        if which == "heat" and heat_cool and cfg.get("temperature_low_command_topic"):
            key = "temperature_low"
        elif which == "cool" and heat_cool and cfg.get("temperature_high_command_topic"):
            key = "temperature_high"
        else:
            key = "temperature"
        if self._climate_publish(cfg, f"{key}_command_topic", f"{key}_command_template", value):
            self._log_sent(dev, f"{which} setpoint to {fmt_num(local_value, 1)}")
            if not cfg.get(f"{key}_state_topic"):
                st = "setpointHeat" if which == "heat" else "setpointCool"
                self._set(dev, st, local_value)
        else:
            self.logger.warning(f'"{dev.name}" has no setpoint command topic')

    def actionControlThermostat(self, action, dev):
        cfg = self.cfgs.get(dev.id)
        if not cfg:
            return
        K, ta = indigo.kThermostatAction, action.thermostatAction

        def is_(name):
            v = getattr(K, name, None)
            return v is not None and ta == v
        st = dev.states
        if is_("SetHvacMode"):
            mode = self._ha_mode_for(cfg, action.actionMode)
            if not mode:
                self.logger.warning(f'"{dev.name}" does not support that mode')
            elif self._climate_publish(cfg, "mode_command_topic", "mode_command_template", mode):
                self._log_sent(dev, f"mode {mode}")
                if not cfg.get("mode_state_topic"):
                    dev.updateStateOnServer("hvacOperationMode", action.actionMode)
        elif is_("SetFanMode"):
            modes = cfg.get("fan_modes") or []
            want = "auto" if action.actionMode == indigo.kFanMode.Auto else next((m for m in modes if m != "auto"), "on")
            if self._climate_publish(cfg, "fan_mode_command_topic", "fan_mode_command_template", want):
                self._log_sent(dev, f"fan {want}")
        elif is_("SetHeatSetpoint"):
            self._climate_setpoint(dev, cfg, "heat", float(action.actionValue))
        elif is_("SetCoolSetpoint"):
            self._climate_setpoint(dev, cfg, "cool", float(action.actionValue))
        elif is_("IncreaseHeatSetpoint"):
            self._climate_setpoint(dev, cfg, "heat", st.get("setpointHeat", 20) + float(action.actionValue))
        elif is_("DecreaseHeatSetpoint"):
            self._climate_setpoint(dev, cfg, "heat", st.get("setpointHeat", 20) - float(action.actionValue))
        elif is_("IncreaseCoolSetpoint"):
            self._climate_setpoint(dev, cfg, "cool", st.get("setpointCool", 24) + float(action.actionValue))
        elif is_("DecreaseCoolSetpoint"):
            self._climate_setpoint(dev, cfg, "cool", st.get("setpointCool", 24) - float(action.actionValue))
        else:
            self.logger.info(f'"{dev.name}" state is tracked live from the broker')

    # ------------------------------------------------------- plugin actions
    def actionPublish(self, action, dev=None, callerWaitingForResult=None):
        props = action.props
        topic = self.substitute(props.get("topic", "")).strip()
        if not topic:
            self.logger.error("Publish action has no topic")
            return
        if self._publish(topic, self.substitute(props.get("payload", "")), bool(props.get("retain", False))):
            self.logger.info(f"Published to {topic}")

    def actionPublishToDevice(self, action, dev):
        topic = dev.pluginProps.get("commandTopic")
        if not topic:
            self.logger.error(f'"{dev.name}" has no command topic')
            return
        self._publish(topic, self.substitute(action.props.get("payload", "")), bool(dev.pluginProps.get("retain", False)))

    def actionCoverStop(self, action, dev):
        cfg = self.cfgs.get(dev.id, {})
        if cfg.get("command_topic") and self._pub_cfg(cfg, cfg["command_topic"], str(cfg.get("payload_stop", "STOP"))):
            self._log_sent(dev, "stop")

    def actionLockOpen(self, action, dev):
        cfg = self.cfgs.get(dev.id, {})
        if cfg.get("command_topic") and self._pub_cfg(cfg, cfg["command_topic"], str(cfg.get("payload_open", "OPEN"))):
            self._log_sent(dev, "open latch")

    def actionFanPreset(self, action, dev):
        cfg = self.cfgs.get(dev.id, {})
        mode = action.props.get("preset")
        if mode and self._climate_publish(cfg, "preset_mode_command_topic", "preset_mode_command_template", mode):
            self._log_sent(dev, f"preset {mode}")

    def actionSetNumber(self, action, dev):
        cfg = self.cfgs.get(dev.id, {})
        try:
            num = float(self.substitute(action.props.get("value", "")))
        except ValueError:
            self.logger.error("Value must be a number")
            return
        if cfg.get("min") is not None:
            num = max(float(cfg["min"]), num)
        if cfg.get("max") is not None:
            num = min(float(cfg["max"]), num)
        if cfg.get("command_topic") and self._pub_cfg(cfg, cfg["command_topic"],
                                                      str(self.r.render_cmd(cfg.get("command_template"), fmt_num(num)))):
            self._log_sent(dev, f"value {fmt_num(num)}")

    def actionSelectOption(self, action, dev):
        cfg = self.cfgs.get(dev.id, {})
        opt = action.props.get("option")
        if opt and cfg.get("command_topic") and self._pub_cfg(cfg, cfg["command_topic"],
                                                               str(self.r.render_cmd(cfg.get("command_template"), opt))):
            self._log_sent(dev, f"option {opt}")

    def actionSetText(self, action, dev):
        cfg = self.cfgs.get(dev.id, {})
        txt = self.substitute(action.props.get("text", ""))
        if cfg.get("command_topic") and self._pub_cfg(cfg, cfg["command_topic"],
                                                      str(self.r.render_cmd(cfg.get("command_template"), txt))):
            self._log_sent(dev, "text")

    def optionList(self, filter="", valuesDict=None, typeId="", targetId=0):
        cfg = self.cfgs.get(int(targetId or 0), {})
        return [(o, o) for o in cfg.get("options") or []]

    def presetList(self, filter="", valuesDict=None, typeId="", targetId=0):
        cfg = self.cfgs.get(int(targetId or 0), {})
        return [(o, o) for o in cfg.get("preset_modes") or []]

    # ------------------------------------------------ multiple Zigbee2MQTT
    def _z2m_instances(self):
        return [self.z2m] + list(self.z2m_extra.values())

    def _z2m_get(self, base, create=True):
        base = (base or "").strip().strip("/")
        if not base or base == self.z2m.base():
            return self.z2m
        inst = self.z2m_extra.get(base)
        if inst is None and create:
            inst = self.z2m_extra[base] = Zigbee2MQTT(self, base)
        return inst

    def _z2m_for_dev(self, dev):
        return self._z2m_get(dev.pluginProps.get("baseTopic") or self.z2m.base())

    def _z2m_for_target(self, target_id):
        try:
            return self._z2m_for_dev(indigo.devices[int(target_id)])
        except (KeyError, ValueError, TypeError):
            return self.z2m

    def _z2m_sync_extras(self):
        wanted = [b.strip().strip("/") for b in (self.pluginPrefs.get("z2mExtraBases") or "").split(",") if b.strip()]
        for base in wanted:
            self._z2m_get(base)
        for base in [b for b in self.z2m_extra if b not in wanted and not self._has_bridge_device(b)]:
            del self.z2m_extra[base]

    @staticmethod
    def _has_bridge_device(base):
        return any(d.pluginProps.get("baseTopic") == base for d in indigo.devices.iter("self.mqttZ2MBridge"))

    # ------------------------------------------- virtual (device-less) topics
    def _map_virtual(self, topic, entry):
        with self.lock:
            self.v_topic_map.setdefault(topic, set()).add(entry)

    def _unmap_virtual(self, owner, uid):
        with self.lock:
            for t in list(self.v_topic_map.keys()):
                rest = {x for x in self.v_topic_map[t] if not (x[0] == owner and x[1] == uid)}
                if rest:
                    self.v_topic_map[t] = rest
                else:
                    del self.v_topic_map[t]

    # ------------------------------------------------- device state upkeep
    def _ensure_states(self, dev):
        """Devices created by an older version lack newer states: ask Indigo to rebuild their state list once."""
        if dev.deviceTypeId in NO_COMMON_STATES:
            return
        key = REQUIRED_STATE.get(dev.deviceTypeId, "firmwareStatus")
        if key not in dev.states and dev.id not in self._state_refreshed:
            self._state_refreshed.add(dev.id)
            dev.stateListOrDisplayStateIdChanged()

    def _primary_for(self, ident):
        cached = self._primary_cache.get(ident)
        if cached:
            try:
                return indigo.devices[cached]
            except (KeyError, ValueError):
                self._primary_cache.pop(ident, None)
        dev = self._battery_primary(ident)
        if dev is not None:
            self._primary_cache[ident] = dev.id
        return dev

    def _touch(self, dev, text):
        """Record 'last seen' and link quality on the physical device's main Indigo device."""
        ident = self.ident_of.get(dev.id)
        if not ident or self._retain:
            return
        target = self._primary_for(ident)
        if target is None:
            return
        now = time.time()
        if now - self._seen_at.get(ident, 0) >= 30:
            self._seen_at[ident] = now
            self._set(target, "lastSeen", time.strftime("%Y-%m-%d %H:%M:%S"))
        if text.startswith("{") and "linkquality" in text:
            try:
                lq = int(float(json.loads(text).get("linkquality")))
            except (ValueError, TypeError, AttributeError):
                return
            if target.states.get("linkQuality") != lq:
                self._set(target, "linkQuality", lq)

    def _apply_subtype(self, dev, cfg):
        """Give devices Indigo's semantic subtypes (motion, door/window, temperature, blind...)."""
        if not self.pluginPrefs.get("useSubtypes", True) or not hasattr(dev, "subType"):
            return
        t, comp, dc = dev.deviceTypeId, dev.pluginProps.get("component"), cfg.get("device_class")
        pick = None
        if t == "mqttBinarySensor":
            pick = ("kSensorDeviceSubType", {"motion": "Motion", "occupancy": "Presence", "presence": "Presence",
                                             "door": "DoorWindow", "garage_door": "DoorWindow", "window": "DoorWindow",
                                             "opening": "DoorWindow", "vibration": "Vibration", "tamper": "Tamper"}
                    .get(dc, "Presence" if comp == "device_tracker" else None))
        elif t == "mqttSensor":
            pick = ("kSensorDeviceSubType", {"temperature": "Temperature", "humidity": "Humidity", "illuminance": "Illuminance",
                                             "pressure": "Pressure", "atmospheric_pressure": "Pressure"}.get(dc))
        elif t == "mqttSwitch" and comp in ("switch", "siren"):
            pick = ("kRelayDeviceSubType", {"outlet": "Outlet", "switch": "Switch"}.get(dc))
        elif t == "mqttDimmer":
            pick = ("kDimmerDeviceSubType", "ColorDimmer" if dev.pluginProps.get("SupportsColor") else "Dimmer")
        elif t == "mqttCover" and dc not in ("garage", "gate", "door"):
            pick = ("kDimmerDeviceSubType", "Blind")
        if not pick or not pick[1]:
            return
        value = getattr(getattr(indigo, pick[0], None), pick[1], None)
        if value is None:
            return
        try:
            if dev.subType != value:
                dev.subType = value
                dev.replaceOnServer()
        except Exception as exc:
            self.logger.debug(f'Could not set the device subtype on "{dev.name}": {exc}')

    # ------------------------------------------------------ ignore list
    def _ignored_raw(self):
        try:
            return [str(x) for x in json.loads(self.pluginPrefs.get("ignoredDevices") or "[]")]
        except ValueError:
            return []

    def _is_ignored(self, cfg):
        ign = {x.lower() for x in self._ignored_raw()}
        if not ign:
            return False
        d = cfg.get("device") or {}
        ids = d.get("identifiers")
        ids = ids if isinstance(ids, (list, tuple)) else [ids]
        return any(str(n).lower() in ign for n in [d.get("name")] + list(ids) if n)

    def getMenuActionConfigUiValues(self, menuId):
        values = indigo.Dict()
        if menuId == "zIgnore":
            values["ignoredDevices"] = self._ignored_raw()
        return (values, indigo.Dict())

    def z2mIgnoreChoices(self, filter="", valuesDict=None, typeId="", targetId=0):
        names = {n for inst in self._z2m_instances() for n, _ in inst.device_choices()} | set(self._ignored_raw())
        return [(n, n) for n in sorted(names, key=str.lower)]

    def menuZ2MIgnore(self, valuesDict, typeId=None):
        chosen = [str(x) for x in (valuesDict.get("ignoredDevices") or [])]
        self.pluginPrefs["ignoredDevices"] = json.dumps(chosen)
        low = {c.lower() for c in chosen}
        keep = []
        for dev_id, cfg in list(self.cfgs.items()):
            d = cfg.get("device") or {}
            if str(d.get("name") or "").lower() in low:
                try:
                    keep.append(indigo.devices[dev_id].name)
                except (KeyError, ValueError):
                    pass
        self.logger.info(f"Ignoring {len(chosen)} Zigbee device(s) from now on" + (f": {', '.join(chosen)}" if chosen else ""))
        if keep:
            self.logger.info("Their existing Indigo devices were left alone (delete them if you no longer want them): "
                             + ", ".join(sorted(keep)))
        return (True, valuesDict)

    # ----------------------------------------------- white level / temperature
    def actionSetWhite(self, action, dev):
        cfg = self.cfgs.get(dev.id)
        topic = (cfg or {}).get("command_topic")
        if not topic:
            self.logger.warning(f'"{dev.name}" is read-only (no command topic)')
            return
        props, level, kelvin = action.props, None, None
        try:
            if props.get("setLevel"):
                level = max(0, min(100, int(float(self.substitute(str(props.get("level", "100")))))))
            if props.get("setTemp"):
                kelvin = int(float(self.substitute(str(props.get("kelvin", "3500")))))
        except ValueError:
            self.logger.error("White level and temperature must be numbers")
            return
        mireds = None
        if kelvin:
            lo = float(cfg.get("min_mireds") or (1000000.0 / float(cfg["max_kelvin"]) if cfg.get("max_kelvin") else 153))
            hi = float(cfg.get("max_mireds") or (1000000.0 / float(cfg["min_kelvin"]) if cfg.get("min_kelvin") else 500))
            mireds = int(round(max(lo, min(hi, 1000000.0 / kelvin))))
        scale = self._scale(cfg)
        if cfg.get("schema") == "json":
            data = {"state": "ON"}
            if level is not None:
                data["brightness"] = int(round(level / 100.0 * scale))
            if mireds is not None:
                data["color_temp"] = mireds
            ok = self._pub_cfg(cfg, topic, json.dumps(data))
        else:
            ok = self._pub_cfg(cfg, topic, str(cfg.get("payload_on", "ON")))
            if ok and level is not None and cfg.get("brightness_command_topic"):
                self._pub_cfg(cfg, cfg["brightness_command_topic"], str(int(round(level / 100.0 * scale))))
            if ok and mireds is not None and cfg.get("color_temp_command_topic"):
                self._pub_cfg(cfg, cfg["color_temp_command_topic"], str(mireds))
        if ok:
            self._log_sent(dev, "white " + ", ".join(x for x in (f"{level}%" if level is not None else "",
                                                                   f"{kelvin}K" if kelvin else "") if x))
            if level is not None and not cfg.get("state_topic") and not cfg.get("brightness_state_topic"):
                dev.updateStateOnServer("brightnessLevel", level)
            if kelvin and not cfg.get("state_topic") and not cfg.get("color_temp_state_topic"):
                self._set(dev, "whiteTemperature", kelvin)

    # ---------------------------------------------------------- firmware UI
    def firmwareCheckList(self, filter="", valuesDict=None, typeId="", targetId=0):
        return [("", "- All devices -")] + self.fw.choices(self._z2m_for_target(targetId))

    def firmwareInstallList(self, filter="", valuesDict=None, typeId="", targetId=0):
        return self.fw.choices(self._z2m_for_target(targetId), only_available=True) or [("", "(no updates available)")]

    def firmwareEventDevices(self, filter="", valuesDict=None, typeId="", targetId=0):
        return [("", "- Any device -")] + self.fw.choices(None)

    def actionZ2MFirmwareCheck(self, action, dev):
        self.fw.check(self._z2m_for_dev(dev), action.props.get("zigbeeDevice") or None)

    def actionZ2MFirmwareInstall(self, action, dev):
        name = action.props.get("zigbeeDevice")
        if name:
            self.fw.install(name)

    def validateActionConfigUi(self, valuesDict, typeId, devId):
        if typeId == "z2mFirmwareInstall":
            errors = indigo.Dict()
            if not valuesDict.get("zigbeeDevice"):
                errors["zigbeeDevice"] = "Choose a device with an update available"
            if not valuesDict.get("confirm"):
                errors["confirm"] = "Tick this box to confirm"
            if errors:
                return (False, valuesDict, errors)
        return (True, valuesDict)

    def menuFirmwareCheck(self):
        self.fw.check(None)

    def menuFirmwareShow(self):
        self.fw.log_report()

    def menuFirmwareDiag(self):
        self.fw.log_entities()

    def menuZ2MDevices(self):
        found = False
        for inst in self._z2m_instances():
            lines = inst.device_lines()
            if lines:
                found = True
                self.logger.info(f"Zigbee devices on {inst.base()} ({len(lines)}):\n" + "\n".join(lines))
        if not found:
            self.logger.info("No Zigbee2MQTT device list received yet")

    # ---------------------------------------------------- battery roll-up
    @staticmethod
    def _device_ident(cfg):
        """Identifier shared by all entities of one physical device (from discovery device info)."""
        d = cfg.get("device") or {}
        ids = d.get("identifiers")
        if isinstance(ids, (list, tuple)) and ids:
            return str(ids[0])
        if isinstance(ids, str) and ids:
            return ids
        if d.get("name"):
            return f"{d.get('name')}|{d.get('manufacturer', '')}|{d.get('model', '')}"
        return None

    @staticmethod
    def _is_battery_sensor(dev, cfg):
        return dev.pluginProps.get("component") == "sensor" and cfg.get("device_class") == "battery"

    def _battery_primary(self, ident):
        """The sibling that should carry Indigo's native battery level for this physical device."""
        best, best_rank = None, None
        for dev_id, i in list(self.ident_of.items()):
            cfg = self.cfgs.get(dev_id)
            if i != ident or cfg is None:
                continue
            try:
                dev = indigo.devices[dev_id]
            except (KeyError, ValueError):
                continue
            if dev.deviceTypeId not in BATTERY_PRIORITY:
                continue
            rank = (1 if self._is_battery_sensor(dev, cfg) else 0,
                    1 if cfg.get("entity_category") in ("diagnostic", "config") else 0,
                    BATTERY_PRIORITY[dev.deviceTypeId], dev_id)
            if best_rank is None or rank < best_rank:
                best, best_rank = dev, rank
        return best

    def _battery_update(self, dev, pct):
        ident = self.ident_of.get(dev.id)
        if not ident or not self.pluginPrefs.get("batteryMerge", True):
            return
        self.battery_pct[ident] = pct
        target = self._battery_primary(ident)
        if target is not None:
            self._apply_battery(target, pct, self._retain)

    def _apply_battery(self, target, pct, retained):
        if not self.pluginPrefs.get("batteryMerge", True):
            return
        props = target.pluginProps
        if not props.get("SupportsBatteryLevel"):
            props["SupportsBatteryLevel"] = True
            target.replacePluginPropsOnServer(props)  # Indigo restarts the device; _sync_battery fills the value in
            self.logger.debug(f'Enabled battery level on "{target.name}"')
            timer = threading.Timer(3.0, lambda: self.q.put(("battery_sync", target.id)))  # belt and braces
            timer.daemon = True
            timer.start()
            return
        if "batteryLevel" not in target.states:
            return
        prev = self.battery_prev.get(target.id)
        if prev is None:
            prev = target.states.get("batteryLevel") or None  # Indigo keeps the last value (0 = never reported)
        self.battery_prev[target.id] = pct
        if target.states.get("batteryLevel") != pct:
            target.updateStateOnServer("batteryLevel", pct, uiValue=f"{pct}%")
            self.logger.debug(f'"{target.name}" battery level {pct}%')
        self._fire_battery_low(target, pct, prev, retained)

    def _sync_battery(self, dev):
        ident = self.ident_of.get(dev.id)
        if not ident or ident not in self.battery_pct:
            return
        target = self._battery_primary(ident)
        if target is not None and target.id == dev.id:
            self._apply_battery(dev, self.battery_pct[ident], True)

    def _rebalance_battery(self, ident):
        if ident and ident in self.battery_pct:
            target = self._battery_primary(ident)
            if target is not None:
                self._apply_battery(target, self.battery_pct[ident], True)

    def _fire_battery_low(self, target, pct, prev, retained):
        for trig in list(self.triggers.values()):
            if trig.pluginTypeId != "batteryLow":
                continue
            props = trig.pluginProps
            if props.get("deviceId") and str(props["deviceId"]) != str(target.id):
                continue
            try:
                thr = int(props.get("threshold") or 20)
            except ValueError:
                thr = 20
            if pct < thr and ((prev is not None and prev >= thr) or (prev is None and not retained)):
                self.logger.info(f'"{target.name}" battery is low ({pct}%)')
                indigo.trigger.execute(trig)

    def batteryDeviceList(self, filter="", valuesDict=None, typeId="", targetId=0):
        out = [(str(d.id), d.name) for d in indigo.devices.iter("self") if d.pluginProps.get("SupportsBatteryLevel")]
        return [("", "- Any device -")] + sorted(out, key=lambda x: x[1].lower())

    def validateEventConfigUi(self, valuesDict, typeId, eventId):
        if typeId == "batteryLow":
            try:
                if not 1 <= int(valuesDict.get("threshold") or 20) <= 100:
                    raise ValueError
            except ValueError:
                errors = indigo.Dict()
                errors["threshold"] = "Enter a percentage between 1 and 100"
                return (False, valuesDict, errors)
        return (True, valuesDict)

    def menuShowBatteries(self):
        rows = []
        for d in indigo.devices.iter("self"):
            if d.pluginProps.get("SupportsBatteryLevel"):
                lvl = d.states.get("batteryLevel") or 0
                rows.append((lvl, d.name))
        if not rows:
            self.logger.info("No battery levels reported yet")
            return
        rows.sort()
        self.logger.info("Battery levels, lowest first: " + ", ".join(f"{n} {l}%" if l else f"{n} unknown" for l, n in rows))

    # ------------------------------------------------------------ Zigbee2MQTT
    def triggerStartProcessing(self, trigger):
        self.triggers[trigger.id] = trigger

    def triggerStopProcessing(self, trigger):
        self.triggers.pop(trigger.id, None)

    def actionDeviceList(self, filter="", valuesDict=None, typeId="", targetId=0):
        out = [("", "- Any device -")]
        for dev_id, cfg in list(self.cfgs.items()):
            if self._is_action_sensor(cfg):
                try:
                    out.append((str(dev_id), indigo.devices[dev_id].name))
                except (KeyError, ValueError):
                    pass
        return out[:1] + sorted(out[1:], key=lambda x: x[1].lower())

    def actionNameList(self, filter="", valuesDict=None, typeId="", targetId=0):
        names = set()
        try:
            dev_id = int((valuesDict or {}).get("deviceId") or 0)
        except ValueError:
            dev_id = 0
        ids = [dev_id] if dev_id else list(self.cfgs.keys())
        for i in ids:
            cfg = self.cfgs.get(i, {})
            if self._is_action_sensor(cfg):
                names.update(str(o) for o in cfg.get("options") or [])
                names.update(self.seen_actions.get(i, ()))
        return [("", "- Any action -")] + [(n, n) for n in sorted(names) if n]

    def z2mDeviceList(self, filter="", valuesDict=None, typeId="", targetId=0):
        return self._z2m_for_target(targetId).device_choices()

    def menuChanged(self, valuesDict, typeId=None, devId=None):
        return valuesDict

    def actionZ2MPermitJoin(self, action, dev):
        try:
            secs = int(self.substitute(action.props.get("seconds", "254")))
        except ValueError:
            secs = 254
        self._z2m_for_dev(dev).permit_join(secs)

    def actionZ2MRename(self, action, dev):
        old, new = action.props.get("zigbeeDevice"), self.substitute(action.props.get("newName", "")).strip()
        if old and new and self._z2m_for_dev(dev).request("device/rename", {"from": old, "to": new, "homeassistant_rename": True}):
            self.logger.info(f'Zigbee2MQTT: renaming "{old}" to "{new}"')

    def actionZ2MRemove(self, action, dev):
        name = action.props.get("zigbeeDevice")
        if name and self._z2m_for_dev(dev).request("device/remove", {"id": name, "force": bool(action.props.get("force", False))}):
            self.logger.info(f'Zigbee2MQTT: removing "{name}" from the Zigbee network')

    def actionZ2MRestart(self, action, dev):
        inst = self._z2m_for_dev(dev)
        if inst.managed():
            inst.restart()
        else:
            inst.request("restart")

    def actionZ2MBackup(self, action, dev):
        self._z2m_for_dev(dev).backup("action")

    def backupList(self, filter="", valuesDict=None, typeId="", targetId=0):
        return self.z2m.backup_choices() or [("", "(no backups yet)")]

    def menuZ2MBackup(self):
        if self.z2m.mode() == "off":
            self.logger.warning("Zigbee2MQTT support is switched off in the plugin settings")
            return
        self.z2m.backup("manual")

    def menuZ2MShowBackups(self):
        folder = self.z2m.backups_dir()
        os.makedirs(folder, exist_ok=True)
        self.logger.info(f"Zigbee2MQTT backups are in: {folder}")
        try:
            subprocess.Popen(["open", folder])
        except Exception:
            pass

    def menuZ2MRestore(self, valuesDict, typeId=None):
        errors = indigo.Dict()
        if not valuesDict.get("backupFile"):
            errors["backupFile"] = "Choose a backup to restore"
        if not valuesDict.get("confirm"):
            errors["confirm"] = "Tick this box to confirm"
        if not errors:
            try:
                self.z2m.restore(valuesDict["backupFile"])
                return (True, valuesDict)
            except Exception as exc:
                errors["backupFile"] = str(exc)
                self.logger.error(f"Restore failed: {exc}")
        return (False, valuesDict, errors)

    def menuZ2MCheckUpdate(self):
        if self.z2m.mode() == "off":
            self.logger.warning("Zigbee2MQTT support is switched off in the plugin settings")
            return
        self.z2m.check_update()

    def menuPermitJoin(self):
        self.z2m.permit_join(254)

    def menuStopPermitJoin(self):
        self.z2m.permit_join(0)

    def menuZ2MInstall(self):
        if not self.z2m.managed():
            self.logger.warning('Set "Zigbee2MQTT Mode" to "Managed" in the plugin settings first')
            return
        self.z2m.install()

    def menuZ2MStart(self):
        self.z2m.start()

    def menuZ2MStop(self):
        self.z2m.stop()

    def menuZ2MRestart(self):
        if self.z2m.managed():
            self.z2m.restart()
        else:
            self.z2m.request("restart")

    def menuZ2MFrontend(self):
        url = self.z2m.frontend_url()
        self.logger.info(f"Zigbee2MQTT frontend: {url}")
        try:
            import subprocess
            subprocess.Popen(["open", url])
        except Exception:
            pass

    def menuZ2MStatus(self):
        z = self.z2m
        node, ver, err = z.find_node() if z.managed() else (None, "", "n/a")
        self.logger.info(
            f"Zigbee2MQTT mode: {z.mode()} | process: {z.process_state} | bridge: "
            f"{'online' if z.bridge_online else 'offline/unknown'} | installed: {z.installed_version() or 'no'} | "
            f"devices: {len(z.devices)} | node: {ver or err} | folder: {z.root() if z.managed() else 'n/a'}")

    # ---------------------------------------------------------------- menus
    def menuReconnect(self):
        self._connect()

    def menuRescan(self):
        if not (self.client and self.connected):
            self.logger.warning("Not connected to the broker")
            return
        wildcard = f"{self._prefix()}/#"
        self.client.unsubscribe(wildcard)
        self.subscribed.discard(wildcard)
        self._subscribe([wildcard])
        self.logger.info("Re-scanning discovery topics")

    def menuRepublishExports(self):
        self.exporter.publish_all()

    def menuStartDemo(self):
        if not self.connected:
            self.logger.warning("Connect to a broker first")
            return
        self.demo.start()

    def menuStopDemo(self):
        self.demo.stop()

    def menuDemoOffline(self):
        self.demo.toggle_availability(False)

    def menuDemoOnline(self):
        self.demo.toggle_availability(True)

    def menuToggleDebug(self):
        self.debug = not self.debug
        self._apply_log_level()
        self.logger.info(f"Debug logging {'enabled' if self.debug else 'disabled'}")

    # ---------------------------------------------------------------- prefs
    def validatePrefsConfigUi(self, valuesDict):
        errors = indigo.Dict()
        try:
            if not 1 <= int(valuesDict.get("brokerPort", "")) <= 65535:
                raise ValueError
        except ValueError:
            errors["brokerPort"] = "Enter a valid port (1-65535)"
        for key, msg in (("brokerHost", "Enter the broker host"), ("discoveryPrefix", "Enter the discovery prefix"),
                         ("exportBaseTopic", "Enter a base topic")):
            if not (valuesDict.get(key) or "").strip():
                errors[key] = msg
        if valuesDict.get("z2mMode") == "managed":
            try:
                int(valuesDict.get("z2mChannel") or 11)
            except ValueError:
                errors["z2mChannel"] = "Enter a Zigbee channel (11-26)"
            try:
                int(valuesDict.get("z2mFrontendPort") or 8080)
            except ValueError:
                errors["z2mFrontendPort"] = "Enter a port number"
        try:
            if int(valuesDict.get("z2mBackupKeep") or 14) < 1:
                raise ValueError
        except ValueError:
            errors["z2mBackupKeep"] = "Enter how many backups to keep (1 or more)"
        if not (valuesDict.get("z2mBaseTopic") or "").strip():
            errors["z2mBaseTopic"] = "Enter the Zigbee2MQTT base topic"
        return (False, valuesDict, errors) if errors else (True, valuesDict)

    def closedPrefsConfigUi(self, valuesDict, userCancelled):
        if userCancelled:
            return
        self.debug = bool(valuesDict.get("showDebug", False))
        self._apply_log_level()
        was_managed = self.z2m.proc is not None
        self._z2m_sync_extras()
        self._connect()
        if self.z2m.managed():
            self.z2m._ensure_bridge()
            if was_managed:
                self.logger.info("Restarting Zigbee2MQTT to apply new settings")
                self.z2m.restart()
        elif was_managed:
            self.z2m.stop()
