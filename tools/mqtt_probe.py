#!/usr/bin/env python3
"""MQTT probe for MQTT Discovery bug and hardware reports.

Connects to your broker, listens for a while, and saves what it saw (Home Assistant discovery configs,
Zigbee2MQTT bridge information, one sample state message per device, firmware/OTA data) into one JSON file you can
attach to a GitHub issue. Nothing is published to the broker.

  python3 tools/mqtt_probe.py --host 192.168.1.10 --seconds 30 --redact

Credentials, Zigbee network keys, PAN IDs and the Zigbee2MQTT config are always removed. With --redact, device
names, IEEE addresses, MAC addresses and IPv4 addresses are replaced with stable placeholders too.
Needs: pip install paho-mqtt
"""
import argparse
import collections
import getpass
import json
import os
import re
import sys
import time

SECRET_KEYS = {"network_key", "pan_id", "ext_pan_id", "password", "pass", "user", "username", "token", "api_key",
               "apikey", "secret", "key", "psk"}
IEEE = re.compile(r"0x[0-9a-fA-F]{16}")
MAC = re.compile(r"\b(?:[0-9A-Fa-f]{2}[:-]){5}[0-9A-Fa-f]{2}\b")
IPV4 = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")
MAX_DISCOVERY, MAX_STATES, MAX_RESPONSES, MAX_PAYLOAD = 400, 200, 60, 4000


def _loads(raw):
    try:
        return json.loads(raw)
    except (ValueError, TypeError):
        return None


def strip_secrets(obj):
    """Remove secret-looking keys, recursively."""
    if isinstance(obj, dict):
        return {k: strip_secrets(v) for k, v in obj.items() if str(k).lower() not in SECRET_KEYS}
    if isinstance(obj, list):
        return [strip_secrets(v) for v in obj]
    return obj


class Probe:
    def __init__(self, prefix="homeassistant", base="zigbee2mqtt", redact=False):
        self.prefix, self.base, self.redact = prefix.strip("/"), base.strip("/"), redact
        self.discovery = collections.defaultdict(list)
        self.bridge = {}
        self.devices = []
        self.states = {}
        self.firmware = {}
        self.responses = []
        self.other_topics = collections.Counter()
        self.messages = 0

    # ---------------------------------------------------------------- input
    def handle(self, topic, payload, retained=False):
        text = payload.decode("utf-8", "replace") if isinstance(payload, (bytes, bytearray)) else str(payload)
        self.messages += 1
        if topic.startswith(self.prefix + "/") and topic.endswith("/config"):
            data = _loads(text)
            if isinstance(data, dict):
                comp = topic[len(self.prefix) + 1:].split("/")[0]
                if len(self.discovery[comp]) < MAX_DISCOVERY:
                    self.discovery[comp].append({"topic": topic, "config": strip_secrets(data)})
            return
        if topic.startswith(self.base + "/bridge/"):
            sub = topic[len(self.base) + len("/bridge/"):]
            data = _loads(text)
            if sub == "info" and isinstance(data, dict):
                data.pop("config", None)
                data.pop("network", None)
                self.bridge["info"] = strip_secrets(data)
            elif sub == "state":
                self.bridge["state"] = data if data is not None else text.strip()
            elif sub == "devices" and isinstance(data, list):
                self.devices = [self._device_summary(d) for d in data if isinstance(d, dict)]
            elif sub == "groups" and isinstance(data, list):
                self.bridge["groups"] = len(data)
            elif sub.startswith("response/") and len(self.responses) < MAX_RESPONSES:
                self.responses.append({"topic": topic, "payload": strip_secrets(data) if data is not None else text[:300]})
            return
        rest = topic[len(self.base) + 1:] if topic.startswith(self.base + "/") else None
        if rest and "/" not in rest:
            data = _loads(text)
            if isinstance(data, dict):
                if "update" in data and isinstance(data["update"], dict):
                    self.firmware[topic] = data["update"]
                if topic not in self.states and len(self.states) < MAX_STATES:
                    self.states[topic] = strip_secrets(data)
            elif topic not in self.states and len(self.states) < MAX_STATES:
                self.states[topic] = text[:MAX_PAYLOAD]
            return
        self.other_topics[topic.split("/")[0]] += 1

    @staticmethod
    def _device_summary(d):
        df = d.get("definition") or {}
        return {"friendly_name": d.get("friendly_name"), "ieee_address": d.get("ieee_address"), "type": d.get("type"),
                "vendor": df.get("vendor") or d.get("manufacturer"), "model": df.get("model") or d.get("model_id"),
                "description": df.get("description"), "power_source": d.get("power_source"), "supported": d.get("supported"),
                "disabled": d.get("disabled"), "interview_completed": d.get("interview_completed"),
                "supports_ota": df.get("supports_ota"), "software_build_id": d.get("software_build_id")}

    # --------------------------------------------------------------- output
    def _names(self):
        names = {d["friendly_name"] for d in self.devices if d.get("friendly_name")}
        for items in self.discovery.values():
            for item in items:
                n = (item["config"].get("device") or item["config"].get("dev") or {})
                if isinstance(n, dict) and n.get("name"):
                    names.add(str(n["name"]))
        return sorted((n for n in names if len(n) > 2), key=len, reverse=True)

    def _scrubber(self):
        if not self.redact:
            return lambda s: s
        token = {n: f"device-{i + 1}" for i, n in enumerate(sorted(self._names()))}
        order = sorted(token, key=len, reverse=True)
        ieee = {}

        def scrub(text):
            for n in order:
                text = text.replace(n, token[n])
            text = IEEE.sub(lambda m: ieee.setdefault(m.group(0).lower(), f"0xIEEE{len(ieee) + 1:04d}"), text)
            return IPV4.sub("x.x.x.x", MAC.sub("xx:xx:xx:xx:xx:xx", text))
        return scrub

    def _walk(self, obj, scrub):
        if isinstance(obj, dict):
            return {scrub(str(k)): self._walk(v, scrub) for k, v in obj.items()}
        if isinstance(obj, list):
            return [self._walk(v, scrub) for v in obj]
        return scrub(obj) if isinstance(obj, str) else obj

    def report(self, seconds=None):
        scrub = self._scrubber()
        update_cfgs = [i for i in self.discovery.get("update", [])]
        out = {
            "probe": {"tool": "mqtt_probe", "redacted": self.redact, "seconds": seconds, "messages": self.messages,
                      "created": time.strftime("%Y-%m-%d %H:%M:%S")},
            "summary": {"discovery_entities": {k: len(v) for k, v in sorted(self.discovery.items())},
                        "zigbee_devices": len(self.devices), "state_samples": len(self.states),
                        "firmware_entities": len(update_cfgs), "other_topic_roots": dict(self.other_topics.most_common(10))},
            "bridge": self.bridge, "devices": self.devices, "firmware_state_samples": self.firmware,
            "discovery": dict(self.discovery), "state_samples": self.states, "responses": self.responses,
        }
        return self._walk(out, scrub)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--host", required=True)
    ap.add_argument("--port", type=int, default=1883)
    ap.add_argument("--user")
    ap.add_argument("--password", help="or set MQTT_PASSWORD, or you will be asked")
    ap.add_argument("--tls", action="store_true")
    ap.add_argument("--prefix", default="homeassistant", help="discovery prefix")
    ap.add_argument("--base", default="zigbee2mqtt", help="Zigbee2MQTT base topic")
    ap.add_argument("--seconds", type=int, default=30, help="how long to listen (battery devices report rarely: use longer)")
    ap.add_argument("--redact", action="store_true", help="replace device names, addresses and IPs with placeholders")
    ap.add_argument("--out", help="output file (default mqtt-probe-<time>.json)")
    args = ap.parse_args(argv)
    try:
        import paho.mqtt.client as mqtt
    except ImportError:
        sys.exit("This tool needs paho-mqtt:  pip install paho-mqtt")
    password = args.password or os.environ.get("MQTT_PASSWORD")
    if args.user and password is None:
        password = getpass.getpass("MQTT password: ")

    probe = Probe(args.prefix, args.base, args.redact)
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="mqtt-probe")
    except AttributeError:
        client = mqtt.Client(client_id="mqtt-probe")
    if args.user:
        client.username_pw_set(args.user, password)
    if args.tls:
        client.tls_set()
    topics = [f"{args.prefix}/#", f"{args.base}/bridge/#", f"{args.base}/+"]

    def on_connect(c, u, flags, rc, props=None):
        failed = rc.is_failure if hasattr(rc, "is_failure") else rc != 0
        if failed:
            sys.exit(f"Broker refused the connection: {rc}")
        c.subscribe([(t, 0) for t in topics])

    client.on_connect = on_connect
    client.on_message = lambda c, u, m: probe.handle(m.topic, m.payload, bool(m.retain))
    try:
        client.connect(args.host, args.port, keepalive=30)
    except OSError as exc:
        sys.exit(f"Could not connect to {args.host}:{args.port}: {exc}")
    client.loop_start()
    print(f"Listening for {args.seconds}s (discovery '{args.prefix}', Zigbee2MQTT '{args.base}')...")
    time.sleep(args.seconds)
    client.loop_stop()
    client.disconnect()

    report = probe.report(args.seconds)
    path = args.out or time.strftime("mqtt-probe-%Y%m%d-%H%M%S.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2, sort_keys=False)
    s = report["summary"]
    print(f"Saved {path}: {probe.messages} messages, {sum(s['discovery_entities'].values())} discovery entities "
          f"{s['discovery_entities']}, {s['zigbee_devices']} Zigbee devices, {s['firmware_entities']} firmware entities.")
    if not probe.messages:
        print("Nothing was received. Check the host, credentials and discovery prefix.")
    print("Please skim the file before attaching it. Use --redact to hide device names and addresses.")


if __name__ == "__main__":
    main()
