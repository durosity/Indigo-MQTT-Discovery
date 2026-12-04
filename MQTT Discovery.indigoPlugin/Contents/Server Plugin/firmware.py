# -*- coding: utf-8 -*-
"""Firmware (OTA) update tracking for MQTT discovery 'update' entities.

Update entities do not become Indigo devices of their own. Their state is folded onto the main Indigo device
of the same physical device (firmwareStatus / firmwareInstalled / firmwareLatest), summarised on the Zigbee2MQTT
bridge device, announced through a trigger event, and installs are started only by an explicit action.
"""
import json
import threading
import time

import indigo

OTA_PATH = "/bridge/request/device/ota_update/"
CHECK_SPACING = 3.0   # seconds between per-device update checks (sleepy devices answer slowly)


def _s(v):
    return None if v is None or v == "" else str(v)


def _json(text):
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return None


class Firmware:
    def __init__(self, plugin):
        self.p = plugin
        self.ents = {}          # unique id -> entity record
        self.checking = False
        self.spacing = CHECK_SPACING

    # ------------------------------------------------------------ registry
    def register(self, uid, disco_topic, cfg):
        name = (cfg.get("device") or {}).get("name") or cfg.get("name") or uid
        old = self.ents.get(uid) or {}
        ent = {"uid": uid, "disco": disco_topic, "cfg": cfg, "name": str(name), "ident": self.p._device_ident(cfg),
               "installed": old.get("installed"), "latest": old.get("latest"), "state": old.get("state"),
               "progress": old.get("progress"), "status": old.get("status", "unknown"), "prev_status": old.get("prev_status")}
        self.p._unmap_virtual("fw", uid)
        self.ents[uid] = ent
        topics = []
        for role in ("state_topic", "latest_version_topic"):
            t = cfg.get(role)
            if t:
                self.p._map_virtual(t, ("fw", uid, role))
                topics.append(t)
        self.p._subscribe(topics)
        self.p.logger.debug(f'Firmware: tracking updates for "{ent["name"]}"')
        self.refresh_parent(ent["ident"])

    def remove_discovery(self, disco_topic):
        for uid in [u for u, e in self.ents.items() if e["disco"] == disco_topic]:
            ent = self.ents.pop(uid)
            self.p._unmap_virtual("fw", uid)
            self._summary(ent)

    # ------------------------------------------------------------- parsing
    def handle(self, uid, role, text, retain):
        ent = self.ents.get(uid)
        if not ent:
            return
        if self.p.debug:
            self.p.logger.debug(f'Firmware payload for "{ent["name"]}" ({role}): {text[:300]}')
        if role == "state_topic":
            self._parse_main(ent, text)
        else:
            self._parse_latest(ent, text)
        self._changed(ent, retain)

    def _parse_main(self, ent, text):
        cfg = ent["cfg"]
        data = _json(text)
        nested = data.get("update") if isinstance(data, dict) and isinstance(data.get("update"), dict) else None
        if nested is not None:
            ent["installed"] = _s(nested.get("installed_version")) or ent["installed"]
            ent["latest"] = _s(nested.get("latest_version")) or ent["latest"]
            ent["state"] = nested.get("state") or ent["state"]
            ent["progress"] = nested.get("progress")
            return
        if isinstance(data, dict) and any(k in data for k in ("installed_version", "latest_version", "in_progress")):
            ent["installed"] = _s(data.get("installed_version")) or ent["installed"]
            ent["latest"] = _s(data.get("latest_version")) or ent["latest"]
            if "in_progress" in data:
                ent["state"] = "updating" if data.get("in_progress") else "idle"
            ent["progress"] = data.get("update_percentage")
            return
        if isinstance(data, dict) and "update_available" in data and not cfg.get("value_template"):
            ent["state"] = "available" if data.get("update_available") else "idle"
            return
        val = self.p._render(cfg.get("value_template"), text)
        if val:
            ent["installed"] = val
        elif data is None and text.strip():
            ent["installed"] = text.strip()

    def _parse_latest(self, ent, text):
        cfg = ent["cfg"]
        data = _json(text)
        if isinstance(data, dict) and isinstance(data.get("update"), dict):
            ent["latest"] = _s(data["update"].get("latest_version")) or ent["latest"]
            return
        if isinstance(data, dict) and "latest_version" in data:
            ent["latest"] = _s(data.get("latest_version")) or ent["latest"]
            return
        val = self.p._render(cfg.get("latest_version_template"), text)
        if val:
            ent["latest"] = val
        elif data is None and text.strip() and not cfg.get("latest_version_template"):
            ent["latest"] = text.strip()

    @staticmethod
    def _status(ent):
        st = ent["state"]
        if st == "updating":
            return "updating"
        if st in ("available", "scheduled"):
            return "update available"
        if st in ("idle", "up-to-date", "up_to_date"):
            return "up to date"
        if ent["installed"] and ent["latest"]:
            return "update available" if ent["installed"] != ent["latest"] else "up to date"
        return "unknown"

    def status_text(self, ent):
        if ent["status"] == "updating":
            try:
                return f"updating {int(float(ent['progress']))}%"
            except (TypeError, ValueError):
                return "updating"
        return ent["status"]

    # ------------------------------------------------------------- changes
    def _changed(self, ent, retain):
        ent["status"] = self._status(ent)
        new, old = ent["status"], ent["prev_status"]
        ent["prev_status"] = new
        self.refresh_parent(ent["ident"])
        self._summary(ent)
        if new == old or old is None:
            return
        who = ent["name"]
        if new == "update available":
            self.p.logger.info(f'Firmware update available for "{who}"'
                               + (f" ({ent['installed']} -> {ent['latest']})" if ent["installed"] and ent["latest"] else ""))
        elif new == "updating":
            self.p.logger.info(f'Firmware update started on "{who}"')
        elif old == "updating":
            self.p.logger.info(f'Firmware update finished on "{who}"' + (f" (now {ent['installed']})" if ent["installed"] else ""))
        if not retain:
            when = {"update available": "available", "updating": "started"}.get(new) or ("finished" if old == "updating" else None)
            if when:
                self._fire(when, ent)

    def _fire(self, when, ent):
        for trig in list(self.p.triggers.values()):
            if trig.pluginTypeId != "firmwareUpdate":
                continue
            props = trig.pluginProps
            if (props.get("when") or "available") != when:
                continue
            want = (props.get("zigbeeDevice") or "").strip()
            if want and want != ent["name"]:
                continue
            indigo.trigger.execute(trig)

    def refresh_parent(self, ident):
        """Write firmware state onto the main Indigo device of this physical device."""
        if not ident:
            return
        target = self.p._primary_for(ident)
        ents = [e for e in self.ents.values() if e["ident"] == ident]
        if target is None or not ents:
            return
        ent = ents[0]
        self.p._set(target, "firmwareStatus", self.status_text(ent))
        self.p._set(target, "firmwareInstalled", ent["installed"] or "")
        self.p._set(target, "firmwareLatest", ent["latest"] or "")

    # ------------------------------------------------------ bridge summary
    def instance_of(self, ent):
        for inst in self.p._z2m_instances():
            for key in ("command_topic", "state_topic"):
                if (ent["cfg"].get(key) or "").startswith(inst.base() + "/"):
                    return inst
        return None

    def is_z2m(self, ent):
        return OTA_PATH in (ent["cfg"].get("command_topic") or "")

    def available(self, inst=None):
        out = [e for e in self.ents.values() if e["status"] in ("update available", "updating")]
        if inst is not None:
            out = [e for e in out if self.instance_of(e) is inst]
        return sorted(out, key=lambda e: e["name"].lower())

    def _summary(self, ent):
        inst = self.instance_of(ent)
        if inst is None:
            return
        pending = [e for e in self.available(inst) if e["status"] == "update available"]
        text = ", ".join(e["name"] + (f" ({e['installed']}->{e['latest']})" if e["installed"] and e["latest"] else "")
                         for e in pending)
        inst._bridge_states(updatesAvailable=len(pending), updateList=text)

    # --------------------------------------------------------------- menus
    def choices(self, inst=None, only_available=False, z2m_only=True):
        out = []
        for e in self.ents.values():
            if z2m_only and not self.is_z2m(e):
                continue
            if inst is not None and self.instance_of(e) is not inst:
                continue
            if only_available and e["status"] != "update available":
                continue
            out.append((e["name"], e["name"]))
        return sorted(out, key=lambda x: x[1].lower())

    def log_report(self):
        if not self.ents:
            self.p.logger.info("No firmware update entities have been discovered yet (Zigbee2MQTT publishes them "
                               "for devices that support over-the-air updates)")
            return
        for e in sorted(self.ents.values(), key=lambda x: x["name"].lower()):
            self.p.logger.info(f'Firmware: {e["name"]}: {self.status_text(e)}'
                               + (f" (installed {e['installed']}, latest {e['latest']})" if e["installed"] or e["latest"] else ""))

    def log_entities(self):
        """Diagnostic: what the update entities look like (to report back from real hardware)."""
        for e in self.ents.values():
            keep = {k: e["cfg"].get(k) for k in ("command_topic", "payload_install", "state_topic", "value_template",
                                                  "latest_version_topic", "latest_version_template", "device_class")}
            self.p.logger.info(f'Firmware entity "{e["name"]}": {json.dumps(keep)} -> state={e["state"]}, '
                               f'installed={e["installed"]}, latest={e["latest"]}')

    # ------------------------------------------------------------ requests
    def check(self, inst=None, name=None):
        targets = [e for e in self.ents.values() if self.is_z2m(e) and (name is None or e["name"] == name)
                   and (inst is None or self.instance_of(e) is inst)]
        if not targets:
            self.p.logger.info("No Zigbee devices with firmware update support found to check")
            return False
        if self.checking:
            self.p.logger.info("A firmware check is already running")
            return False
        self.checking = True
        threading.Thread(target=self._check_worker, args=(targets,), name="z2m-fw-check", daemon=True).start()
        return True

    def _check_worker(self, targets):
        try:
            skipped = 0
            self.p.logger.info(f"Checking {len(targets)} device(s) for firmware updates (one at a time; "
                               "sleeping battery devices may not answer until they wake)")
            for e in targets:
                inst = self.instance_of(e)
                parent = self.p._primary_for(e["ident"]) if e["ident"] else None
                if parent is not None and any(v is False for v in self.p.avail.get(parent.id, {}).values()):
                    skipped += 1
                    continue
                if inst is not None:
                    self.p._publish(f"{inst.base()}{OTA_PATH}check", json.dumps({"id": e["name"]}))
                if self.spacing:
                    time.sleep(self.spacing)
            if skipped:
                self.p.logger.info(f"Skipped {skipped} offline device(s)")
        finally:
            self.checking = False

    def install(self, name):
        ent = next((e for e in self.ents.values() if e["name"] == name), None)
        if ent is None:
            self.p.logger.error(f'No firmware update entity found for "{name}"')
            return False
        cfg = ent["cfg"]
        topic, payload = cfg.get("command_topic"), cfg.get("payload_install")
        if payload is None and self.is_z2m(ent):
            payload = {"id": ent["name"]}
        if isinstance(payload, (dict, list)):
            payload = json.dumps(payload)
        if not topic or payload is None:
            self.p.logger.error(f'"{name}" cannot be updated from here (no install command published)')
            return False
        if ent["status"] == "updating":
            self.p.logger.info(f'"{name}" is already updating')
            return False
        if self.p._publish(topic, str(payload)):
            self.p.logger.warning(f'Firmware update requested for "{name}". This can take up to an hour - keep it powered '
                                  "and in range (press a button on battery devices if it does not start)")
            return True
        return False

    def on_response(self, inst, kind, text):
        resp = _json(text)
        if not isinstance(resp, dict):
            return
        data = resp.get("data") or {}
        who = data.get("id") or "device"
        err = str(resp.get("error") or "")[:160]
        if kind == "check":
            if resp.get("status") == "ok":
                self.p.logger.info(f'Firmware: update available for "{who}"' if data.get("updateAvailable")
                                   else f'Firmware: "{who}" is up to date')
            else:
                self.p.logger.warning(f'Firmware check failed for "{who}": {err or "no reason given"}')
        elif kind == "update":
            if resp.get("status") == "ok":
                self.p.logger.info(f'Firmware update of "{who}" completed')
            else:
                self.p.logger.error(f'Firmware update of "{who}" failed: {err or "no reason given"}')
