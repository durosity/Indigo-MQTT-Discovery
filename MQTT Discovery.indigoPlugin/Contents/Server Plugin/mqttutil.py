# -*- coding: utf-8 -*-
"""Pure helpers: discovery normalisation, templating, colour/temperature maths."""
import colorsys
import json

from jinja2.sandbox import SandboxedEnvironment

ORIGIN_NAME = "Indigo MQTT Discovery"

SUPPORTED_COMPONENTS = (
    "switch", "siren", "light", "sensor", "binary_sensor", "device_tracker",
    "climate", "cover", "fan", "lock", "button", "scene", "number", "select", "text", "update",
)

# Home Assistant discovery abbreviations -> full names
ABBREVIATIONS = {
    "act_t": "action_topic", "act_tpl": "action_template",
    "avty": "availability", "avty_t": "availability_topic", "avty_tpl": "availability_template",
    "bri_cmd_t": "brightness_command_topic", "bri_cmd_tpl": "brightness_command_template",
    "bri_scl": "brightness_scale", "bri_stat_t": "brightness_state_topic",
    "bri_val_tpl": "brightness_value_template",
    "clr_temp_cmd_t": "color_temp_command_topic", "clr_temp_cmd_tpl": "color_temp_command_template",
    "clr_temp_stat_t": "color_temp_state_topic", "clr_temp_val_tpl": "color_temp_value_template",
    "cmd_t": "command_topic", "cmd_tpl": "command_template",
    "cmps": "components", "curr_hum_t": "current_humidity_topic", "curr_hum_tpl": "current_humidity_template",
    "curr_temp_t": "current_temperature_topic", "curr_temp_tpl": "current_temperature_template",
    "dev": "device", "dev_cla": "device_class", "en": "enabled_by_default", "ent_cat": "entity_category",
    "exp_aft": "expire_after",
    "fan_mode_cmd_t": "fan_mode_command_topic", "fan_mode_cmd_tpl": "fan_mode_command_template",
    "fan_mode_stat_t": "fan_mode_state_topic", "fan_mode_stat_tpl": "fan_mode_state_template",
    "fan_modes": "fan_modes", "ic": "icon", "json_attr_t": "json_attributes_topic",
    "json_attr_tpl": "json_attributes_template",
    "max_mirs": "max_mireds", "min_mirs": "min_mireds",
    "mode_cmd_t": "mode_command_topic", "mode_cmd_tpl": "mode_command_template",
    "mode_stat_t": "mode_state_topic", "mode_stat_tpl": "mode_state_template",
    "l_ver_t": "latest_version_topic", "l_ver_tpl": "latest_version_template", "pl_inst": "payload_install",
    "rel_s": "release_summary", "rel_u": "release_url",
    "o": "origin", "obj_id": "object_id", "ops": "options", "p": "platform",
    "pct_cmd_t": "percentage_command_topic", "pct_cmd_tpl": "percentage_command_template",
    "pct_stat_t": "percentage_state_topic", "pct_val_tpl": "percentage_value_template",
    "pl_avail": "payload_available", "pl_cls": "payload_close", "pl_home": "payload_home",
    "pl_lock": "payload_lock", "pl_not_avail": "payload_not_available", "pl_not_home": "payload_not_home",
    "pl_off": "payload_off", "pl_on": "payload_on", "pl_open": "payload_open", "pl_prs": "payload_press",
    "pl_stop": "payload_stop", "pl_unlk": "payload_unlock",
    "pos_clsd": "position_closed", "pos_open": "position_open", "pos_t": "position_topic",
    "pos_tpl": "position_template",
    "pr_mode_cmd_t": "preset_mode_command_topic", "pr_mode_cmd_tpl": "preset_mode_command_template",
    "pr_mode_stat_t": "preset_mode_state_topic", "pr_mode_val_tpl": "preset_mode_value_template",
    "pr_modes": "preset_modes", "ret": "retain", "rgb_cmd_t": "rgb_command_topic",
    "rgb_cmd_tpl": "rgb_command_template", "rgb_stat_t": "rgb_state_topic", "rgb_val_tpl": "rgb_value_template",
    "sch": "schema", "set_pos_t": "set_position_topic", "set_pos_tpl": "set_position_template",
    "spd_rng_max": "speed_range_max", "spd_rng_min": "speed_range_min",
    "stat_cla": "state_class", "stat_clsd": "state_closed", "stat_closing": "state_closing",
    "stat_locked": "state_locked", "stat_off": "state_off", "stat_on": "state_on",
    "stat_open": "state_open", "stat_opening": "state_opening", "stat_stopped": "state_stopped",
    "stat_t": "state_topic", "stat_unlocked": "state_unlocked", "stat_val_tpl": "state_value_template",
    "sup_clrm": "supported_color_modes",
    "temp_cmd_t": "temperature_command_topic", "temp_cmd_tpl": "temperature_command_template",
    "temp_hi_cmd_t": "temperature_high_command_topic", "temp_hi_cmd_tpl": "temperature_high_command_template",
    "temp_hi_stat_t": "temperature_high_state_topic", "temp_hi_stat_tpl": "temperature_high_state_template",
    "temp_lo_cmd_t": "temperature_low_command_topic", "temp_lo_cmd_tpl": "temperature_low_command_template",
    "temp_lo_stat_t": "temperature_low_state_topic", "temp_lo_stat_tpl": "temperature_low_state_template",
    "temp_stat_t": "temperature_state_topic", "temp_stat_tpl": "temperature_state_template",
    "temp_unit": "temperature_unit", "uniq_id": "unique_id", "unit_of_meas": "unit_of_measurement",
    "val_tpl": "value_template",
}
DEVICE_ABBREVIATIONS = {
    "ids": "identifiers", "mf": "manufacturer", "mdl": "model", "sw": "sw_version",
    "cns": "connections", "sa": "suggested_area", "hw": "hw_version", "sn": "serial_number",
}


def normalise_config(raw):
    """Expand abbreviations, resolve the '~' base topic, normalise availability."""
    cfg = {ABBREVIATIONS.get(k, k): v for k, v in raw.items()}

    dev = cfg.get("device")
    cfg["device"] = ({DEVICE_ABBREVIATIONS.get(k, k): v for k, v in dev.items()}
                     if isinstance(dev, dict) else {})
    if isinstance(cfg.get("origin"), str) or not isinstance(cfg.get("origin", {}), dict):
        cfg["origin"] = {}

    avail = cfg.get("availability")
    if isinstance(avail, dict):
        avail = [avail]
    fixed = []
    for a in avail if isinstance(avail, list) else []:
        if isinstance(a, dict):
            a = {ABBREVIATIONS.get(k, k): v for k, v in a.items()}
            if "t" in a:
                a["topic"] = a.pop("t")
            fixed.append(a)
    cfg["availability"] = fixed

    base = cfg.get("~")
    if isinstance(base, str):
        def sub(v):
            if isinstance(v, str):
                if v.startswith("~"):
                    return base + v[1:]
                if v.endswith("~"):
                    return v[:-1] + base
            return v
        for k in list(cfg.keys()):
            if k.endswith("_topic"):
                cfg[k] = sub(cfg[k])
        for a in fixed:
            a["topic"] = sub(a.get("topic"))
    return cfg


def expand_device_payload(raw):
    """Home Assistant 'device' discovery (one payload, many components).
    Returns a list of (component, object_id, normalised_cfg)."""
    top = {k: v for k, v in raw.items() if k not in ("cmps", "components")}
    cmps = raw.get("cmps") or raw.get("components") or {}
    dev = top.get("dev") or top.get("device") or {}
    ids = dev.get("ids") or dev.get("identifiers") or "device"
    ident = ids[0] if isinstance(ids, list) and ids else str(ids)
    out = []
    for obj_id, comp in cmps.items():
        if not isinstance(comp, dict):
            continue
        merged = dict(top)
        merged.update(comp)
        platform = merged.pop("p", None) or merged.pop("platform", None)
        cfg = normalise_config(merged)
        cfg["unique_id"] = cfg.get("unique_id") or f"{ident}_{obj_id}"
        if platform:
            out.append((platform, obj_id, cfg))
    return out


# ---------------------------------------------------------------- templating
class Renderer:
    def __init__(self, logger):
        self.log = logger
        self.env = SandboxedEnvironment()
        self.env.filters["is_defined"] = lambda v: v is not None
        self.env.filters["iif"] = lambda v, a=True, b=False, c=None: a if v else b
        self.cache = {}

    def _tpl(self, source):
        tpl = self.cache.get(source)
        if tpl is None:
            tpl = self.cache[source] = self.env.from_string(source)
        return tpl

    def render(self, template, text):
        """Render an incoming value template. Returns None if it renders empty."""
        text = (text or "").strip()
        if not template:
            return text
        try:
            value_json = json.loads(text)
        except ValueError:
            value_json = None
        try:
            out = self._tpl(template).render(value=text, value_json=value_json).strip()
        except Exception as exc:
            self.log.debug(f"Template error ({template}): {exc}")
            return None
        return out or None

    def render_cmd(self, template, value, **extra):
        """Render an outgoing command template. Falls back to the plain value."""
        if not template:
            return value
        try:
            return self._tpl(template).render(value=value, **extra).strip()
        except Exception as exc:
            self.log.debug(f"Command template error ({template}): {exc}")
            return value


# --------------------------------------------------------------- conversions
def convert_temp(value, src, dst):
    if src == dst:
        return value
    return value * 9.0 / 5.0 + 32.0 if src == "C" else (value - 32.0) * 5.0 / 9.0


def fmt_num(num, places=2):
    return f"{num:.{places}f}".rstrip("0").rstrip(".") or "0"


def xy_to_rgb(x, y):
    """CIE xy -> RGB 0-255 (normalised so the brightest channel is 255)."""
    if not y:
        return (0, 0, 0)
    X, Y, Z = x / y, 1.0, (1.0 - x - y) / y
    r = X * 1.656492 - Y * 0.354851 - Z * 0.255038
    g = -X * 0.707196 + Y * 1.655397 + Z * 0.036152
    b = X * 0.051713 - Y * 0.121364 + Z * 1.011530
    r, g, b = max(0.0, r), max(0.0, g), max(0.0, b)
    m = max(r, g, b)
    if m == 0:
        return (0, 0, 0)
    r, g, b = r / m, g / m, b / m

    def gamma(c):
        return 12.92 * c if c <= 0.0031308 else 1.055 * (c ** (1 / 2.4)) - 0.055
    return tuple(int(round(max(0.0, min(1.0, gamma(c))) * 255)) for c in (r, g, b))


def rgb_to_xy(r, g, b):
    def lin(c):
        c = c / 255.0
        return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4
    r, g, b = lin(r), lin(g), lin(b)
    X = r * 0.664511 + g * 0.154324 + b * 0.162028
    Y = r * 0.283881 + g * 0.668433 + b * 0.047685
    Z = r * 0.000088 + g * 0.072310 + b * 0.986039
    total = X + Y + Z
    if total == 0:
        return (0.3127, 0.3290)
    return (round(X / total, 4), round(Y / total, 4))


def hs_to_rgb(h, s):
    r, g, b = colorsys.hsv_to_rgb((h % 360) / 360.0, max(0, min(100, s)) / 100.0, 1.0)
    return (int(round(r * 255)), int(round(g * 255)), int(round(b * 255)))


def rgb_to_hs(r, g, b):
    h, s, _ = colorsys.rgb_to_hsv(r / 255.0, g / 255.0, b / 255.0)
    return (round(h * 360, 1), round(s * 100, 1))
