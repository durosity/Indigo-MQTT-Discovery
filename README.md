# MQTT Discovery for Indigo

Zero-config MQTT for [Indigo](https://www.indigodomo.com), modelled on Home Assistant. Point it at your
broker and anything that publishes **MQTT Discovery** (Zigbee2MQTT, Tasmota, ESPHome, Shelly, Frigate and
many more) turns into native Indigo devices automatically: no triggers, no actions, no per-device setup.
It can also run **Zigbee2MQTT for you**, and publish your Indigo devices back out to MQTT.

**Status: test release.** Built and tested against a simulator (a virtual MQTT device is built in), but not yet
against real hardware. If you have Zigbee2MQTT, Tasmota, ESPHome or similar, please try it and tell me what
happens: see [Reporting problems](#reporting-problems) and the [probe tool](tools/mqtt_probe.py).

## Install

1. Download `MQTT-Discovery-<version>.indigoplugin.zip` from the [latest release](https://github.com/durosity/Indigo-MQTT-Discovery/releases/latest) and double-click the unzipped plugin.
2. In the plugin settings enter the **broker host and port** (and a username/password if needed). The plugin installs `paho-mqtt` and `jinja2` itself.
3. That's it. Discovered devices appear in an *MQTT Discovery* device folder.

Developed against **Indigo 2026.1** (Python 3.11 plugin environment). Other recent Indigo versions should work but are untested.

**No hardware yet?** *Plugins → MQTT Discovery → Demo: Publish Virtual Test Device* creates 18 simulated
devices covering every supported type, and the simulator answers commands like a real device would.

## What it creates

| Discovery component | Indigo device |
| - | - |
| `switch`, `siren` | Relay |
| `light` | Dimmer (brightness, RGB, colour temperature; default and JSON schemas) or Relay |
| `sensor`, `binary_sensor`, `device_tracker` | Sensor (with Indigo subtypes: motion, door/window, temperature, humidity...) |
| `climate` | Thermostat (mode, setpoints, fan, humidity, heating/cooling state) |
| `cover` | Dimmer (brightness = position) plus a *Cover: Stop* action; Blind subtype |
| `fan` | Speed Control, plus a preset action |
| `lock` | Relay (on = locked) plus a *Lock: Open Latch* action |
| `button`, `scene` | Relay that acts as a momentary press |
| `number`, `select`, `text` | Custom device plus Set / Choose actions |
| `update` | No device: firmware status is shown on the main device (see [Firmware updates](#firmware-updates)) |

Also supported: Home Assistant abbreviations, `~` base topics, Jinja2 value and command templates, availability
(single or list), `json_attributes_topic`, and device-based discovery (`homeassistant/device/.../config`).
Each physical device's entities are grouped: the plugin knows which Indigo devices belong together.

Every entity becomes its own Indigo device named *Device Name Entity Name*, so native controls, HomeKit bridges and
control pages work. Devices are marked unavailable (Indigo error state) when their availability topic says so or the broker is offline.

## Indigo → MQTT (export)

Add an **Indigo to MQTT Exporter** device and tick the devices and action groups to publish. Relays, dimmers (including colour),
sensors, thermostats and speed controls appear in Home Assistant (or anything that reads discovery) automatically, action groups
become buttons, and commands work back. Devices created by this plugin are never exported.

## Zigbee (via Zigbee2MQTT)

Zigbee devices reach Indigo through [Zigbee2MQTT](https://www.zigbee2mqtt.io), which turns Zigbee radio traffic into MQTT.
In the settings, *Zigbee2MQTT* can be:

* **Use an existing Zigbee2MQTT** (Docker, Raspberry Pi, ...): devices appear automatically and you get a *Zigbee2MQTT Bridge* device.
* **Run Zigbee2MQTT inside this plugin**: downloads and installs the latest release, writes the config, starts and stops it with Indigo and
  restarts it if it crashes. Needs Node.js 20 or newer (`brew install node@22`) and a Zigbee adapter (USB, or a network adapter such as
  `tcp://192.168.1.50:6638`). Then use *Plugins → MQTT Discovery → Zigbee2MQTT: Install / Update*. The web interface is localhost-only unless you allow network access.
* **Off.**

You can also add **more Zigbee2MQTT base topics** for a second Zigbee network; each gets its own bridge device, pairing, backups and firmware tracking.

The bridge device shows status, version, coordinator, device count, whether pairing is open, last joined device, last backup and available updates.
Actions and menu items: **open/close pairing**, **rename** and **remove** devices, **restart** Zigbee2MQTT, **show Zigbee devices**, and an **ignore list**
for devices that should never become Indigo devices.

### Remotes, buttons and dials
Every press fires the **Button / Zigbee Action Received** trigger event (even repeated identical presses, and never from stale retained data after a reconnect),
and records *Last Action*, *Last Action Time*, *Action Detail* and a signed *Action Step* (e.g. +30 / -50 for rotary dials) on the action device.

### Battery
Battery sensors' levels are also copied onto the physical device's main Indigo device as Indigo's built-in battery level, so battery lists and other plugins see them.
The **Battery Level Dropped Below** trigger fires once when a device falls under your percentage and re-arms after it recovers. *Show Battery Levels* lists everything, lowest first.

### Last seen and link quality
Each physical device's main Indigo device carries *Last Seen* and *Link Quality* states.

### Backups
Your paired devices and network key live in Zigbee2MQTT's data folder; lose it and every device needs re-pairing.

* **Automatic backups** (default daily, keep 14): requested from Zigbee2MQTT over MQTT, so they work for existing installs too, with a fallback to zipping the local data folder.
* **Also Copy Backups To** a NAS or another drive.
* **Back Up Now**, **Show Backups in Finder** and a *Back Up* action for schedules.
* A **safety backup is always taken before updating** Zigbee2MQTT; if it fails the update is cancelled.
* **Restore Backup...** (managed mode): stops Zigbee2MQTT, keeps the current data in a `data.before-restore-...` folder, restores, restarts.
* **Check for Updates** (also daily) shows the latest Zigbee2MQTT version and an *Update Available* flag on the bridge device.

### Firmware updates
Firmware (OTA) status shows on the device's main Indigo device (*Firmware Status / Installed / Latest*) and as a count and list on the bridge device.
The **Firmware Update** trigger event fires when an update becomes available, starts or finishes. Updates are **never** installed automatically: use the
*Zigbee: Install Firmware Update* action (it needs a confirm tick). *Zigbee: Check for Firmware Updates* asks one device or all of them, one at a time, skipping offline ones.

## Other actions and menu items

* **Publish MQTT Message** action (supports Indigo variable and device substitution) and an **MQTT Raw Topic** device for anything that doesn't use discovery.
* **Set White Level / Temperature**: brightness and colour temperature in one command.
* *Reconnect*, *Re-scan Discovery Topics*, *Re-publish Exported Devices*, demo controls, *Toggle Debug Logging*.

## Settings

Broker host/port/credentials/TLS, MQTT version (3.1 / 3.1.1 / 5) and client ID, discovery prefix, device folder, skip disabled/diagnostic entities,
delete devices whose discovery config is removed, device subtypes, battery on main device, Fahrenheit conversion, exporter base topic and retain,
Zigbee2MQTT options (above), log level and *Log MQTT Messages*.

## Reporting problems

1. Turn on **Debug Logging** (and *Log MQTT Messages* if it's about what arrived) in the plugin settings.
2. Run the [probe tool](tools/mqtt_probe.py) against your broker; it saves the discovery payloads and Zigbee2MQTT bridge data (credentials, network keys and, with `--redact`, device names and addresses are removed):
   `python3 tools/mqtt_probe.py --host 192.168.1.10 --seconds 30 --redact`
3. Open an [issue](https://github.com/durosity/Indigo-MQTT-Discovery/issues/new/choose) and attach the probe output and the relevant Event Log lines. For hardware you have working (or not), use the *Hardware report* template.

For firmware updates in particular, *Plugins → MQTT Discovery → Zigbee2MQTT: Log Firmware Entities (diagnostic)* prints what the plugin sees.

## Development

The plugin is the `MQTT Discovery.indigoPlugin` bundle. `tests/` has a fake Indigo and an in-memory broker that drive the real plugin code
(`python3 tests/run_all.py`; needs `paho-mqtt`, `jinja2` and `pyyaml`). See [ROADMAP.md](ROADMAP.md) for what is next and what needs real hardware, and [CHANGELOG.md](CHANGELOG.md).

## Licence

MIT. See [LICENSE](LICENSE).
