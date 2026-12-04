# Roadmap

## Needs real hardware first
- **Verify against real Zigbee2MQTT output**: availability handling, the discovery shape of `update` (firmware) entities, group entities, the `action` sensor options,
  and whether `last_seen`/`linkquality` arrive as assumed. *Zigbee2MQTT: Log Firmware Entities (diagnostic)* and `tools/mqtt_probe.py` exist to collect this.
- **Managed install on a real Mac**: Node/pnpm detection, first-start build time, the generated config (`version: 5`), the `ZIGBEE2MQTT_CONFIG_*` overrides
  (including `availability.enabled`), network adapters, and restore with a real coordinator.
- **Colour lights**: xy / hs conversion and the Indigo colour states on real bulbs.
- **Thermostat, fan, cover and lock mappings** onto Indigo device types, and how Indigo shows battery level and subtypes for plugin devices.
- **Firmware install flow**: progress reporting and what failure looks like on real devices.

## Later
- More components: camera, vacuum, humidifier, alarm control panel, event, valve, water heater, lawn mower.
- Climate presets and swing, fan oscillation and direction, cover tilt.
- A separate broker per Zigbee network (currently one broker, several base topics).
- Zigbee network map.
- Option to skip creating the separate battery device once the level is on the main device, and `battery_low` binary sensors.
- Firmware: an update queue / "install all" with safeguards, and optional scheduling.
- Export more Indigo device types (multi-IO, sprinklers) and Indigo variables.
- Per-model polish for popular devices once real payloads are available.
