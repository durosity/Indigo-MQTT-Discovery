# Changelog

Versions use the Indigo Plugin Store format (8 characters max, e.g. 1.00.0). The 0.0.x builds before 1.00.0 were private test builds.

## 1.00.0
First public release.

- **Discovery to Indigo devices**: switch, siren, light (brightness / RGB / colour temperature), sensor, binary sensor, device tracker, climate,
  cover, fan, lock, button, scene, number, select and text. Home Assistant abbreviations, `~` base topics, Jinja2 templates, availability lists,
  JSON attributes and device-based discovery.
- **Indigo to MQTT exporter** for relays, dimmers (with colour), sensors, thermostats, speed controls and action groups, with commands back.
- **Zigbee2MQTT**: use an existing install or let the plugin install and run it. Bridge device, pairing, rename, remove, restart, device list, ignore list,
  support for several Zigbee networks, and the *Button / Zigbee Action Received* trigger with rotary/step support.
- **Backups** (scheduled, offsite copy, retention, restore, safety backup before updates) and a daily update check.
- **Firmware (OTA) updates**: status, summary, trigger event, checks and explicit confirmed installs. Never automatic.
- **Battery** roll-up to the main device, a *Battery Level Dropped Below* trigger and a battery report.
- **Last seen / link quality** states; Indigo **device subtypes**.
- **Set White Level / Temperature** action; MQTT version, client ID, log level and MQTT message logging options.
- **Demo virtual device** that simulates every supported type, plus a hardware-free test suite and a probe tool for bug reports.
