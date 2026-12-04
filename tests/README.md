# Tests

A fake Indigo and an in-memory MQTT broker drive the real plugin code, so the whole discovery, command, Zigbee2MQTT bridge,
backup, battery and firmware logic can be tested without Indigo, a broker or any hardware.

    pip install paho-mqtt jinja2 pyyaml
    python3 tests/run_all.py

`harness.py` is the fake Indigo. The suites are `run_regress.py` (the built-in demo device end to end), `run_battery.py`,
`run_features.py`, `smoke_z2m.py` and `test_probe.py` (the probe tool).
