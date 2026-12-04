"""Run every test suite. Needs: pip install paho-mqtt jinja2 pyyaml"""
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SUITES = ["run_regress.py", "run_battery.py", "run_features.py", "smoke_z2m.py", "test_probe.py"]
failed = []
for suite in SUITES:
    r = subprocess.run([sys.executable, os.path.join(HERE, suite)], capture_output=True, text=True)
    summary = next((l for l in reversed(r.stdout.splitlines()) if "passed" in l), r.stdout[-200:] + r.stderr[-400:])
    print(f"{suite:20} {summary.strip()}")
    if r.returncode:
        failed.append(suite)
sys.exit(1 if failed else 0)
