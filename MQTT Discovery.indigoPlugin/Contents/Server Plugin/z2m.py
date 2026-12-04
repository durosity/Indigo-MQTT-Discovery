# -*- coding: utf-8 -*-
"""Zigbee2MQTT integration: optional managed install/run, bridge status, pairing, events."""
import base64
import glob
import io
import json
import os
import re
import shutil
import signal
import subprocess
import tarfile
import tempfile
import threading
import time
import urllib.request
import zipfile

import indigo

RELEASE_API = "https://api.github.com/repos/Koenkk/zigbee2mqtt/releases/latest"
MIN_NODE = 20
EXTRA_PATHS = ["/opt/homebrew/bin", "/opt/homebrew/opt/node@22/bin", "/opt/homebrew/opt/node@20/bin",
               "/usr/local/bin", "/usr/local/opt/node@22/bin", "/usr/local/opt/node@20/bin", "/usr/bin"]
LOG_RE = re.compile(r"Zigbee2MQTT:(debug|info|warning|error)\s")
BACKUP_PREFIX = "z2m-backup-"
BACKUP_TIMEOUT = 30
TS_RE = re.compile(r"^\s*\d{4}-\d{2}-\d{2}[T ][\d:.,]+Z?:?\s*")
KEY_LINES = ("nterview", "joined", "Connected to MQTT", "Starting Zigbee2MQTT", "Coordinator firmware",
             "Currently", "paired", "Frontend", "frontend", "started", "removed", "left the network")


def _parse_node_major(text):
    m = re.match(r"v?(\d+)\.", (text or "").strip())
    return int(m.group(1)) if m else 0


class Zigbee2MQTT:
    def __init__(self, plugin, base=None):
        self.p = plugin
        self._base = base  # None = the primary instance (can be managed); a string = an extra external instance
        self.proc = None
        self.desired = False
        self.installing = False
        self.process_state = "n/a"
        self.fail_count = 0
        self.started_at = 0.0
        self.next_restart = 0.0
        self.bridge_id = None
        self.bridge_online = None
        self.devices = []
        self.version = ""
        self._started_once = False
        self._backup_req = None
        self._bk_check = 0.0
        self._upd_check = 0.0
        self.latest_version = ""

    # ------------------------------------------------------------- settings
    def pref(self, key, default=""):
        v = self.p.pluginPrefs.get(key, default)
        return default if v is None else v

    def mode(self):
        m = self.pref("z2mMode", "external")
        if self._base is not None:
            return "off" if m == "off" else "external"
        return m

    def base(self):
        if self._base:
            return self._base
        return (self.pref("z2mBaseTopic", "zigbee2mqtt") or "zigbee2mqtt").strip().strip("/")

    def managed(self):
        return self._base is None and self.mode() == "managed"

    # ---------------------------------------------------------------- paths
    def root(self):
        root = self._primary_root()
        if self._base:
            return os.path.join(root, "instances", re.sub(r"[^A-Za-z0-9_.-]+", "_", self._base))
        return root

    def _primary_root(self):
        custom = (self.pref("z2mFolder") or "").strip()
        if custom:
            return os.path.expanduser(custom)
        try:
            base = indigo.server.getInstallFolderPath()
            return os.path.join(base, "Preferences", "Plugins", self.p.pluginId, "zigbee2mqtt")
        except Exception:
            return os.path.expanduser("~/Library/Application Support/MQTT Discovery/zigbee2mqtt")

    def app_dir(self):
        return os.path.join(self.root(), "app")

    def data_dir(self):
        return os.path.join(self.root(), "data")

    def pid_file(self):
        return os.path.join(self.root(), "z2m.pid")

    def is_installed(self):
        return (os.path.exists(os.path.join(self.app_dir(), "index.js"))
                and os.path.isdir(os.path.join(self.app_dir(), "node_modules")))

    def installed_version(self):
        try:
            with open(os.path.join(self.app_dir(), "package.json")) as f:
                return json.load(f).get("version", "")
        except (OSError, ValueError):
            return ""

    def frontend_url(self):
        return f"http://localhost:{self.pref('z2mFrontendPort', '8080') or '8080'}"

    # ---------------------------------------------------------------- status
    def _set_process(self, state):
        self.process_state = state
        self._bridge_states(process=state)

    def _bridge_states(self, **kw):
        if not self.bridge_id:
            return
        try:
            dev = indigo.devices[self.bridge_id]
        except (KeyError, ValueError):
            self.bridge_id = None
            return
        items = [{"key": k, "value": v} for k, v in kw.items() if k in dev.states]
        if items:
            dev.updateStatesOnServer(items)

    def bind_bridge(self, dev):
        self.bridge_id = dev.id
        self._bridge_states(process=self.process_state, version=self.version or self.installed_version(),
                            deviceCount=len(self.devices))

    def unbind_bridge(self, dev_id):
        if self.bridge_id == dev_id:
            self.bridge_id = None

    def _ensure_bridge(self):
        if self.bridge_id:
            return
        primary_base = self.p.z2m.base()
        for dev in indigo.devices.iter("self.mqttZ2MBridge"):
            if (dev.pluginProps.get("baseTopic") or primary_base) == self.base():
                self.bind_bridge(dev)
                return
        name = "Zigbee2MQTT" if self._base is None else f"Zigbee2MQTT ({self._base})"
        dev = indigo.device.create(protocol=indigo.kProtocol.Plugin, name=self.p._unique_name(name),
                                   description="Zigbee2MQTT bridge", pluginId=self.p.pluginId,
                                   deviceTypeId="mqttZ2MBridge", props={"baseTopic": self.base()},
                                   folder=self.p._folder_id())
        self.bind_bridge(dev)
        self.p.logger.info(f'Created Zigbee2MQTT bridge device "{dev.name}"')

    # --------------------------------------------------------------- startup
    def on_startup(self):
        if self.mode() != "off":
            self.process_state = "stopped" if self.managed() else "n/a"
        if self.managed():
            self._ensure_bridge()

    def on_mqtt_connected(self):
        if self.managed() and self.pref("z2mAutoStart", True) and self.is_installed() and not self._started_once:
            self._started_once = True
            self.start()

    def shutdown(self):
        self.stop(quiet=True)

    # ------------------------------------------------------------------ node
    def find_node(self):
        """Return (path, version_string, error). Error is None when usable."""
        cands = []
        custom = (self.pref("z2mNodePath") or "").strip()
        if custom:
            cands.append(os.path.expanduser(custom))
        found = shutil.which("node", path=os.pathsep.join(EXTRA_PATHS + [os.environ.get("PATH", "")]))
        if found:
            cands.append(found)
        cands += sorted(glob.glob(os.path.expanduser("~/.nvm/versions/node/v*/bin/node")), reverse=True)
        seen, last_err = set(), "Node.js was not found"
        for c in cands:
            if c in seen or not os.path.exists(c):
                continue
            seen.add(c)
            try:
                ver = subprocess.run([c, "--version"], capture_output=True, text=True, timeout=15).stdout.strip()
            except Exception as exc:
                last_err = f"Could not run {c}: {exc}"
                continue
            if _parse_node_major(ver) >= MIN_NODE:
                return c, ver, None
            last_err = f"Node.js {ver} at {c} is too old (need v{MIN_NODE} or newer)"
        return None, "", last_err

    def _env(self, node_path):
        env = dict(os.environ)
        env["PATH"] = os.pathsep.join([os.path.dirname(node_path)] + EXTRA_PATHS + [env.get("PATH", "")])
        env["COREPACK_ENABLE_DOWNLOAD_PROMPT"] = "0"
        env["CI"] = "true"
        return env

    # --------------------------------------------------------------- install
    def install(self):
        if self.installing:
            self.p.logger.info("Zigbee2MQTT install is already running")
            return
        self.installing = True
        self._set_process("installing")
        threading.Thread(target=self._install_worker, name="z2m-install", daemon=True).start()

    def _fail(self, msg):
        self.p.logger.error(f"Zigbee2MQTT install failed: {msg}")
        self.installing = False
        self._set_process("install failed")

    def _run(self, cmd, cwd, env, label):
        self.p.logger.debug(f"Running {label}: {' '.join(cmd)}")
        proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        tail = []
        for line in proc.stdout:
            line = line.rstrip()
            if line:
                tail = (tail + [line])[-12:]
                self.p.logger.debug(f"[{label}] {line}")
        code = proc.wait()
        if code != 0:
            self.p.logger.error(f"{label} exited with code {code}. Last output:\n" + "\n".join(tail))
        return code

    def _pnpm_cmd(self, node_path, env):
        d = os.path.dirname(node_path)
        corepack = os.path.join(d, "corepack")
        if os.path.exists(corepack):
            return [corepack, "pnpm"]
        found = shutil.which("pnpm", path=env["PATH"])
        if found:
            return [found]
        npm = os.path.join(d, "npm")
        if os.path.exists(npm):
            tools = os.path.join(self.root(), "tools")
            os.makedirs(tools, exist_ok=True)
            self.p.logger.info("Installing pnpm (package manager required by Zigbee2MQTT)...")
            if self._run([npm, "install", "--prefix", tools, "pnpm"], tools, env, "npm") == 0:
                return [os.path.join(tools, "node_modules", ".bin", "pnpm")]
        return None

    @staticmethod
    def extract_tarball(tar_path, dest):
        """Extract a GitHub release tarball, dropping the top-level folder, refusing unsafe paths."""
        os.makedirs(dest, exist_ok=True)
        real_dest = os.path.realpath(dest)
        with tarfile.open(tar_path) as tar:
            for member in tar.getmembers():
                parts = member.name.split("/", 1)
                if len(parts) < 2 or not parts[1]:
                    continue
                member.name = parts[1]
                target = os.path.realpath(os.path.join(dest, member.name))
                if not (target == real_dest or target.startswith(real_dest + os.sep)):
                    continue
                if member.issym() or member.islnk():
                    continue
                tar.extract(member, dest)

    def _download(self, tmp):
        self.p.logger.info("Looking up the latest Zigbee2MQTT release...")
        req = urllib.request.Request(RELEASE_API, headers={"User-Agent": "indigo-mqtt-discovery"})
        with urllib.request.urlopen(req, timeout=30) as r:
            rel = json.load(r)
        tag, url = rel.get("tag_name", "?"), rel.get("tarball_url")
        if not url:
            raise RuntimeError("could not find a download URL in the GitHub release")
        self.p.logger.info(f"Downloading Zigbee2MQTT {tag}...")
        tar_path = os.path.join(tmp, "z2m.tar.gz")
        req = urllib.request.Request(url, headers={"User-Agent": "indigo-mqtt-discovery"})
        with urllib.request.urlopen(req, timeout=120) as r, open(tar_path, "wb") as f:
            shutil.copyfileobj(r, f)
        return tar_path

    def _install_worker(self, fetch=None):
        app = self.app_dir()
        backup = app + ".old"
        was_running = False
        try:
            node, ver, err = self.find_node()
            if err:
                return self._fail(err + ". Install Node.js 22 (for example: brew install node@22) "
                                        "or set the Node.js path in the plugin settings")
            self.p.logger.info(f"Using Node.js {ver} at {node}")
            env = self._env(node)
            os.makedirs(self.root(), exist_ok=True)
            with tempfile.TemporaryDirectory() as tmp:
                tar_path = (fetch or self._download)(tmp)
                was_running = bool(self.proc and self.proc.poll() is None)
                if self.proc:
                    self.stop(quiet=True)
                if self._has_data():
                    self.p.logger.info("Backing up Zigbee2MQTT data before updating...")
                    try:
                        self._backup_files("pre-update")
                    except Exception as exc:
                        raise RuntimeError(f"update cancelled because the safety backup failed: {exc}")
                if os.path.isdir(app):
                    shutil.rmtree(backup, ignore_errors=True)
                    os.rename(app, backup)
                self.extract_tarball(tar_path, app)

            pnpm = self._pnpm_cmd(node, env)
            if not pnpm:
                raise RuntimeError("could not find or install pnpm (needs corepack or npm alongside Node.js)")
            self.p.logger.info("Installing Zigbee2MQTT dependencies - this can take several minutes...")
            if self._run(pnpm + ["install", "--frozen-lockfile"], app, env, "pnpm install") != 0:
                raise RuntimeError("pnpm install failed (see log above)")
            try:
                with open(os.path.join(app, "package.json")) as f:
                    scripts = json.load(f).get("scripts", {})
            except (OSError, ValueError):
                scripts = {}
            if "build" in scripts:
                self.p.logger.info("Building Zigbee2MQTT...")
                if self._run(pnpm + ["run", "build"], app, env, "pnpm build") != 0:
                    self.p.logger.warning("Build step reported an error; Zigbee2MQTT will try to build itself on first start")
            shutil.rmtree(backup, ignore_errors=True)
            self.version = self.installed_version()
            self.installing = False
            self._set_process("stopped")
            self._bridge_states(version=self.version)
            self.p.logger.info(f"Zigbee2MQTT {self.version} installed")
            if was_running or self.pref("z2mAutoStart", True):
                self.start()
        except Exception as exc:
            if os.path.isdir(backup) and not self.is_installed():
                shutil.rmtree(app, ignore_errors=True)
                os.rename(backup, app)
            self._fail(str(exc))

    # ---------------------------------------------------------------- config
    def mqtt_url(self):
        host = (self.p.pluginPrefs.get("brokerHost") or "localhost").strip()
        port = self.p.pluginPrefs.get("brokerPort") or "1883"
        scheme = "mqtts" if self.p.pluginPrefs.get("useTLS") else "mqtt"
        return f"{scheme}://{host}:{port}"

    def ensure_config(self):
        os.makedirs(self.data_dir(), exist_ok=True)
        path = os.path.join(self.data_dir(), "configuration.yaml")
        if os.path.exists(path):
            return path
        q = json.dumps  # JSON strings are valid YAML scalars
        port = (self.pref("z2mSerialPort") or "").strip()
        adapter = self.pref("z2mAdapter", "auto")
        lines = ["version: 5", "mqtt:", f"  base_topic: {q(self.base())}", f"  server: {q(self.mqtt_url())}"]
        serial = []
        if port:
            serial.append(f"  port: {q(port)}")
        if adapter and adapter != "auto":
            serial.append(f"  adapter: {q(adapter)}")
        lines += ["serial:"] + serial if serial else ["serial: {}"]
        lines += ["advanced:", f"  channel: {int(self.pref('z2mChannel', '11') or 11)}",
                  "  network_key: GENERATE", "  pan_id: GENERATE", "  ext_pan_id: GENERATE",
                  "frontend:", "  enabled: true", "homeassistant:", "  enabled: true"]
        with open(path, "w") as f:
            f.write("\n".join(lines) + "\n")
        self.p.logger.info(f"Wrote new Zigbee2MQTT configuration at {path}")
        return path

    def env_overrides(self):
        """Settings pushed in via Zigbee2MQTT's ZIGBEE2MQTT_CONFIG_* environment variables."""
        prefix = self.p._prefix()
        e = {"ZIGBEE2MQTT_DATA": self.data_dir(), "NODE_ENV": "production",
             "ZIGBEE2MQTT_CONFIG_MQTT_SERVER": self.mqtt_url(),
             "ZIGBEE2MQTT_CONFIG_MQTT_BASE_TOPIC": self.base(),
             "ZIGBEE2MQTT_CONFIG_HOMEASSISTANT_ENABLED": "true",
             "ZIGBEE2MQTT_CONFIG_HOMEASSISTANT_DISCOVERY_TOPIC": prefix,
             "ZIGBEE2MQTT_CONFIG_HOMEASSISTANT_STATUS_TOPIC": f"{prefix}/status",
             "ZIGBEE2MQTT_CONFIG_ADVANCED_LOG_OUTPUT": '["console"]',
             "ZIGBEE2MQTT_CONFIG_FRONTEND_ENABLED": "true" if self.pref("z2mFrontend", True) else "false",
             "ZIGBEE2MQTT_CONFIG_FRONTEND_PORT": str(self.pref("z2mFrontendPort", "8080") or "8080")}
        if not self.pref("z2mFrontendNetwork", False):
            e["ZIGBEE2MQTT_CONFIG_FRONTEND_HOST"] = "127.0.0.1"
        if self.pref("z2mAvailability", True):
            e["ZIGBEE2MQTT_CONFIG_AVAILABILITY_ENABLED"] = "true"
        user, pw = self.p.pluginPrefs.get("brokerUsername"), self.p.pluginPrefs.get("brokerPassword")
        if user:
            e["ZIGBEE2MQTT_CONFIG_MQTT_USER"] = user
            e["ZIGBEE2MQTT_CONFIG_MQTT_PASSWORD"] = pw or ""
        port = (self.pref("z2mSerialPort") or "").strip()
        if port:
            e["ZIGBEE2MQTT_CONFIG_SERIAL_PORT"] = port
        adapter = self.pref("z2mAdapter", "auto")
        if adapter and adapter != "auto":
            e["ZIGBEE2MQTT_CONFIG_SERIAL_ADAPTER"] = adapter
        baud = (self.pref("z2mBaudrate") or "").strip()
        if baud:
            e["ZIGBEE2MQTT_CONFIG_SERIAL_BAUDRATE"] = baud
        return e

    # ---------------------------------------------------------- run / stop
    def _kill_stale(self):
        try:
            with open(self.pid_file()) as f:
                pid = int(f.read().strip())
        except (OSError, ValueError):
            return
        try:
            os.kill(pid, 0)
            cmd = subprocess.run(["ps", "-p", str(pid), "-o", "command="], capture_output=True, text=True).stdout
            if "index.js" in cmd:
                self.p.logger.info(f"Stopping leftover Zigbee2MQTT process {pid}")
                os.killpg(os.getpgid(pid), signal.SIGTERM)
                time.sleep(2)
        except (OSError, ProcessLookupError):
            pass
        try:
            os.remove(self.pid_file())
        except OSError:
            pass

    def start(self):
        if self.installing:
            return
        if self.proc and self.proc.poll() is None:
            self.p.logger.info("Zigbee2MQTT is already running")
            return
        if not self.is_installed():
            self.p.logger.warning("Zigbee2MQTT is not installed yet - use the Install / Update menu item")
            self._set_process("not installed")
            return
        node, ver, err = self.find_node()
        if err:
            self.p.logger.error(err)
            self._set_process("node missing")
            return
        self._kill_stale()
        self.ensure_config()
        env = self._env(node)
        env.update(self.env_overrides())
        self.desired = True
        self._set_process("starting")
        self.p.logger.info(f"Starting Zigbee2MQTT {self.installed_version()}...")
        try:
            self.proc = subprocess.Popen([node, "index.js"], cwd=self.app_dir(), env=env, stdout=subprocess.PIPE,
                                         stderr=subprocess.STDOUT, text=True, start_new_session=True)
        except OSError as exc:
            self.p.logger.error(f"Could not start Zigbee2MQTT: {exc}")
            self._set_process("crashed")
            return
        self.started_at = time.time()
        try:
            with open(self.pid_file(), "w") as f:
                f.write(str(self.proc.pid))
        except OSError:
            pass
        threading.Thread(target=self._reader, args=(self.proc,), name="z2m-log", daemon=True).start()
        self._set_process("running")

    def _reader(self, proc):
        verbose = bool(self.pref("z2mVerbose", False))
        for line in proc.stdout:
            line = line.rstrip()
            if not line:
                continue
            m = LOG_RE.search(line)
            level = m.group(1) if m else "info"
            text = TS_RE.sub("", line[m.end():] if m else line).strip()
            if level in ("warning", "error"):
                getattr(self.p.logger, level)(f"Zigbee2MQTT: {text}")
            elif verbose or any(k in line for k in KEY_LINES):
                self.p.logger.info(f"Zigbee2MQTT: {text}")
            else:
                self.p.logger.debug(f"Zigbee2MQTT: {text}")
        proc.wait()

    def stop(self, quiet=False):
        self.desired = False
        proc, self.proc = self.proc, None
        if proc and proc.poll() is None:
            if not quiet:
                self.p.logger.info("Stopping Zigbee2MQTT...")
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (OSError, ProcessLookupError):
                pass
        try:
            os.remove(self.pid_file())
        except OSError:
            pass
        if self.managed() and not self.installing:
            self._set_process("stopped")

    def restart(self):
        self.stop(quiet=True)
        self._started_once = True
        self.start()

    def poll(self):
        """Called often by the plugin loop: scheduled backups, update checks, crash restarts."""
        self._poll_backup()
        self._poll_update_check()
        if not self.managed() or self.installing:
            return
        proc = self.proc
        if proc is not None and proc.poll() is not None:
            ran = time.time() - self.started_at
            self.proc = None
            self.fail_count = 0 if ran > 120 else self.fail_count + 1
            delay = min(120, 5 * (2 ** min(self.fail_count, 5)))
            self.next_restart = time.time() + delay
            self._set_process("crashed")
            self.p.logger.warning(f"Zigbee2MQTT exited (code {proc.returncode}); "
                                  + (f"restarting in {delay}s" if self.desired else "not restarting"))
        if self.proc is None and self.desired and self.process_state == "crashed" and time.time() >= self.next_restart:
            self.start()

    # ---------------------------------------------------------------- bridge
    def handle_bridge(self, topic, text):
        sub = topic[len(self.base()) + len("/bridge/"):]
        if sub == "state":
            try:
                state = json.loads(text).get("state")
            except (ValueError, AttributeError):
                state = text.strip()
            self.bridge_online = state == "online"
            self._ensure_bridge()
            self._bridge_states(status=state or "unknown")
        elif sub == "info":
            try:
                info = json.loads(text)
            except ValueError:
                return
            self._ensure_bridge()
            self.version = info.get("version", self.version)
            coord = info.get("coordinator") or {}
            self._bridge_states(version=self.version, coordinator=str(coord.get("type", "")),
                                permitJoin=bool(info.get("permit_join")))
        elif sub == "devices":
            try:
                devs = json.loads(text)
            except ValueError:
                return
            self.devices = [d for d in devs if isinstance(d, dict) and d.get("type") != "Coordinator"]
            self._ensure_bridge()
            self._bridge_states(deviceCount=len(self.devices))
        elif sub == "event":
            try:
                ev = json.loads(text)
            except ValueError:
                return
            typ, data = ev.get("type", ""), ev.get("data") or {}
            name = data.get("friendly_name") or data.get("ieee_address") or ""
            if typ == "device_joined":
                self.p.logger.info(f"Zigbee device joined: {name}")
                self._bridge_states(lastJoined=name, lastEvent=f"joined: {name}")
            elif typ == "device_interview":
                self.p.logger.info(f"Zigbee device interview {data.get('status')}: {name}")
                self._bridge_states(lastEvent=f"interview {data.get('status')}: {name}")
            elif typ in ("device_leave", "device_announce"):
                self._bridge_states(lastEvent=f"{typ.replace('device_', '')}: {name}")
        elif sub == "response/backup":
            self._on_backup_response(text)
        elif sub.startswith("response/device/ota_update/"):
            self.p.fw.on_response(self, sub.rsplit("/", 1)[-1], text)
        elif sub == "response/permit_join":
            try:
                ok = json.loads(text).get("status") == "ok"
            except ValueError:
                return
            self._ensure_bridge()
            if ok:
                self._bridge_states(permitJoin=True)

    # --------------------------------------------------------------- requests
    def request(self, name, payload=""):
        if not self.p.connected:
            self.p.logger.error("Not connected to the MQTT broker")
            return False
        return self.p._publish(f"{self.base()}/bridge/request/{name}",
                               payload if isinstance(payload, str) else json.dumps(payload))

    def permit_join(self, seconds):
        seconds = max(0, min(254, int(seconds)))
        if self.request("permit_join", {"time": seconds}):
            self.p.logger.info("Zigbee pairing mode " + (f"open for {seconds}s - put your device into pairing mode now"
                                                         if seconds else "closed"))
            if not seconds:
                self._bridge_states(permitJoin=False)

    def device_choices(self):
        out = []
        for d in self.devices:
            name = d.get("friendly_name") or d.get("ieee_address")
            model = (d.get("definition") or {}).get("model") or d.get("model_id") or ""
            out.append((name, f"{name} ({model})" if model else name))
        return sorted(out, key=lambda x: x[1].lower())

    # ---------------------------------------------------------------- backups
    def backups_dir(self):
        return os.path.join(self.root(), "backups")

    def _has_data(self):
        d = self.data_dir()
        return os.path.isdir(d) and any(n for n in os.listdir(d) if n != "log")

    def list_backups(self):
        """[(path, size, mtime)] newest first."""
        out = []
        for p in glob.glob(os.path.join(self.backups_dir(), BACKUP_PREFIX + "*.zip")):
            try:
                st = os.stat(p)
                out.append((p, st.st_size, st.st_mtime))
            except OSError:
                pass
        return sorted(out, key=lambda x: (x[2], os.path.basename(x[0])), reverse=True)

    def backup_choices(self):
        out = []
        for p, size, mt in self.list_backups():
            label = time.strftime("%Y-%m-%d %H:%M", time.localtime(mt))
            reason = os.path.basename(p)[len(BACKUP_PREFIX):].rsplit(".", 1)[0].split("-", 2)[-1]
            out.append((os.path.basename(p), f"{label}  ({reason}, {size // 1024} KB)"))
        return out

    def backup(self, reason="manual"):
        """Ask Zigbee2MQTT for a backup over MQTT (works for external installs too); falls back to zipping files."""
        if self._backup_req:
            self.p.logger.info("A Zigbee2MQTT backup is already in progress")
            return False
        if self.p.connected and self.bridge_online is not False:
            self._backup_req = {"reason": reason, "t": time.time()}
            if self.request("backup", ""):
                self.p.logger.info(f"Requesting a Zigbee2MQTT backup ({reason})...")
                return True
            self._backup_req = None
        return self._fallback_backup(reason)

    def _fallback_backup(self, reason):
        if not self._has_data():
            self.p.logger.error("Zigbee2MQTT backup failed: it did not answer and there is no local data folder to copy "
                                "(if Zigbee2MQTT runs elsewhere, make sure it is online)")
            return False
        try:
            self._backup_files(reason)
            return True
        except Exception as exc:
            self.p.logger.error(f"Zigbee2MQTT backup failed: {exc}")
            return False

    def _backup_files(self, reason):
        """Zip the local data folder (managed installs). Logs are skipped."""
        buf = io.BytesIO()
        data = self.data_dir()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for folder, dirs, files in os.walk(data):
                dirs[:] = [d for d in dirs if not (folder == data and d == "log")]
                for name in files:
                    full = os.path.join(folder, name)
                    zf.write(full, os.path.relpath(full, data))
        return self._write_backup(buf.getvalue(), reason)

    def _on_backup_response(self, text):
        req = self._backup_req
        if not req:
            return
        self._backup_req = None
        try:
            resp = json.loads(text)
            if resp.get("status") == "error":
                raise RuntimeError(resp.get("error") or "Zigbee2MQTT reported an error")
            raw = base64.b64decode((resp.get("data") or {}).get("zip") or "", validate=False)
            with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                if zf.testzip() is not None or not zf.namelist():
                    raise RuntimeError("the backup archive is damaged")
            self._write_backup(raw, req["reason"])
        except Exception as exc:
            self.p.logger.error(f"Zigbee2MQTT backup failed: {exc}")

    def _write_backup(self, data, reason):
        os.makedirs(self.backups_dir(), exist_ok=True)
        t = time.time()
        while True:  # names sort by creation time; bump the timestamp on a collision so order is preserved
            stamp = time.strftime("%Y%m%d-%H%M%S", time.localtime(t)) + f"{int(t * 100) % 100:02d}"
            path = os.path.join(self.backups_dir(), f"{BACKUP_PREFIX}{stamp}-{reason}.zip")
            if not os.path.exists(path):
                break
            t += 0.01
        tmp = path + ".part"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, path)
        self.p.logger.info(f"Zigbee2MQTT backup saved: {path} ({len(data) // 1024} KB)")
        self._bridge_states(lastBackup=time.strftime("%Y-%m-%d %H:%M"))
        self._copy_offsite(path)
        self._prune()
        return path

    def _copy_offsite(self, path):
        dest = (self.pref("z2mBackupCopyFolder") or "").strip()
        if not dest:
            return
        try:
            dest = os.path.expanduser(dest)
            os.makedirs(dest, exist_ok=True)
            shutil.copy2(path, os.path.join(dest, os.path.basename(path)))
            self.p.logger.info(f"Backup also copied to {dest}")
            self._prune(dest)
        except OSError as exc:
            self.p.logger.warning(f"Could not copy the backup to {dest}: {exc}")

    def _prune(self, folder=None):
        try:
            keep = max(1, int(self.pref("z2mBackupKeep", "14") or 14))
        except ValueError:
            keep = 14
        folder = folder or self.backups_dir()
        files = sorted(glob.glob(os.path.join(folder, BACKUP_PREFIX + "*.zip")),
                       key=lambda f: (os.path.getmtime(f), os.path.basename(f)), reverse=True)
        for old in files[keep:]:
            try:
                os.remove(old)
                self.p.logger.debug(f"Removed old backup {old}")
            except OSError:
                pass

    def _poll_backup(self):
        now = time.time()
        req = self._backup_req
        if req and now - req["t"] > BACKUP_TIMEOUT:
            self._backup_req = None
            self.p.logger.warning("Zigbee2MQTT did not answer the backup request; trying the local data folder instead")
            self._fallback_backup(req["reason"])
        if now - self._bk_check < 60 or self.mode() == "off" or self._backup_req:
            return
        self._bk_check = now
        schedule = self.pref("z2mBackupSchedule", "daily")
        interval = {"daily": 86400, "weekly": 7 * 86400}.get(schedule)
        if not interval or not self.p.connected:
            return
        if not (self.bridge_online or (self.managed() and self.proc and self.proc.poll() is None)):
            return
        backups = self.list_backups()
        newest = backups[0][2] if backups else 0
        if now - newest >= interval:
            self.backup("scheduled")

    # ---------------------------------------------------------------- restore
    @staticmethod
    def _zip_root(names):
        """Folder inside the zip that holds configuration.yaml / database.db ('' if at the top)."""
        best = None
        for n in names:
            if os.path.basename(n) in ("configuration.yaml", "database.db"):
                d = os.path.dirname(n)
                if best is None or d.count("/") < best.count("/"):
                    best = d
        return best

    def restore(self, filename):
        if not self.managed():
            raise RuntimeError("Restore only works when Zigbee2MQTT runs inside this plugin. For an external install, "
                               "stop it and extract the backup into its data folder.")
        path = os.path.join(self.backups_dir(), os.path.basename(filename))
        if not os.path.isfile(path):
            raise RuntimeError("That backup file no longer exists")
        with zipfile.ZipFile(path) as zf:
            if zf.testzip() is not None:
                raise RuntimeError("That backup archive is damaged")
            root = self._zip_root(zf.namelist())
            if root is None:
                raise RuntimeError("That archive does not look like a Zigbee2MQTT backup (no configuration.yaml or database.db)")
            was_running = bool(self.proc and self.proc.poll() is None)
            self.stop(quiet=True)
            data = self.data_dir()
            base_safety = f"{data}.before-restore-{time.strftime('%Y%m%d-%H%M%S')}"
            safety, n = base_safety, 1
            while os.path.exists(safety):
                n += 1
                safety = f"{base_safety}-{n}"
            if os.path.isdir(data):
                os.rename(data, safety)
            try:
                os.makedirs(data)
                real = os.path.realpath(data)
                for info in zf.infolist():
                    name = info.filename
                    if root:
                        if not name.startswith(root + "/"):
                            continue
                        name = name[len(root) + 1:]
                    if not name or info.is_dir():
                        continue
                    target = os.path.realpath(os.path.join(data, name))
                    if not target.startswith(real + os.sep):
                        continue
                    os.makedirs(os.path.dirname(target), exist_ok=True)
                    with zf.open(info) as src, open(target, "wb") as dst:
                        shutil.copyfileobj(src, dst)
            except Exception:
                shutil.rmtree(data, ignore_errors=True)
                if os.path.isdir(safety):
                    os.rename(safety, data)
                raise
        self.p.logger.info(f"Zigbee2MQTT data restored from {os.path.basename(path)}. "
                           f"The previous data was kept in {safety}")
        if was_running:
            self.start()
        return safety

    # ------------------------------------------------------------ update check
    @staticmethod
    def _vtuple(v):
        return tuple(int(x) for x in re.findall(r"\d+", str(v))[:3])

    def check_update(self, quiet=False):
        threading.Thread(target=self._check_update_worker, args=(quiet,), name="z2m-update-check", daemon=True).start()

    def _check_update_worker(self, quiet):
        try:
            req = urllib.request.Request(RELEASE_API, headers={"User-Agent": "indigo-mqtt-discovery"})
            with urllib.request.urlopen(req, timeout=20) as r:
                latest = (json.load(r).get("tag_name") or "").lstrip("v")
        except Exception as exc:
            if not quiet:
                self.p.logger.warning(f"Could not check for Zigbee2MQTT updates: {exc}")
            return
        self.latest_version = latest
        have = self.installed_version() if self.managed() else self.version
        newer = bool(latest and have and self._vtuple(latest) > self._vtuple(have))
        self._bridge_states(latestVersion=latest, updateAvailable=newer)
        if newer:
            how = ("use Plugins > MQTT Discovery > Zigbee2MQTT: Install / Update (a safety backup is taken first)"
                   if self.managed() else "update your Zigbee2MQTT install")
            self.p.logger.info(f"Zigbee2MQTT {latest} is available (you have {have}) - {how}")
        elif not quiet:
            self.p.logger.info(f"Zigbee2MQTT is up to date ({have or 'version unknown'}, latest is {latest})")

    def _poll_update_check(self):
        now = time.time()
        if now - self._upd_check < 86400 or self.mode() == "off" or not self.p.connected:
            return
        if not (self.bridge_online or self.managed()):
            return
        self._upd_check = now
        self.check_update(quiet=True)

    def device_lines(self):
        """Human-readable summary of every Zigbee device the bridge knows about."""
        lines = []
        for d in sorted(self.devices, key=lambda x: str(x.get("friendly_name", "")).lower()):
            df = d.get("definition") or {}
            what = " ".join(str(x) for x in (df.get("vendor") or d.get("manufacturer"), df.get("model") or d.get("model_id")) if x)
            flags = []
            if d.get("supported") is False:
                flags.append("unsupported")
            if d.get("disabled"):
                flags.append("disabled")
            if d.get("interviewing"):
                flags.append("interviewing")
            lines.append(f"{d.get('friendly_name') or d.get('ieee_address')}: {d.get('type', '?')}, {what or 'unknown model'}"
                         + (f", {d['power_source']}" if d.get("power_source") else "") + (f" [{', '.join(flags)}]" if flags else ""))
        return lines
