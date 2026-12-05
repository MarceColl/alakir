#!/usr/bin/env python3
"""Dynamic node lifecycle agent for standby container `n4` in Kinoko Mini-Neon Postgres DST.

Allows the Kinoko driver to dynamically `alakir join` (as Voter or Worker/Learner),
run `alakir daemon` (serving stateless Mini-Neon `pgwire` compute automatically!),
survive container kills (`down = "n4"` auto-restarts the daemon whenever `/data/node.json`
exists on disk!), and cleanly stop + wipe `/data` on removal.
"""

import json
import os
import shutil
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DATA_DIR = os.environ.get("DATA_DIR", "/data")
NODE_NAME = os.environ.get("NODE_NAME", "n4")
JOIN_TOKEN = os.environ.get("JOIN_TOKEN", "kinoko-neon-join-0001")
AGENT_PORT = int(os.environ.get("AGENT_PORT", "7499"))
PREV_BIN = os.environ.get("ALAKIR_PREV_BIN", "")
NEXT_BIN = os.environ.get("ALAKIR_NEXT_BIN", "")
DEFAULT_VERSION = os.environ.get("INITIAL_VERSION", "prev")

LOCK = threading.Lock()
DAEMON_PROC = None
CURRENT_VERSION = DEFAULT_VERSION


def _version_file():
    return os.path.join(DATA_DIR, "version")


def _bin_for(ver):
    if ver == "next" and NEXT_BIN and os.path.isfile(NEXT_BIN):
        return NEXT_BIN
    if ver == "prev" and PREV_BIN and os.path.isfile(PREV_BIN):
        return PREV_BIN
    return "alakir"


def _read_version():
    vf = _version_file()
    if os.path.isfile(vf):
        try:
            v = open(vf, "r", encoding="utf-8").read().strip()
            if v in ("prev", "next"):
                return v
        except Exception:
            pass
    return CURRENT_VERSION


def _write_version(ver):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = _version_file() + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(ver + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, _version_file())


def _wipe_data_dir():
    os.makedirs(DATA_DIR, exist_ok=True)
    for entry in os.listdir(DATA_DIR):
        p = os.path.join(DATA_DIR, entry)
        try:
            if os.path.isdir(p) and not os.path.islink(p):
                shutil.rmtree(p)
            else:
                os.unlink(p)
        except Exception:
            pass


def _stop_daemon_locked():
    global DAEMON_PROC
    if DAEMON_PROC is not None:
        if DAEMON_PROC.poll() is None:
            try:
                DAEMON_PROC.terminate()
                DAEMON_PROC.wait(timeout=2)
            except Exception:
                try:
                    DAEMON_PROC.kill()
                    DAEMON_PROC.wait(timeout=1)
                except Exception:
                    pass
        DAEMON_PROC = None


def _start_daemon_locked():
    global DAEMON_PROC, CURRENT_VERSION
    if DAEMON_PROC is not None and DAEMON_PROC.poll() is None:
        return
    os.makedirs("/nix/store", exist_ok=True)
    CURRENT_VERSION = _read_version()
    extra = [a for a in os.environ.get("DAEMON_EXTRA_ARGS", "").split() if a]
    DAEMON_PROC = subprocess.Popen(
        [_bin_for(CURRENT_VERSION), "daemon", "--data-dir", DATA_DIR, "--mock-runtime", *extra]
    )


def _node_json_path():
    return os.path.join(DATA_DIR, "node.json")


def _boot_existing_if_joined():
    with LOCK:
        if os.path.isfile(_node_json_path()):
            _start_daemon_locked()


class AgentHandler(BaseHTTPRequestHandler):
    def log_message(self, _fmt, *_args):
        pass

    def _send(self, code, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/health":
            with LOCK:
                joined = os.path.isfile(_node_json_path())
                running = DAEMON_PROC is not None and DAEMON_PROC.poll() is None
                node_id = None
                if joined:
                    try:
                        with open(_node_json_path(), "r", encoding="utf-8") as f:
                            node_id = int(json.load(f).get("node_id", 0))
                    except Exception:
                        pass
            return self._send(
                200,
                {
                    "ok": True,
                    "joined": joined,
                    "running": running,
                    "node_id": node_id,
                    "version": _read_version(),
                },
            )
        return self._send(404, {"err": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            body = {}

        if self.path == "/join":
            global CURRENT_VERSION
            peer = body.get("peer", "n1:7400")
            role = body.get("role", "voter")
            ver = body.get("version", CURRENT_VERSION)
            if ver not in ("prev", "next"):
                ver = CURRENT_VERSION
            if role not in ("voter", "worker"):
                role = "voter"
            with LOCK:
                if os.path.isfile(_node_json_path()) and DAEMON_PROC is not None and DAEMON_PROC.poll() is None:
                    return self._send(409, {"err": "already joined and running"})
                _stop_daemon_locked()
                _wipe_data_dir()
                CURRENT_VERSION = ver
                _write_version(ver)
                try:
                    proc = subprocess.run(
                        [
                            _bin_for(ver),
                            "join",
                            "--peer",
                            peer,
                            "--token",
                            JOIN_TOKEN,
                            "--role",
                            role,
                            "--data-dir",
                            DATA_DIR,
                            "--addr",
                            "0.0.0.0:7400",
                            "--peer-addr",
                            f"{NODE_NAME}:7401",
                        ],
                        capture_output=True,
                        text=True,
                        timeout=4,
                    )
                except Exception as e:
                    _wipe_data_dir()
                    return self._send(503, {"err": f"join exec failed: {e}"})
                if proc.returncode != 0:
                    _wipe_data_dir()
                    stderr = (proc.stderr or proc.stdout or "").strip()
                    code = 409 if "409" in stderr else 503
                    return self._send(code, {"err": stderr or "join failed"})
                node_id = None
                try:
                    with open(_node_json_path(), "r", encoding="utf-8") as f:
                        node_id = int(json.load(f).get("node_id", 0))
                except Exception:
                    pass
                _start_daemon_locked()
            time.sleep(0.15)
            return self._send(200, {"joined": True, "node_id": node_id, "role": role})

        if self.path == "/switch":
            target = body.get("version")
            if target not in ("prev", "next"):
                return self._send(400, {"err": f"invalid version: {target}"})
            with LOCK:
                CURRENT_VERSION = target
                _write_version(target)
                switched = False
                if os.path.isfile(_node_json_path()):
                    _stop_daemon_locked()
                    _start_daemon_locked()
                    switched = True
            if switched:
                time.sleep(0.15)
            return self._send(200, {"ok": True, "version": target, "switched": switched})

        if self.path == "/stop":
            with LOCK:
                _stop_daemon_locked()
                _wipe_data_dir()
            return self._send(200, {"stopped": True})

        return self._send(404, {"err": "not found"})


if __name__ == "__main__":
    _boot_existing_if_joined()
    ThreadingHTTPServer(("0.0.0.0", AGENT_PORT), AgentHandler).serve_forever()
