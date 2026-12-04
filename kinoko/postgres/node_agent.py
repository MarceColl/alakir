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

LOCK = threading.Lock()
DAEMON_PROC = None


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
    global DAEMON_PROC
    if DAEMON_PROC is not None and DAEMON_PROC.poll() is None:
        return
    os.makedirs("/nix/store", exist_ok=True)
    extra = [a for a in os.environ.get("DAEMON_EXTRA_ARGS", "").split() if a]
    DAEMON_PROC = subprocess.Popen(
        ["alakir", "daemon", "--data-dir", DATA_DIR, "--mock-runtime", *extra]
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
                200, {"ok": True, "joined": joined, "running": running, "node_id": node_id}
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
            peer = body.get("peer", "n1:7400")
            role = body.get("role", "voter")
            if role not in ("voter", "worker"):
                role = "voter"
            with LOCK:
                if os.path.isfile(_node_json_path()) and DAEMON_PROC is not None and DAEMON_PROC.poll() is None:
                    return self._send(409, {"err": "already joined and running"})
                _stop_daemon_locked()
                _wipe_data_dir()
                try:
                    proc = subprocess.run(
                        [
                            "alakir",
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

        if self.path == "/stop":
            with LOCK:
                _stop_daemon_locked()
                _wipe_data_dir()
            return self._send(200, {"stopped": True})

        return self._send(404, {"err": "not found"})


if __name__ == "__main__":
    _boot_existing_if_joined()
    ThreadingHTTPServer(("0.0.0.0", AGENT_PORT), AgentHandler).serve_forever()
