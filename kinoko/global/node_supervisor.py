#!/usr/bin/env python3
"""Version-aware node supervisor for mixed-version rolling cluster upgrades in Kinoko DST.

Manages a persistent `/data/version` marker ("prev" | "next") so `fault.down` restarts
the container on its exact current version, and exposes a tiny control server on port 7499:
  - GET  /health -> {"ok": true, "version": "prev"|"next", "running": bool}
  - POST /switch {"version": "prev"|"next"} -> atomically persists version & restarts daemon
"""
import json
import os
import subprocess
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DATA_DIR = os.environ.get("DATA_DIR", "/data")
NODE_NAME = os.environ.get("NODE_NAME", "n1")
BOOTSTRAP = os.environ.get("BOOTSTRAP", "0")
JOIN_TOKEN = os.environ.get("JOIN_TOKEN", "kinoko-global-join-0001")
API_TOKEN = os.environ.get("API_TOKEN", "kinoko-global-api-0001")
SEED_PEER = os.environ.get("SEED_PEER", "n1:7400")
AGENT_PORT = int(os.environ.get("AGENT_PORT", "7499"))
DEFAULT_VERSION = os.environ.get("INITIAL_VERSION", "prev")
PREV_BIN = os.environ.get("ALAKIR_PREV_BIN", "/usr/local/bin/alakir-prev")
NEXT_BIN = os.environ.get("ALAKIR_NEXT_BIN", "/usr/local/bin/alakir-next")

LOCK = threading.Lock()
DAEMON_PROC = None
CURRENT_VERSION = DEFAULT_VERSION
SWITCHING = False


def _version_file() -> str:
    return os.path.join(DATA_DIR, "version")


def _bin_for(ver: str) -> str:
    if ver == "next" and os.path.isfile(NEXT_BIN):
        return NEXT_BIN
    if ver == "prev" and os.path.isfile(PREV_BIN):
        return PREV_BIN
    return NEXT_BIN if os.path.isfile(NEXT_BIN) else "/usr/local/bin/alakir"


def _load_persisted_version() -> str:
    vf = _version_file()
    if os.path.isfile(vf):
        try:
            v = open(vf, "r", encoding="utf-8").read().strip()
            if v in ("prev", "next"):
                return v
        except Exception:
            pass
    _persist_version(DEFAULT_VERSION)
    return DEFAULT_VERSION


def _persist_version(ver: str) -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=DATA_DIR, prefix=".version-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(ver + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, _version_file())
        dir_fd = os.open(DATA_DIR, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _stop_daemon_locked() -> None:
    global DAEMON_PROC
    if DAEMON_PROC is not None:
        if DAEMON_PROC.poll() is None:
            try:
                DAEMON_PROC.terminate()
                DAEMON_PROC.wait(timeout=3.0)
            except Exception:
                try:
                    DAEMON_PROC.kill()
                    DAEMON_PROC.wait(timeout=1.0)
                except Exception:
                    pass
        DAEMON_PROC = None


def _start_daemon_locked(ver: str) -> None:
    global DAEMON_PROC
    if DAEMON_PROC is not None and DAEMON_PROC.poll() is None:
        return
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs("/nix/store", exist_ok=True)
    DAEMON_PROC = subprocess.Popen(
        [
            _bin_for(ver),
            "daemon",
            "--data-dir",
            DATA_DIR,
            "--mock-runtime",
            "--ingress-http",
            "0.0.0.0:8080",
            "--temporal-addr",
            "0.0.0.0:7233",
        ]
    )


def _bootstrap_and_start() -> None:
    global CURRENT_VERSION
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs("/nix/store", exist_ok=True)
    ver = _load_persisted_version()
    with LOCK:
        CURRENT_VERSION = ver
    node_json = os.path.join(DATA_DIR, "node.json")
    bin_path = _bin_for(ver)
    if not os.path.isfile(node_json):
        if BOOTSTRAP == "1":
            subprocess.run(
                [
                    bin_path,
                    "init",
                    "--data-dir",
                    DATA_DIR,
                    "--addr",
                    "0.0.0.0:7400",
                    "--peer-addr",
                    f"{NODE_NAME}:7401",
                    "--join-token",
                    JOIN_TOKEN,
                    "--init-api-token",
                    API_TOKEN,
                ],
                check=True,
            )
        else:
            while not os.path.isfile(node_json):
                rc = subprocess.run(
                    [
                        bin_path,
                        "join",
                        "--peer",
                        SEED_PEER,
                        "--token",
                        JOIN_TOKEN,
                        "--role",
                        "voter",
                        "--data-dir",
                        DATA_DIR,
                        "--addr",
                        "0.0.0.0:7400",
                        "--peer-addr",
                        f"{NODE_NAME}:7401",
                    ]
                ).returncode
                if rc == 0:
                    break
                time.sleep(0.3)
    with LOCK:
        _start_daemon_locked(CURRENT_VERSION)


def _watchdog_loop() -> None:
    while True:
        time.sleep(0.5)
        with LOCK:
            if SWITCHING:
                continue
            if os.path.isfile(os.path.join(DATA_DIR, "node.json")) and (
                DAEMON_PROC is None or DAEMON_PROC.poll() is not None
            ):
                _start_daemon_locked(CURRENT_VERSION)


def _wait_local_http_ready(deadline_s: float = 2.5) -> bool:
    end = time.monotonic() + deadline_s
    while time.monotonic() < end:
        try:
            req = urllib.request.Request(
                "http://127.0.0.1:7400/v1/state",
                headers={"Authorization": f"Bearer {API_TOKEN}"},
                method="GET",
            )
            with urllib.request.urlopen(req, timeout=0.5) as r:
                if r.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.1)
    return False


class SupervisorHandler(BaseHTTPRequestHandler):
    def log_message(self, _fmt, *_args):
        pass

    def _send(self, code: int, payload: dict):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/health":
            with LOCK:
                running = DAEMON_PROC is not None and DAEMON_PROC.poll() is None
                ver = CURRENT_VERSION
            return self._send(200, {"ok": True, "node": NODE_NAME, "version": ver, "running": running})
        return self._send(404, {"err": "not found"})

    def do_POST(self):
        global CURRENT_VERSION, SWITCHING
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            body = {}

        if self.path == "/switch":
            target = body.get("version")
            if target not in ("prev", "next"):
                return self._send(400, {"err": f"invalid version: {target}"})
            if not os.path.isfile(os.path.join(DATA_DIR, "node.json")):
                return self._send(503, {"err": "node not bootstrapped yet"})
            with LOCK:
                if CURRENT_VERSION == target and DAEMON_PROC is not None and DAEMON_PROC.poll() is None:
                    return self._send(200, {"ok": True, "node": NODE_NAME, "version": target, "switched": False})
                SWITCHING = True
                try:
                    _persist_version(target)
                    CURRENT_VERSION = target
                    _stop_daemon_locked()
                    _start_daemon_locked(target)
                finally:
                    SWITCHING = False
            ready = _wait_local_http_ready(2.5)
            return self._send(
                200,
                {"ok": True, "node": NODE_NAME, "version": target, "switched": True, "ready": ready},
            )
        return self._send(404, {"err": "not found"})


if __name__ == "__main__":
    # Load persisted version synchronously BEFORE binding /health so restarts never advertise
    # DEFAULT_VERSION before reading `/data/version` from disk.
    CURRENT_VERSION = _load_persisted_version()
    threading.Thread(target=_bootstrap_and_start, daemon=True).start()
    threading.Thread(target=_watchdog_loop, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", AGENT_PORT), SupervisorHandler).serve_forever()
