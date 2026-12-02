#!/usr/bin/env python3
"""Minimal atomic S3-compatible HTTP object server for Alakir Mini-Neon Kinoko DST."""

import http.server
import os
import pathlib
import socketserver
import tempfile

ROOT = pathlib.Path(os.environ.get("S3_DATA_DIR", "/data/s3"))
PORT = int(os.environ.get("S3_PORT", "9090"))
ROOT.mkdir(parents=True, exist_ok=True)


def safe_path(raw_path: str) -> pathlib.Path:
    rel = raw_path.split("?", 1)[0].lstrip("/")
    if not rel or ".." in rel.split("/"):
        raise ValueError("invalid object path")
    return ROOT / rel


class S3Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
            return
        try:
            p = safe_path(self.path)
            if not p.is_file():
                self.send_response(404)
                self.end_headers()
                return
            data = p.read_bytes()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except Exception as e:
            self.send_response(400)
            self.end_headers()
            self.wfile.write(str(e).encode())

    def do_PUT(self):
        try:
            p = safe_path(self.path)
            length = int(self.headers.get("Content-Length", "0"))
            data = self.rfile.read(length)
            p.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=str(p.parent), prefix=".tmp-")
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(data)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, p)
            except Exception:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()
        except Exception as e:
            self.send_response(500)
            self.end_headers()
            self.wfile.write(str(e).encode())

    def do_DELETE(self):
        try:
            p = safe_path(self.path)
            if p.is_file():
                p.unlink()
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()
        except Exception as e:
            self.send_response(500)
            self.end_headers()
            self.wfile.write(str(e).encode())


class ThreadedServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    ThreadedServer(("0.0.0.0", PORT), S3Handler).serve_forever()
