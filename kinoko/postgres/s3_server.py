#!/usr/bin/env python3
"""Minimal atomic S3-compatible HTTP object server for Alakir Mini-Neon Kinoko DST."""

import http.server
import os
import pathlib
import socketserver
import tempfile
import urllib.parse
import xml.sax.saxutils as xmlutils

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

    def do_HEAD(self):
        try:
            p = safe_path(self.path)
            if not p.is_file():
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(p.stat().st_size))
            self.end_headers()
        except Exception:
            self.send_response(400)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
            return
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            try:
                bucket_dir = safe_path(parsed.path)
                prefix = qs.get("prefix", [""])[0]
                items = []
                if bucket_dir.is_dir():
                    for f in sorted(bucket_dir.rglob("*")):
                        if not f.is_file() or f.name.startswith(".tmp-"):
                            continue
                        rel = f.relative_to(bucket_dir).as_posix()
                        if prefix and not rel.startswith(prefix):
                            continue
                        st = f.stat()
                        items.append(
                            f"<Contents><Key>{xmlutils.escape(rel)}</Key>"
                            f"<Size>{st.st_size}</Size></Contents>"
                        )
                body = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    "<ListBucketResult><IsTruncated>false</IsTruncated>"
                    + "".join(items)
                    + "</ListBucketResult>"
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            except Exception as e:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(str(e).encode())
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
