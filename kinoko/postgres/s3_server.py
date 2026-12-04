#!/usr/bin/env python3
"""Minimal atomic S3-compatible HTTP object server for Alakir Mini-Neon & DO Kinoko DST.

Supports:
- PUT /<bucket>/<key> (atomic fsync + rename)
- GET /<bucket>/<key> (full object 200 OK or Range: bytes=start-end -> 206 Partial Content)
- GET /<bucket>?list-type=2&prefix=... (ListObjectsV2 XML)
- HEAD /<bucket>/<key>
- DELETE /<bucket>/<key>
- GET /health -> 200 ok
- GET /stats -> JSON request & object counters for Kinoko DST observability
"""

import http.server
import json
import os
import pathlib
import socketserver
import struct
import tempfile
import threading
import urllib.parse
import xml.sax.saxutils as xmlutils

ROOT = pathlib.Path(os.environ.get("S3_DATA_DIR", "/data/s3"))
PORT = int(os.environ.get("S3_PORT", "9090"))
ROOT.mkdir(parents=True, exist_ok=True)

RAFT_BACKUP_MAGIC = b"AKRB\x01"
RAFT_BACKUP_HEADER_LEN = 29

STATS_LOCK = threading.Lock()
STATS = {
    "puts": 0,
    "gets": 0,
    "range_gets": 0,
    "deletes": 0,
    "pack_puts": 0,
    "manifest_puts": 0,
    "legacy_timeline_puts": 0,
    "raft_backup_puts": 0,
    "raft_backup_valid": False,
    "raft_backup_term": 0,
    "raft_backup_index": 0,
    "raft_backup_bytes": 0,
    "raft_backup_regression": 0,
    "raft_backup_plaintext_leak": 0,
}


def safe_path(raw_path: str) -> pathlib.Path:
    rel = raw_path.split("?", 1)[0].lstrip("/")
    if not rel or ".." in rel.split("/"):
        raise ValueError("invalid object path")
    return ROOT / rel


def parse_byte_range(header_val: str, total_len: int):
    """Parse `Range: bytes=start-end` -> `(start, end_inclusive)` or None if invalid/unsatisfiable."""
    if not header_val or not header_val.startswith("bytes="):
        return None
    spec = header_val[len("bytes="):].split(",", 1)[0].strip()
    if "-" not in spec:
        return None
    a, b = spec.split("-", 1)
    if a == "":
        suffix = int(b)
        if suffix <= 0:
            return None
        start = max(0, total_len - suffix)
        end = total_len - 1
    else:
        start = int(a)
        end = (total_len - 1) if b == "" else min(int(b), total_len - 1)
    if start < 0 or end < start or start >= total_len:
        return None
    return start, end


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
            self.send_header("Accept-Ranges", "bytes")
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
        if self.path == "/stats":
            objects = 0
            pack_objects = 0
            raft_backup_objects = 0
            live_raft_max_term = 0
            live_raft_max_idx = 0
            total_bytes = 0
            with STATS_LOCK:
                if ROOT.is_dir():
                    for f in ROOT.rglob("*"):
                        if not f.is_file() or f.name.startswith(".tmp-"):
                            continue
                        try:
                            sz = f.stat().st_size
                        except OSError:
                            continue
                        objects += 1
                        total_bytes += sz
                        posix = f.as_posix()
                        if f.name.endswith(".bin") and "/packs/" in posix:
                            pack_objects += 1
                        elif "/raft/backup-" in posix and f.name.endswith(".enc"):
                            raft_backup_objects += 1
                            try:
                                with f.open("rb") as rf:
                                    hdr = rf.read(RAFT_BACKUP_HEADER_LEN)
                                if len(hdr) == RAFT_BACKUP_HEADER_LEN and hdr[:5] == RAFT_BACKUP_MAGIC:
                                    t, i, _ = struct.unpack("<QQQ", hdr[5:RAFT_BACKUP_HEADER_LEN])
                                    if (t, i) > (live_raft_max_term, live_raft_max_idx):
                                        live_raft_max_term, live_raft_max_idx = t, i
                            except OSError:
                                pass
                if (
                    STATS["raft_backup_valid"]
                    and (live_raft_max_term, live_raft_max_idx)
                    < (STATS["raft_backup_term"], STATS["raft_backup_index"])
                ):
                    STATS["raft_backup_regression"] += 1
                payload = dict(STATS)
            payload["objects"] = objects
            payload["pack_objects"] = pack_objects
            payload["raft_backup_objects"] = raft_backup_objects
            payload["live_raft_max_term"] = live_raft_max_term
            payload["live_raft_max_index"] = live_raft_max_idx
            payload["bytes"] = total_bytes
            body = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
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
            range_hdr = self.headers.get("Range")
            if range_hdr:
                parsed_range = parse_byte_range(range_hdr, len(data))
                if parsed_range is None:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{len(data)}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                start, end = parsed_range
                chunk = data[start : end + 1]
                with STATS_LOCK:
                    STATS["range_gets"] += 1
                self.send_response(206)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
                return
            with STATS_LOCK:
                STATS["gets"] += 1
            self.send_response(200)
            self.send_header("Accept-Ranges", "bytes")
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
                clean_path = self.path.split("?", 1)[0]
                with STATS_LOCK:
                    os.replace(tmp, p)
                    STATS["puts"] += 1
                    if "/packs/" in clean_path and clean_path.endswith(".bin"):
                        STATS["pack_puts"] += 1
                    elif clean_path.endswith("/manifest.json"):
                        STATS["manifest_puts"] += 1
                    elif "/shards/" in clean_path and "/timelines/" in clean_path and clean_path.endswith("/index.json"):
                        STATS["legacy_timeline_puts"] += 1
                    elif "/raft/backup-" in clean_path and clean_path.endswith(".enc"):
                        STATS["raft_backup_puts"] += 1
                        if len(data) >= RAFT_BACKUP_HEADER_LEN + 28 and data[:5] == RAFT_BACKUP_MAGIC:
                            term, idx, _ts = struct.unpack("<QQQ", data[5:RAFT_BACKUP_HEADER_LEN])
                            STATS["raft_backup_valid"] = True
                            if (term, idx) > (STATS["raft_backup_term"], STATS["raft_backup_index"]):
                                STATS["raft_backup_term"] = term
                                STATS["raft_backup_index"] = idx
                            STATS["raft_backup_bytes"] = len(data)
                            if b"kinoko-secret-canary" in data:
                                STATS["raft_backup_plaintext_leak"] += 1
                        else:
                            STATS["raft_backup_plaintext_leak"] += 1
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
            with STATS_LOCK:
                if p.is_file():
                    p.unlink()
                    STATS["deletes"] += 1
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
