#!/usr/bin/env python3
"""Deterministic hermetic `nix` CLI shim for Kinoko DST of Alakir CI.

Implements the exact Nix 2.35+ CLI commands invoked by `RealNixRunner`:
  - `nix flake show --json --all-systems <ref>`
  - `nix eval --raw <ref>#<attr>.drvPath`
  - `nix eval --json <ref>#alakirCi.effects`
  - `nix derivation show --recursive <drv...>` (Nix 2.35 v4 JSON format)
  - `nix build --no-link --print-build-logs --extra-substituters ... --option netrc-file ... [--rebuild] <drv>^*`
  - `nix copy --no-recursive --to <url> --option netrc-file ... <out_paths...>`
"""
import base64
import hashlib
import json
import os
import stat
import sys
import time
import urllib.error
import urllib.request

NIXBASE32 = "0123456789abcdfghijklmnpqrsvwxyz"
STORE_DIR = "/nix/store"
NODE_NAME = os.environ.get("NODE_NAME", "n1")


def nix32_encode(data: bytes) -> str:
    n = len(data)
    out_len = (n * 8 + 4) // 5
    out = []
    for i in range(out_len - 1, -1, -1):
        b = i * 5
        j = b // 8
        k = b % 8
        v = (data[j] >> k) if j < n else 0
        if j + 1 < n and k > 3:
            v |= data[j + 1] << (8 - k)
        out.append(NIXBASE32[v & 0x1F])
    return "".join(out)


def store_hash(seed: str) -> str:
    digest = hashlib.sha256(seed.encode("utf-8")).digest()
    # Fold 32 bytes -> 20 bytes (160 bits -> 32 nixbase32 chars), matching Nix store hash length.
    folded = bytearray(20)
    for i, b in enumerate(digest):
        folded[i % 20] ^= b
    return nix32_encode(bytes(folded))


def sha256_nix32(data: bytes) -> str:
    return nix32_encode(hashlib.sha256(data).digest())


def rev_from_flake_ref(flake_ref: str) -> str:
    part = flake_ref.rstrip("/").rsplit("/", 1)[-1]
    return "".join(c if c.isalnum() or c in "-_" else "-" for c in part) or "head"


def graph_for_rev(rev: str) -> dict:
    deps_drv = f"{store_hash(f'{rev}:deps:drv')}-deps-{rev}.drv"
    deps_out = f"{store_hash(f'{rev}:deps:out')}-deps-{rev}"
    clean_drv = f"{store_hash(f'{rev}:clean:drv')}-clean-{rev}.drv"
    clean_out = f"{store_hash(f'{rev}:clean:out')}-clean-{rev}"
    flaky_drv = f"{store_hash(f'{rev}:flaky:drv')}-flaky-{rev}.drv"
    flaky_out = f"{store_hash(f'{rev}:flaky:out')}-flaky-{rev}"
    return {
        "rev": rev,
        "deps": {"drv": deps_drv, "out": deps_out, "kind": "deps", "deps_out": None},
        "clean": {"drv": clean_drv, "out": clean_out, "kind": "clean", "deps_out": deps_out},
        "flaky": {"drv": flaky_drv, "out": flaky_out, "kind": "flaky", "deps_out": deps_out},
    }


def write_drv_meta(g: dict) -> None:
    os.makedirs(STORE_DIR, exist_ok=True)
    for key in ("deps", "clean", "flaky"):
        item = g[key]
        drv_path = os.path.join(STORE_DIR, item["drv"])
        meta_path = os.path.join(STORE_DIR, f".meta-{item['drv']}.json")
        payload = json.dumps({"rev": g["rev"], **item}).encode("utf-8")
        tmp_meta = f"{meta_path}.{os.getpid()}.tmp"
        with open(tmp_meta, "wb") as f:
            f.write(payload)
        os.replace(tmp_meta, meta_path)
        if not os.path.exists(drv_path):
            tmp_drv = f"{drv_path}.{os.getpid()}.tmp"
            with open(tmp_drv, "wb") as f:
                f.write(payload)
            os.replace(tmp_drv, drv_path)


def parse_netrc(netrc_path: str) -> str | None:
    if not netrc_path or not os.path.exists(netrc_path):
        return None
    st = os.stat(netrc_path)
    mode = stat.S_IMODE(st.st_mode)
    if mode != 0o600:
        sys.stderr.write(f"error: netrc permissions {oct(mode)} != 0o600\n")
        sys.exit(2)
    text = open(netrc_path, "r", encoding="utf-8").read().split()
    login = password = None
    i = 0
    while i + 1 < len(text):
        if text[i] == "login":
            login = text[i + 1]
            i += 2
        elif text[i] == "password":
            password = text[i + 1]
            i += 2
        else:
            i += 1
    if login is not None and password is not None:
        raw = f"{login}:{password}".encode("utf-8")
        return "Basic " + base64.b64encode(raw).decode("ascii")
    return None


def http_req(method: str, url: str, auth: str | None, body: bytes | None = None) -> tuple[int, bytes]:
    headers = {}
    if auth:
        headers["Authorization"] = auth
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def cmd_flake(args: list[str]) -> int:
    # nix flake show --json --all-systems <ref>
    if args and args[0] == "show":
        out = {
            "checks": {
                "x86_64-linux": {
                    "clean": {"name": "clean", "type": "derivation"},
                    "flaky": {"name": "flaky", "type": "derivation"},
                }
            }
        }
        sys.stdout.write(json.dumps(out))
        return 0
    sys.stderr.write(f"unsupported flake subcommand: {args}\n")
    return 1


def cmd_eval(args: list[str]) -> int:
    target = args[-1]
    if "#" not in target:
        sys.stderr.write(f"missing #attr in eval target: {target}\n")
        return 1
    flake_ref, attr = target.split("#", 1)
    rev = rev_from_flake_ref(flake_ref)
    g = graph_for_rev(rev)
    if attr == "alakirCi.effects":
        effects = [
            {
                "name": "deploy-prod",
                "only_ref": "refs/heads/main",
                "needs": [],
                "store_path": "checks.x86_64-linux.clean",
                "exec": ["bin/deploy-prod"],
                "env": {"TARGET_ENV": "prod"},
                "secret_env": {"DEPLOY_KEY": "deploy/prod_key"},
                "placement": {},
                "system": "x86_64-linux",
            }
        ]
        sys.stdout.write(json.dumps(effects))
        return 0
    write_drv_meta(g)
    if attr == "checks":
        out = {
            "x86_64-linux": {
                "clean": f"{STORE_DIR}/{g['clean']['drv']}",
                "flaky": f"{STORE_DIR}/{g['flaky']['drv']}",
            }
        }
        sys.stdout.write(json.dumps(out))
        return 0
    if attr.endswith(".clean.drvPath"):
        sys.stdout.write(f"{STORE_DIR}/{g['clean']['drv']}")
        return 0
    if attr.endswith(".flaky.drvPath"):
        sys.stdout.write(f"{STORE_DIR}/{g['flaky']['drv']}")
        return 0
    sys.stderr.write(f"unknown eval attr: {attr}\n")
    return 1


def cmd_derivation(args: list[str]) -> int:
    # nix derivation show --recursive <drv...>
    drv_paths = [a for a in args if a.startswith("/nix/store/") or a.endswith(".drv")]
    derivations = {}
    for p in drv_paths:
        base = os.path.basename(p)
        meta_path = os.path.join(STORE_DIR, f".meta-{base}.json")
        if not os.path.exists(meta_path):
            sys.stderr.write(f"derivation metadata not found: {p}\n")
            return 1
        meta = json.loads(open(meta_path, "r", encoding="utf-8").read())
        g = graph_for_rev(meta["rev"])
        write_drv_meta(g)
        derivations[g["deps"]["drv"]] = {
            "system": "x86_64-linux",
            "inputs": {"drvs": {}},
            "outputs": {"out": {"path": g["deps"]["out"]}},
            "version": 4,
        }
        for k in ("clean", "flaky"):
            derivations[g[k]["drv"]] = {
                "system": "x86_64-linux",
                "inputs": {"drvs": {g["deps"]["drv"]: {"dynamicOutputs": {}, "outputs": ["out"]}}},
                "outputs": {"out": {"path": g[k]["out"]}},
                "version": 4,
            }
    sys.stdout.write(json.dumps({"version": 4, "derivations": derivations}))
    return 0


def cmd_build(args: list[str]) -> int:
    cache_url = None
    netrc_path = None
    rebuild = False
    target = None
    i = 0
    while i < len(args):
        a = args[i]
        if a == "--extra-substituters" and i + 1 < len(args):
            cache_url = args[i + 1].split("?", 1)[0].rstrip("/")
            i += 2
        elif a == "--option" and i + 2 < len(args):
            if args[i + 1] == "netrc-file":
                netrc_path = args[i + 2]
            i += 3
        elif a == "--rebuild":
            rebuild = True
            i += 1
        elif a.startswith("/nix/store/"):
            target = a.split("^", 1)[0]
            i += 1
        else:
            i += 1

    if not target:
        sys.stderr.write("missing drv target\n")
        return 1
    base = os.path.basename(target)
    meta_path = os.path.join(STORE_DIR, f".meta-{base}.json")
    if not os.path.exists(meta_path):
        sys.stderr.write(f"error: path '{target}' is not valid on {NODE_NAME}\n")
        return 1
    meta = json.loads(open(meta_path, "r", encoding="utf-8").read())
    kind = meta["kind"]
    rev = meta["rev"]
    auth = parse_netrc(netrc_path)

    # Verify consumer can pull its shared dep from Alakir's signed `/nix-cache`!
    if meta.get("deps_out") and cache_url:
        dep_hash = meta["deps_out"].split("-", 1)[0]
        try:
            st, body = http_req("GET", f"{cache_url}/{dep_hash}.narinfo", auth)
        except Exception as e:
            sys.stderr.write(f"error fetching shared dep {dep_hash} from cache: {e}\n")
            return 1
        if st != 200 or b"Sig: alakir-1:" not in body:
            sys.stderr.write(f"error: shared dep {dep_hash} missing/unsigned in cache (HTTP {st})\n")
            return 1

    # Flaky check deterministically fails on initial build (non-rebuild) so DST verifies:
    # 1. Failed checks are NEVER cached in `/nix-cache`
    # 2. Downstream impure CD effects are `Skipped`
    # 3. `invalidate_and_retry` (sets `--rebuild`) recovers cleanly!
    if kind == "flaky" and "flaky" in rev and not rebuild:
        sys.stderr.write(f"[{NODE_NAME}] flaky check failed on attempt 1 for {rev} (not cached)\n")
        return 1

    # Give concurrent overlapping-closure runs a deterministic in-flight window so Kinoko
    # exercises `ci/drv/<out_hash>` Chubby lease contention, work-stealing, and active cancel.
    if "overlap" in rev:
        time.sleep(0.25)

    out_path = os.path.join(STORE_DIR, meta["out"])
    with open(out_path, "wb") as f:
        f.write(f"built {kind} rev={rev} node={NODE_NAME} rebuild={rebuild}\n".encode("utf-8"))
    sys.stdout.write(f"[{NODE_NAME}] built {kind} rev={rev} out={out_path} rebuild={rebuild}\n")
    return 0


def cmd_copy(args: list[str]) -> int:
    cache_url = None
    netrc_path = None
    paths = []
    i = 0
    while i < len(args):
        a = args[i]
        if a == "--to" and i + 1 < len(args):
            cache_url = args[i + 1].split("?", 1)[0].rstrip("/")
            i += 2
        elif a == "--option" and i + 2 < len(args):
            if args[i + 1] == "netrc-file":
                netrc_path = args[i + 2]
            i += 3
        elif a.startswith("/nix/store/"):
            paths.append(a)
            i += 1
        else:
            i += 1

    if not cache_url:
        sys.stderr.write("missing --to cache_url\n")
        return 1
    auth = parse_netrc(netrc_path)
    for out_path in paths:
        base = os.path.basename(out_path)
        shash = base.split("-", 1)[0]
        payload = f"nar-payload-{base}".encode("utf-8")
        h32 = sha256_nix32(payload)
        nar_name = f"{h32}.nar.zst"
        st1, body1 = http_req("PUT", f"{cache_url}/nar/{nar_name}", auth, payload)
        if st1 != 200:
            sys.stderr.write(f"PUT nar failed ({st1}): {body1}\n")
            return 1
        narinfo = (
            f"StorePath: {out_path}\n"
            f"URL: nar/{nar_name}\n"
            f"Compression: zstd\n"
            f"FileHash: sha256:{h32}\n"
            f"FileSize: {len(payload)}\n"
            f"NarHash: sha256:{h32}\n"
            f"NarSize: {len(payload)}\n"
            f"References:\n"
        ).encode("utf-8")
        st2, body2 = http_req("PUT", f"{cache_url}/{shash}.narinfo", auth, narinfo)
        if st2 != 200:
            sys.stderr.write(f"PUT narinfo failed ({st2}): {body2}\n")
            return 1
        sys.stderr.write(f"[{NODE_NAME}] copied {out_path} -> {cache_url}\n")
    return 0


def main() -> int:
    if len(sys.argv) < 2:
        return 1
    sub = sys.argv[1]
    rest = sys.argv[2:]
    if sub == "flake":
        return cmd_flake(rest)
    if sub == "eval":
        return cmd_eval(rest)
    if sub == "derivation":
        return cmd_derivation(rest)
    if sub == "build":
        return cmd_build(rest)
    if sub == "copy":
        return cmd_copy(rest)
    sys.stderr.write(f"unknown nix subcommand: {sub}\n")
    return 1


if __name__ == "__main__":
    sys.exit(main())
