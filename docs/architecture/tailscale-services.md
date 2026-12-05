# Tailscale Services Ingress & Identity Auth (opt-in)

Alakir can expose both **its own dashboard/API (`svc:alakir`)** and every deployed
workload route whose host is **exactly one DNS label below the tailnet MagicDNS
suffix** (`<service>.<tailnet>.ts.net`) through **native Tailscale Services**, and
authenticate requests arriving from local `tailscaled` Serve via the trusted
`Tailscale-User-Login` header.

This is a node-local edge integration. It is not part of Raft, not part of the
Capability Graph, and never gates deploys.

## Quick Setup

Run the interactive setup wizard (prompts masked with `*` on a new line, validates
`tskey-api-...` vs `tskey-auth-...`, verifies the key, and writes `<data-dir>/tailscale.env`
with mode `0600`):

```bash
alakir tailscale setup --data-dir /var/lib/alakir
```

1. **Tailscale API access token** (`tskey-api-...` from `https://console.tailscale.com/admin/settings/keys`, or press Enter to skip API auto-provisioning and run serve-only).
2. **Allowed Tailscale owners** (comma-separated logins like `alice@example.com`, or leave blank to automatically allow all active tailnet admins — `owner`, `admin`, `it-admin`, `network-admin`).

Then start the daemon with `--tailscale-ingress`:

```bash
alakir daemon --data-dir /var/lib/alakir \
  --ingress-http 127.0.0.1:7480 \
  --tailscale-ingress
```

`--tailscale-ingress` implies `--ingress-http 127.0.0.1:7480` when no ingress address is
given. The listener must be loopback (or unspecified); non-loopback ingress addresses are
rejected because the proxy target is local.

## Configuration

| Setting | Default | Meaning |
|---|---|---|
| `--tailscale-service-tag` | `tag:alakir-svc` | Ownership tag applied to Services the daemon creates; only Services with this tag are adopted for workload routes. |
| `--tailscale-self-service` / `ALAKIR_TAILSCALE_SELF_SERVICE` | `alakir` | Self-service name (`svc:alakir` → Alakir's own dashboard/API). Pass `""` to disable self-serving. |
| `--tailscale-owner` / `ALAKIR_TAILSCALE_OWNERS` | *(empty = tailnet admins)* | Explicit allowed `Tailscale-User-Login` logins (repeatable flag or comma-separated env). When empty, active tailnet admins from `GET /tailnet/-/users` are allowed. |
| `TAILSCALE_API_KEY` / `TAILSCALE_API_KEY_FILE` | — | Single Tailscale API access token (`tskey-api-...`). Rejects node auth keys (`tskey-auth-...`). |
| `TAILSCALE_OAUTH_CLIENT_ID` / `..._SECRET` (+ `*_FILE`) | — | Optional OAuth client credentials (alternative to `TAILSCALE_API_KEY`). |
| `TAILSCALE_OAUTH_SCOPES` | `services` | Space-delimited OAuth scopes when using OAuth (`services`, or `services users:read` for admin discovery). |
| `ALAKIR_TAILSCALE_BIN` | `tailscale` | CLI binary path. |
| `ALAKIR_TAILSCALE_API_URL` | `https://api.tailscale.com/api/v2` | API base. Plaintext `http://` is allowed only for loopback test overrides. |
| `ALAKIR_TAILSCALE_RECONCILE_SECS` | `30` | Periodic heal interval (5–3600). |

Credentials are loaded from environment variables, `*_FILE` paths, or `<data-dir>/tailscale.env`
(mode `0600`), held in memory only, never written to Raft/CAS/logs/CLI args, and redacted in
`Debug` and error output.

## Tailscale-User Identity Auth (`Tailscale-User-Login`)

When `--tailscale-ingress` is enabled, Alakir checks `Tailscale-User-Login` alongside the
standard Bearer API token on `/v1/*` endpoints:

1. **Loopback-only trust:** `Tailscale-User-Login` is **only** inspected when the TCP
   connection originates from loopback (`127.0.0.1` / `::1`, where local `tailscaled` Serve
   proxies from). Any header sent over a non-loopback socket is ignored.
2. **Owners or admins:**
   - If `--tailscale-owner` / `ALAKIR_TAILSCALE_OWNERS` is configured, only exact
     case-insensitive logins in that list are authorized.
   - Otherwise, Alakir fetches active tailnet admins (`owner`, `admin`, `it-admin`,
     `network-admin` with non-suspended `member` status) from `GET /tailnet/-/users` every
     5 minutes and fails closed if the list cannot be retrieved.
3. **Zero-token dashboard:** `GET /v1/auth/me` reports the authenticated Tailscale login,
   so `/ui` automatically signs in via Tailscale without pasting a bearer token. Bearer
   tokens continue to work unchanged for CLI, CI, and automation.

## Tailnet Prerequisites

- **HTTPS enabled** for the tailnet and MagicDNS on.
- The daemon node must be a **tagged** node (Tailscale requires tagged hosts for Services).
- For automatic host approval without clicking Approve in the admin console, add
  `autoApprovers.services` in tailnet ACLs:

```jsonc
{
  "tagOwners": {
    "tag:alakir-access": ["..."],
    "tag:alakir-svc": ["tag:alakir-access"]
  },
  "autoApprovers": {
    "services": {
      "svc:alakir": ["tag:alakir-access"],
      "tag:alakir-svc": ["tag:alakir-access"]
    }
  },
  "grants": [
    { "src": ["alice@example.com"], "dst": ["svc:alakir", "tag:alakir-svc"], "ip": ["443"] }
  ]
}
```

## What It Manages

1. **Self-service (`svc:alakir`):** Creates `svc:alakir` if missing (when API credentials are
   present), proxies `https://alakir.<tailnet>.ts.net` → `http://127.0.0.1:<api-port>`,
   advertises it, and never drains it on workload route churn.
2. **Workload routes (`<label>.<MagicDNSSuffix>`):**
   - Exact single DNS label match only (no wildcards, ports, paths, or multi-label subdomains).
   - Missing Service → created with `ports: ["tcp:443"]`, `tags: ["tag:alakir-svc"]`.
   - Existing Service tagged `tag:alakir-svc` → adopted (merges missing port/tag without
     clobbering existing addresses, display name, comment, ports, or tags).
   - Untagged / externally managed Service → skipped entirely (never modified or drained).
   - Local Serve endpoint `tcp:443` → `http://127.0.0.1:<ingress-port>`, preserving the
     incoming `Host` header for Alakir's existing Host-based router.
3. **Route deletion:** Drains (`tailscale serve drain`) only workload Services this daemon
   adopted. Service definitions are never deleted.

## Verify

```bash
tailscale status --json | jq '.Self.CapMap."service-host"'
tailscale serve get-config --all
curl -fsS https://alakir.<tailnet>.ts.net/v1/auth/me
```
