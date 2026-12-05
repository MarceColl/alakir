# Deploy a 3-Node Alakir Cluster on UpCloud (OpenTofu + `nixos-anywhere` + `disko` + Managed Object Storage)

Declarative OpenTofu stack using the single official `UpCloudLtd/upcloud` provider to provision a **3-node `x86_64-linux` NixOS Alakir cluster** on UpCloud with **private SDN Managed Object Storage** (zero egress fees, zero per-request fees, ~€5/mo for 250 GiB):

- **Single provider, single API token:** OpenTofu provisions the private SDN network (`10.20.1.0/24`), anti-affinity server group, firewall rules, 3 VMs, Managed Object Storage instance, S3 bucket, least-privilege S3 policy, S3 user, and S3 access keys automatically.
- **Private SDN S3 traffic:** Object Storage attaches directly to the cluster's private SDN network for sub-millisecond cold Postgres / DO / Nix cache reads.
- **Clean NixOS install via `nixos-anywhere` + `disko`:** Formats `/dev/vda` declaratively and installs `/etc/nixos#alakir` (ready for Alakir CI rolling deploys).
- **Zero secrets in `/nix/store`:** Generated S3 keys (`/var/lib/alakir/s3.env`) and bootstrap tokens (`/var/lib/alakir/bootstrap.env`) are injected with mode `0600` via `--extra-files`.

## Quick start

```bash
cd examples/infra/upcloud

# 1. Export your UpCloud API token
export UPCLOUD_TOKEN="..."

# 2. Configure terraform.tfvars (gitignored)
cat > terraform.tfvars <<EOF
zone           = "fi-hel2"
s3_region      = "europe-1"
plan           = "CLOUDNATIVE-4xCPU-8GB"   # or "4xCPU-8GB" / "4xCPU-16GB"
ssh_public_key = "$(cat ~/.ssh/id_ed25519.pub)"
acme_email     = "you@example.com"
EOF

# 3. Provision SDN, firewall, 3 VMs, Managed Object Storage, bucket, and S3 keys
tofu init
tofu apply

# 4. Install NixOS + Alakir onto all 3 VMs (uses local `nix` or falls back to `nixos/nix` via Docker)
./install.sh
```

## Verify the cluster

```bash
export ALAKIR_API=$(tofu output -raw api_url)
export ALAKIR_TOKEN=$(tofu output -raw api_token)

curl -sH "Authorization: Bearer $ALAKIR_TOKEN" "$ALAKIR_API/v1/state" | jq .nodes
```

## Create a Mini-Neon database backed by UpCloud Managed Object Storage

```bash
BUCKET=$(tofu output -raw neon_s3_uri_prefix)
ENDPOINT=$(tofu output -raw s3_endpoint)
ssh root@$(tofu output -json node_public_ips | jq -r '."node-1"') \
  "ALAKIR_TOKEN=$ALAKIR_TOKEN alakir db create myapp \
    --archive $BUCKET/myapp --archive-endpoint $ENDPOINT --archive-region europe-1"
```

## Teardown

```bash
tofu destroy
```
