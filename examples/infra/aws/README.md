# Deploy a 3-Node Alakir Cluster on AWS (NixOS + Real S3)

Declarative OpenTofu / Terraform example that provisions a production-shaped **3-AZ, 3-node NixOS Graviton (`arm64`) Alakir cluster** on AWS:

- **Official NixOS 25.11 `arm64` AMI** (`427812963091`) configured via `github:MarceColl/alakir#nixosModules.alakir`.
- **Zero-touch 3-node Raft + kernel WireGuard (`alakir0`) bootstrap** across 3 Availability Zones (`10.20.{1,2,3}.10`).
- **Real AWS S3 bucket + least-privilege EC2 IMDSv2 IAM instance profile** (zero static AWS keys) for Managed Postgres Level 2 (Mini-Neon).
- **Automatic Let's Encrypt ACME HTTP-01 TLS** when `acme_email` is set (otherwise self-signed certs).

## Quick start

```bash
cd examples/infra/aws

# 1. Authenticate AWS CLI (short-term credentials) and export for OpenTofu
aws login --profile alakir
eval "$(aws configure export-credentials --profile alakir --format env)"

# 2. Configure your SSH public key (and optional ACME email)
cat > terraform.tfvars <<EOF
region         = "eu-north-1"
ssh_public_key = "$(cat ~/.ssh/id_ed25519.pub)"
acme_email     = "you@example.com"
EOF

# 3. Provision all 3 NixOS nodes + VPC + S3 + IAM
tofu init
tofu apply
```

## Verify the cluster

Nodes build `alakir` from the flake on first boot (~2-3 min), auto-bootstrap Raft + WireGuard, and expose the Control API & Web UI:

```bash
export ALAKIR_API=$(tofu output -raw api_url)
export ALAKIR_TOKEN=$(tofu output -raw api_token)

# Watch bootstrap progress on node-1 if desired
ssh root@$(tofu output -json node_public_ips | jq -r '."node-1"') journalctl -u amazon-init -f

# Check 3-node Raft + WireGuard status
curl -sH "Authorization: Bearer $ALAKIR_TOKEN" "$ALAKIR_API/v1/state" | jq .nodes
```

Open `$(tofu output -raw ui_url)` in your browser (enter `ALAKIR_TOKEN`) to inspect nodes, services, and run queries in the embedded Mini-Neon SQL Console.

## Create a Mini-Neon database backed by real AWS S3

```bash
BUCKET=$(tofu output -raw neon_s3_bucket)
ssh root@$(tofu output -json node_public_ips | jq -r '."node-1"') \
  "ALAKIR_TOKEN=$ALAKIR_TOKEN alakir db create myapp --separated \
    --archive s3://$BUCKET/myapp --archive-region eu-north-1"
```

Every node authenticates to S3 automatically via EC2 IMDSv2 (`aws_iam_instance_profile.node`), and writes the database connection string to the cluster secret `db/myapp/url`.

## Point a domain for automatic Let's Encrypt HTTPS

Create A records for your domain (e.g. `alakir.example.com`) pointing to all 3 `node_public_ips`. Any service deployed with that route automatically receives a Let's Encrypt certificate via HTTP-01 on the Raft leader, synced encrypted across all 3 nodes.

## Teardown

```bash
tofu destroy
```
