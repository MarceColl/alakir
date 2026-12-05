terraform {
  required_version = ">= 1.6.0"

  required_providers {
    upcloud = {
      source  = "UpCloudLtd/upcloud"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
    local = {
      source  = "hashicorp/local"
      version = "~> 2.5"
    }
  }
}

provider "upcloud" {
  # Reads UPCLOUD_TOKEN (or UPCLOUD_USERNAME / UPCLOUD_PASSWORD) from environment.
}

locals {
  nodes = {
    "node-1" = { private_ip = "10.20.1.10", is_bootstrap = true, join_delay = 0 }
    "node-2" = { private_ip = "10.20.1.11", is_bootstrap = false, join_delay = 0 }
    "node-3" = { private_ip = "10.20.1.12", is_bootstrap = false, join_delay = 5 }
  }

  bootstrap_ip = local.nodes["node-1"].private_ip
  bucket_name  = "${var.cluster_name}-${random_id.bucket_suffix.hex}"
  s3_domain    = one([for e in upcloud_managed_object_storage.alakir.endpoint : e.domain_name if e.type == "private"])
  s3_endpoint  = "https://${local.s3_domain}"
}

# --- Private SDN Network (10.20.1.0/24) + Anti-Affinity Server Group ---

resource "upcloud_router" "main" {
  name = "${var.cluster_name}-router"
}

resource "upcloud_network" "main" {
  name   = "${var.cluster_name}-net"
  zone   = var.zone
  router = upcloud_router.main.id

  ip_network {
    address = "10.20.1.0/24"
    dhcp    = true
    family  = "IPv4"
  }
}

resource "upcloud_server_group" "cluster" {
  title                = "${var.cluster_name}-cluster"
  anti_affinity_policy = "yes"
  members              = [for s in upcloud_server.node : s.id]
}

# --- Native UpCloud Managed Object Storage (S3 on Private SDN, 0 egress / 0 req fees) ---

resource "random_id" "bucket_suffix" {
  byte_length = 4
}

resource "upcloud_managed_object_storage" "alakir" {
  name              = "${var.cluster_name}-s3-${random_id.bucket_suffix.hex}"
  region            = var.s3_region
  configured_status = "started"

  network {
    family = "IPv4"
    name   = "private"
    type   = "private"
    uuid   = upcloud_network.main.id
  }
}

resource "upcloud_managed_object_storage_bucket" "alakir" {
  service_uuid = upcloud_managed_object_storage.alakir.id
  name         = local.bucket_name
}

resource "upcloud_managed_object_storage_policy" "alakir" {
  service_uuid = upcloud_managed_object_storage.alakir.id
  name         = "${var.cluster_name}-rw"
  description  = "Least-privilege read/write access to Alakir bucket"

  document = urlencode(jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = ["arn:aws:s3:::${local.bucket_name}"]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = ["arn:aws:s3:::${local.bucket_name}/*"]
      }
    ]
  }))
}

resource "upcloud_managed_object_storage_user" "alakir" {
  service_uuid = upcloud_managed_object_storage.alakir.id
  username     = "${var.cluster_name}-node"
}

resource "upcloud_managed_object_storage_user_policy" "alakir" {
  service_uuid = upcloud_managed_object_storage.alakir.id
  username     = upcloud_managed_object_storage_user.alakir.username
  name         = upcloud_managed_object_storage_policy.alakir.name
}

resource "upcloud_managed_object_storage_user_access_key" "alakir" {
  service_uuid = upcloud_managed_object_storage.alakir.id
  username     = upcloud_managed_object_storage_user.alakir.username
  status       = "Active"
}

# --- Cluster Bootstrap Tokens ---

resource "random_id" "join_token" {
  byte_length = 32
}

resource "random_id" "api_token" {
  byte_length = 32
}

# --- 3x UpCloud VMs (wiped & installed cleanly with NixOS via nixos-anywhere + disko) ---

resource "upcloud_server" "node" {
  for_each = local.nodes

  hostname = "${var.cluster_name}-${each.key}"
  zone     = var.zone
  plan     = var.plan
  firewall = true
  metadata = true

  template {
    storage = "Ubuntu Server 24.04 LTS (Noble Numbat)"
    size    = var.storage_size_gb
    address = "virtio"
  }

  network_interface {
    type = "public"
  }

  network_interface {
    type       = "private"
    network    = upcloud_network.main.id
    ip_address = each.value.private_ip
  }

  login {
    user = "root"
    keys = [var.ssh_public_key]
  }

  lifecycle {
    ignore_changes = [template, login]
  }
}

resource "upcloud_firewall_rules" "node" {
  for_each = local.nodes

  server_id = upcloud_server.node[each.key].id

  firewall_rule {
    action                 = "accept"
    comment                = "HTTP ingress"
    direction              = "in"
    family                 = "IPv4"
    protocol               = "tcp"
    destination_port_start = "80"
    destination_port_end   = "80"
  }

  firewall_rule {
    action                 = "accept"
    comment                = "HTTPS ingress"
    direction              = "in"
    family                 = "IPv4"
    protocol               = "tcp"
    destination_port_start = "443"
    destination_port_end   = "443"
  }

  firewall_rule {
    action                 = "accept"
    comment                = "SSH"
    direction              = "in"
    family                 = "IPv4"
    protocol               = "tcp"
    destination_port_start = "22"
    destination_port_end   = "22"
  }

  firewall_rule {
    action                 = "accept"
    comment                = "Alakir Control API and UI"
    direction              = "in"
    family                 = "IPv4"
    protocol               = "tcp"
    destination_port_start = "7400"
    destination_port_end   = "7400"
  }

  firewall_rule {
    action                 = "accept"
    comment                = "Intra-cluster SDN Raft and API"
    direction              = "in"
    family                 = "IPv4"
    protocol               = "tcp"
    source_address_start   = "10.20.1.0"
    source_address_end     = "10.20.1.255"
    destination_port_start = "7400"
    destination_port_end   = "7401"
  }

  firewall_rule {
    action                 = "accept"
    comment                = "Intra-cluster WireGuard"
    direction              = "in"
    family                 = "IPv4"
    protocol               = "udp"
    source_address_start   = "10.20.1.0"
    source_address_end     = "10.20.1.255"
    destination_port_start = "51820"
    destination_port_end   = "51820"
  }

  firewall_rule {
    action            = "accept"
    comment           = "DNS replies (UDP 53)"
    direction         = "in"
    family            = "IPv4"
    protocol          = "udp"
    source_port_start = "53"
    source_port_end   = "53"
  }

  firewall_rule {
    action            = "accept"
    comment           = "DHCP replies (UDP 67)"
    direction         = "in"
    family            = "IPv4"
    protocol          = "udp"
    source_port_start = "67"
    source_port_end   = "67"
  }

  firewall_rule {
    action            = "accept"
    comment           = "NTP replies (UDP 123)"
    direction         = "in"
    family            = "IPv4"
    protocol          = "udp"
    source_port_start = "123"
    source_port_end   = "123"
  }

  firewall_rule {
    action    = "accept"
    comment   = "ICMP"
    direction = "in"
    family    = "IPv4"
    protocol  = "icmp"
  }

  firewall_rule {
    action    = "drop"
    comment   = "Default drop inbound IPv4"
    direction = "in"
    family    = "IPv4"
  }
}

# --- Generated NixOS + Disko Flake & Per-Node Secret Extra-Files (gitignored) ---

resource "local_file" "nixos_flake" {
  filename = "${path.module}/.generated/nixos/flake.nix"
  content = templatefile("${path.module}/templates/flake.nix.tftpl", {
    alakir_flake = var.alakir_flake
  })
}

resource "local_file" "disko_config" {
  filename = "${path.module}/.generated/nixos/disko-config.nix"
  content  = file("${path.module}/templates/disko-config.nix")
}

resource "local_file" "node_nix" {
  for_each = local.nodes

  filename = "${path.module}/.generated/nixos/${each.key}.nix"
  content = templatefile("${path.module}/templates/node.nix.tftpl", {
    node_name      = "${var.cluster_name}-${each.key}"
    ssh_public_key = var.ssh_public_key
    private_ip     = each.value.private_ip
    bootstrap_ip   = local.bootstrap_ip
    is_bootstrap   = each.value.is_bootstrap
    join_delay     = each.value.join_delay
    acme_email     = var.acme_email
    acme_staging   = var.acme_staging
    redirect_https = var.redirect_https
    s3_bucket      = upcloud_managed_object_storage_bucket.alakir.name
    s3_region      = var.s3_region
    s3_endpoint    = local.s3_endpoint
  })
}

resource "local_sensitive_file" "s3_env" {
  filename        = "${path.module}/.generated/extra/var/lib/alakir/s3.env"
  file_permission = "0600"
  content         = <<-EOT
    AWS_ACCESS_KEY_ID=${upcloud_managed_object_storage_user_access_key.alakir.access_key_id}
    AWS_SECRET_ACCESS_KEY=${upcloud_managed_object_storage_user_access_key.alakir.secret_access_key}
  EOT
}

resource "local_sensitive_file" "bootstrap_env" {
  filename        = "${path.module}/.generated/extra/var/lib/alakir/bootstrap.env"
  file_permission = "0600"
  content         = <<-EOT
    ALAKIR_JOIN_TOKEN=${random_id.join_token.hex}
    ALAKIR_API_TOKEN=${random_id.api_token.hex}
  EOT
}
