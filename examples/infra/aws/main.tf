terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

provider "aws" {
  region = var.region
}

data "aws_availability_zones" "available" {
  state = "available"
}

data "aws_ami" "nixos" {
  most_recent = true
  owners      = ["427812963091"] # Official NixOS AMIs

  filter {
    name   = "name"
    values = ["nixos/25.11*-aarch64-linux"]
  }

  filter {
    name   = "architecture"
    values = ["arm64"]
  }
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, 3)

  nodes = {
    "node-1" = { idx = 0, private_ip = "10.20.1.10", is_bootstrap = true, join_delay = 0 }
    "node-2" = { idx = 1, private_ip = "10.20.2.10", is_bootstrap = false, join_delay = 0 }
    "node-3" = { idx = 2, private_ip = "10.20.3.10", is_bootstrap = false, join_delay = 5 }
  }

  bootstrap_ip = local.nodes["node-1"].private_ip
}

# --- Networking (3-AZ VPC) ---

resource "aws_vpc" "main" {
  cidr_block           = "10.20.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = { Name = "${var.cluster_name}-vpc" }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${var.cluster_name}-igw" }
}

resource "aws_subnet" "public" {
  count                   = 3
  vpc_id                  = aws_vpc.main.id
  availability_zone       = local.azs[count.index]
  cidr_block              = "10.20.${count.index + 1}.0/24"
  map_public_ip_on_launch = true

  tags = { Name = "${var.cluster_name}-public-${count.index + 1}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }

  tags = { Name = "${var.cluster_name}-public-rt" }
}

resource "aws_route_table_association" "public" {
  count          = 3
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_security_group" "cluster" {
  name        = "${var.cluster_name}-sg"
  description = "Alakir 3-node cluster security group"
  vpc_id      = aws_vpc.main.id

  # Public HTTP/HTTPS edge ingress (plus Let's Encrypt ACME HTTP-01)
  ingress {
    description = "HTTP ingress"
    from_port   = 80
    to_port     = 80
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    description = "HTTPS ingress"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  # Admin SSH and Control API / UI (bearer-token authenticated)
  ingress {
    description = "SSH"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = var.admin_cidrs
  }

  ingress {
    description = "Alakir Control API and UI"
    from_port   = 7400
    to_port     = 7400
    protocol    = "tcp"
    cidr_blocks = var.admin_cidrs
  }

  # Intra-cluster WireGuard mesh + Raft mTLS + API forwarding
  ingress {
    description = "Intra-cluster WireGuard"
    from_port   = 51820
    to_port     = 51820
    protocol    = "udp"
    self        = true
  }

  ingress {
    description = "Intra-cluster Control API and Raft mTLS"
    from_port   = 7400
    to_port     = 7401
    protocol    = "tcp"
    self        = true
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "${var.cluster_name}-sg" }
}

# --- Real S3 Bucket + Least-Privilege Instance Profile for Mini-Neon ---

resource "random_id" "bucket_suffix" {
  byte_length = 4
}

resource "aws_s3_bucket" "neon" {
  bucket        = "${var.cluster_name}-neon-${random_id.bucket_suffix.hex}"
  force_destroy = var.force_destroy_bucket

  tags = { Name = "${var.cluster_name}-neon" }
}

resource "aws_s3_bucket_public_access_block" "neon" {
  bucket                  = aws_s3_bucket.neon.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "neon" {
  bucket = aws_s3_bucket.neon.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_iam_role" "node" {
  name = "${var.cluster_name}-node-${random_id.bucket_suffix.hex}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "neon_s3" {
  name = "${var.cluster_name}-neon-s3"
  role = aws_iam_role.node.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = [aws_s3_bucket.neon.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = ["${aws_s3_bucket.neon.arn}/*"]
      }
    ]
  })
}

resource "aws_iam_instance_profile" "node" {
  name = "${var.cluster_name}-node-${random_id.bucket_suffix.hex}"
  role = aws_iam_role.node.name
}

# --- Cluster Bootstrap Tokens + SSH Key ---

resource "random_id" "join_token" {
  byte_length = 32
}

resource "random_id" "api_token" {
  byte_length = 32
}

resource "aws_key_pair" "admin" {
  key_name   = "${var.cluster_name}-admin-${random_id.bucket_suffix.hex}"
  public_key = var.ssh_public_key
}

# --- 3x NixOS Graviton EC2 Cluster Nodes ---

resource "aws_instance" "node" {
  for_each = local.nodes

  ami                         = data.aws_ami.nixos.id
  instance_type               = var.instance_type
  subnet_id                   = aws_subnet.public[each.value.idx].id
  private_ip                  = each.value.private_ip
  associate_public_ip_address = true
  vpc_security_group_ids      = [aws_security_group.cluster.id]
  iam_instance_profile        = aws_iam_instance_profile.node.name
  key_name                    = aws_key_pair.admin.key_name

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required" # Enforce IMDSv2
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = var.root_volume_gb
    encrypted   = true
  }

  user_data = templatefile("${path.module}/user-data.sh.tftpl", {
    node_name      = "${var.cluster_name}-${each.key}"
    alakir_flake   = var.alakir_flake
    ssh_public_key = var.ssh_public_key
    private_ip     = each.value.private_ip
    bootstrap_ip   = local.bootstrap_ip
    is_bootstrap   = each.value.is_bootstrap
    join_delay     = each.value.join_delay
    join_token     = random_id.join_token.hex
    api_token      = random_id.api_token.hex
    acme_email     = var.acme_email
    acme_staging   = var.acme_staging
    redirect_https = var.redirect_https
    s3_bucket      = aws_s3_bucket.neon.bucket
    aws_region     = var.region
  })

  tags = {
    Name    = "${var.cluster_name}-${each.key}"
    Cluster = var.cluster_name
    Role    = "voter"
  }
}
