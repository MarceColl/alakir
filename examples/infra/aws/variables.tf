variable "region" {
  description = "AWS region to deploy the 3-node Alakir cluster into."
  type        = string
  default     = "eu-north-1"
}

variable "cluster_name" {
  description = "Short prefix for AWS resources and node hostnames."
  type        = string
  default     = "alakir"
}

variable "instance_type" {
  description = "Graviton (arm64) EC2 instance type. t4g.large (8 GB RAM) builds Nix closures comfortably."
  type        = string
  default     = "t4g.large"
}

variable "root_volume_gb" {
  description = "Encrypted gp3 root volume size in GB per node."
  type        = number
  default     = 40
}

variable "ssh_public_key" {
  description = "SSH public key installed on root@ each NixOS node."
  type        = string
}

variable "admin_cidrs" {
  description = "CIDR blocks allowed to reach SSH (22) and the Alakir Control API/UI (7400)."
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "alakir_flake" {
  description = "Nix flake reference supplying nixosModules.alakir."
  type        = string
  default     = "github:MarceColl/alakir/main"
}

variable "acme_email" {
  description = "Email address for automatic Let's Encrypt ACME HTTP-01 TLS certificates (null = self-signed certs)."
  type        = string
  default     = null
}

variable "acme_staging" {
  description = "Use Let's Encrypt staging directory when testing ACME."
  type        = bool
  default     = false
}

variable "redirect_https" {
  description = "Redirect HTTP ingress requests to HTTPS (except ACME HTTP-01 challenges)."
  type        = bool
  default     = false
}

variable "force_destroy_bucket" {
  description = "Allow OpenTofu destroy to delete non-empty Mini-Neon S3 bucket."
  type        = bool
  default     = true
}
