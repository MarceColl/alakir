variable "cluster_name" {
  description = "Short prefix for UpCloud resources and node hostnames."
  type        = string
  default     = "alakir"
}

variable "zone" {
  description = "UpCloud zone (fi-hel2 pairs with europe-1 Object Storage; de-fra1 with europe-2; nl-ams1 with europe-3)."
  type        = string
  default     = "fi-hel2"
}

variable "s3_region" {
  description = "UpCloud Managed Object Storage region matching your zone (europe-1 = fi-hel2, europe-2 = de-fra1, europe-3 = nl-ams1)."
  type        = string
  default     = "europe-1"
}

variable "plan" {
  description = "UpCloud server plan (e.g. STARTER-4xCPU-16GB = €30/mo 50 GiB, STARTER-4xCPU-8GB = €22/mo 40 GiB)."
  type        = string
  default     = "STARTER-4xCPU-16GB"
}

variable "storage_size_gb" {
  description = "Root disk size in GiB per node (must match Starter plan size: 50 for STARTER-4xCPU-16GB, 40 for STARTER-4xCPU-8GB)."
  type        = number
  default     = 50
}

variable "ssh_public_key" {
  description = "SSH public key installed on root@ each NixOS node."
  type        = string
}

variable "alakir_flake" {
  description = "Nix flake reference supplying nixosModules.alakir."
  type        = string
  default     = "github:kinoko-sh/alakir/main"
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
