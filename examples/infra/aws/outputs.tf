output "node_public_ips" {
  description = "Public IPv4 addresses of the 3 NixOS Alakir nodes (point your DNS A records here)."
  value       = { for k, v in aws_instance.node : k => v.public_ip }
}

output "node_private_ips" {
  description = "Private VPC IPv4 addresses used for Raft mTLS and WireGuard endpoints."
  value       = { for k, v in aws_instance.node : k => v.private_ip }
}

output "api_url" {
  description = "Alakir Control API + embedded SQL/cluster UI on node-1."
  value       = "http://${aws_instance.node["node-1"].public_ip}:7400"
}

output "ui_url" {
  description = "Alakir Web UI on node-1."
  value       = "http://${aws_instance.node["node-1"].public_ip}:7400/ui"
}

output "api_token" {
  description = "Cluster Control API bearer token."
  value       = random_id.api_token.hex
  sensitive   = true
}

output "neon_s3_bucket" {
  description = "Real AWS S3 bucket for Mini-Neon Level-2 PageServer storage."
  value       = aws_s3_bucket.neon.bucket
}

output "neon_s3_uri_prefix" {
  description = "Pass --archive-target <this>/<db-name> --archive-region <region> when creating a Mini-Neon database."
  value       = "s3://${aws_s3_bucket.neon.bucket}"
}

output "ssh_commands" {
  description = "Quick SSH commands for each cluster node."
  value       = { for k, v in aws_instance.node : k => "ssh root@${v.public_ip}" }
}
