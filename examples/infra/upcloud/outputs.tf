output "node_public_ips" {
  description = "Public IPv4 addresses of the 3 UpCloud Alakir nodes (point your DNS A records here)."
  value = {
    for k, s in upcloud_server.node :
    k => one([for iface in s.network_interface : iface.ip_address if iface.type == "public"])
  }
}

output "node_private_ips" {
  description = "Private UpCloud SDN IPv4 addresses used for Raft mTLS, WireGuard, and Object Storage."
  value       = { for k, v in local.nodes : k => v.private_ip }
}

output "api_url" {
  description = "Alakir Control API + embedded SQL/cluster UI on node-1."
  value       = "http://${one([for iface in upcloud_server.node["node-1"].network_interface : iface.ip_address if iface.type == "public"])}:7400"
}

output "ui_url" {
  description = "Alakir Web UI on node-1."
  value       = "http://${one([for iface in upcloud_server.node["node-1"].network_interface : iface.ip_address if iface.type == "public"])}:7400/ui"
}

output "api_token" {
  description = "Cluster Control API bearer token."
  value       = random_id.api_token.hex
  sensitive   = true
}

output "s3_bucket" {
  description = "UpCloud Managed Object Storage bucket name."
  value       = upcloud_managed_object_storage_bucket.alakir.name
}

output "s3_endpoint" {
  description = "UpCloud Managed Object Storage private SDN S3 endpoint URL."
  value       = local.s3_endpoint
}

output "neon_s3_uri_prefix" {
  description = "Pass --archive <this>/<db-name> --archive-endpoint <s3_endpoint> --archive-region <s3_region> when creating a Mini-Neon database."
  value       = "s3://${upcloud_managed_object_storage_bucket.alakir.name}"
}

output "ssh_commands" {
  description = "Quick SSH commands for each cluster node."
  value = {
    for k, s in upcloud_server.node :
    k => "ssh root@${one([for iface in s.network_interface : iface.ip_address if iface.type == "public"])}"
  }
}
