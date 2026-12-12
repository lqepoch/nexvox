locals {
  identity_shapes = {
    for purpose, name in {
      directory = var.target.directory_table
      authority = var.target.authority_table
      } : purpose => {
      table_name = name
      table_arn  = "arn:${var.target.partition}:dynamodb:${var.target.region}:${var.target.account}:table/${name}"
      partition_key = {
        name = "pk"
        type = "S"
      }
      sort_key = {
        name = "sk"
        type = "S"
      }
      global_secondary_indexes = []
      local_secondary_indexes  = []
      stream_enabled           = false
      ttl_enabled              = false
    }
  }
}

output "identity_tables" {
  description = "Required identity table shapes and exact expected ARNs. This module creates or discovers no tables."
  value       = local.identity_shapes
}
