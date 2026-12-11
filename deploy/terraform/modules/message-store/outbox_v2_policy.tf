variable "enable_outbox_v2_policy_candidates" {
  description = "Emit unattached candidate policy documents only. Requires separate hosted AWS authorization proof before use."
  type        = bool
  nullable    = false
  default     = false
}

locals {
  outbox_v2_tenant = "TENANT#${var.writer_tenant_id}"
  outbox_v2_table  = aws_dynamodb_table.message_store.arn
}

output "outbox_v2_writer_policy_json" {
  description = "Optional, unattached writer policy candidate. Does not select an adapter layout or attach IAM."
  value = var.enable_outbox_v2_policy_candidates ? jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReplayV2Receipt"
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem"]
        Resource = [local.outbox_v2_table]
        Condition = {
          "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = ["${local.outbox_v2_tenant}#SEND#*"] }
          Null                      = { "dynamodb:LeadingKeys" = "false" }
          StringNotEquals           = { "dynamodb:EnclosingOperation" = "TransactGetItems" }
        }
      },
      {
        Sid      = "AppendV2Transaction"
        Effect   = "Allow"
        Action   = ["dynamodb:PutItem"]
        Resource = [local.outbox_v2_table]
        Condition = {
          "ForAllValues:StringLike" = {
            "dynamodb:LeadingKeys" = [
              "${local.outbox_v2_tenant}#SEND#*",
              "${local.outbox_v2_tenant}#MESSAGE#*",
              "${local.outbox_v2_tenant}#OUTBOX#*"
            ]
          }
          Null                 = { "dynamodb:LeadingKeys" = "false" }
          StringEquals         = { "dynamodb:EnclosingOperation" = "TransactWriteItems" }
          StringEqualsIfExists = { "dynamodb:ReturnValues" = "NONE" }
        }
      }
    ]
  }) : null
}

output "outbox_v2_worker_policy_json" {
  description = "Optional, unattached UpdateItem-only candidate for the metadata-only isolated OUTBOX partition."
  value = var.enable_outbox_v2_policy_candidates ? jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "UpdateKnownV2Outbox"
        Effect   = "Allow"
        Action   = ["dynamodb:UpdateItem"]
        Resource = [local.outbox_v2_table]
        Condition = {
          "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = ["${local.outbox_v2_tenant}#OUTBOX#*"] }
          "ForAllValues:StringEquals" = {
            "dynamodb:Attributes" = [
              "pk", "sk", "schema", "tenant", "message_id", "state",
              "lease_owner", "lease_generation", "lease_expires_ns", "lease_due_ns"
            ]
          }
          Null = {
            "dynamodb:LeadingKeys" = "false"
            "dynamodb:Attributes"  = "false"
          }
          StringNotEquals      = { "dynamodb:EnclosingOperation" = "TransactWriteItems" }
          StringEqualsIfExists = { "dynamodb:ReturnValues" = ["NONE", "ALL_NEW"] }
        }
      }
    ]
  }) : null
}
