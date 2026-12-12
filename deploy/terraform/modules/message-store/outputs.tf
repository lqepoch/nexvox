output "table_name" {
  description = "Literal table name accepted by the message/outbox repository."
  value       = aws_dynamodb_table.message_store.name
}

output "table_arn" {
  description = "Exact ARN for this single message/outbox table."
  value       = aws_dynamodb_table.message_store.arn
}

output "table_region" {
  description = "Explicit region for service SDK and deployment wiring."
  value       = aws_dynamodb_table.message_store.region
}

output "writer_policy_json" {
  description = "Unattached IAM policy for one tenant's write-side repository. No query, scan, mutation beyond the append transaction, or table administration."
  value = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReplayReceipt"
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem"]
        Resource = [aws_dynamodb_table.message_store.arn]
        Condition = {
          "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = ["TENANT#${var.writer_tenant_id}#SEND#*"] }
          Null                      = { "dynamodb:LeadingKeys" = "false" }
        }
      },
      {
        Sid      = "AppendTransaction"
        Effect   = "Allow"
        Action   = ["dynamodb:PutItem"]
        Resource = [aws_dynamodb_table.message_store.arn]
        Condition = {
          "ForAllValues:StringLike" = {
            "dynamodb:LeadingKeys" = ["TENANT#${var.writer_tenant_id}#SEND#*", "TENANT#${var.writer_tenant_id}#MESSAGE#*"]
          }
          Null                 = { "dynamodb:LeadingKeys" = "false" }
          StringEquals         = { "dynamodb:EnclosingOperation" = "TransactWriteItems" }
          StringEqualsIfExists = { "dynamodb:ReturnValues" = "NONE" }
        }
      }
    ]
  })
}
