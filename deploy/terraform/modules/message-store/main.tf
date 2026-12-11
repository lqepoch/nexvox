resource "aws_dynamodb_table" "message_store" {
  provider = aws.message_store
  region   = var.region

  name                        = var.table_name
  billing_mode                = "PAY_PER_REQUEST"
  hash_key                    = "pk"
  range_key                   = "sk"
  deletion_protection_enabled = true
  stream_enabled              = false

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  on_demand_throughput {
    max_read_request_units  = var.max_read_request_units
    max_write_request_units = var.max_write_request_units
  }

  point_in_time_recovery {
    enabled                 = true
    recovery_period_in_days = 35
  }

  dynamic "server_side_encryption" {
    for_each = var.kms_key_arn == null ? [] : [var.kms_key_arn]
    content {
      enabled     = true
      kms_key_arn = server_side_encryption.value
    }
  }

  tags = merge(var.tags, {
    ManagedBy    = "Terraform"
    NexVoxSchema = "nexvox-outbox-v1"
  })

  lifecycle {
    prevent_destroy = true

    precondition {
      condition     = var.kms_key_arn == null ? true : try(split(":", var.kms_key_arn)[3] == var.region, false)
      error_message = "The customer-managed KMS key must be in the message store region."
    }
  }
}
