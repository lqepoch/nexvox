module "shape" {
  source = "../identity-table-shape"
  target = var.target
}

resource "aws_dynamodb_table" "identity" {
  provider = aws.identity_store
  for_each = module.shape.identity_tables

  region                      = var.target.region
  name                        = each.value.table_name
  billing_mode                = "PAY_PER_REQUEST"
  hash_key                    = each.value.partition_key.name
  range_key                   = each.value.sort_key.name
  stream_enabled              = each.value.stream_enabled
  deletion_protection_enabled = true

  attribute {
    name = each.value.partition_key.name
    type = each.value.partition_key.type
  }

  attribute {
    name = each.value.sort_key.name
    type = each.value.sort_key.type
  }

  on_demand_throughput {
    max_read_request_units  = var.limits[each.key].max_read_request_units
    max_write_request_units = var.limits[each.key].max_write_request_units
  }

  point_in_time_recovery {
    enabled                 = true
    recovery_period_in_days = var.limits[each.key].recovery_period_days
  }

  tags = {
    ManagedBy     = "Terraform"
    NexVoxPurpose = each.key
  }

  lifecycle {
    prevent_destroy = true

    # This compares the observed ARN when available; it is not a pre-call account guard.
    # 此条件在 ARN 可用时比较实际值，不是服务调用前的账户保护。
    postcondition {
      condition     = self.arn == each.value.table_arn
      error_message = "The observed identity table ARN does not match the approved tuple."
    }
  }
}
