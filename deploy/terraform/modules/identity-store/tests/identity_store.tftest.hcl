mock_provider "aws" {
  alias           = "identity_store"
  override_during = plan
}

override_resource {
  target          = aws_dynamodb_table.identity["directory"]
  override_during = plan
  values = {
    arn = "arn:aws:dynamodb:us-east-1:123456789012:table/SyntheticDirectory"
  }
}

override_resource {
  target          = aws_dynamodb_table.identity["authority"]
  override_during = plan
  values = {
    arn = "arn:aws:dynamodb:us-east-1:123456789012:table/SyntheticAuthority"
  }
}

variables {
  target = {
    partition       = "aws"
    region          = "us-east-1"
    account         = "123456789012"
    directory_table = "SyntheticDirectory"
    authority_table = "SyntheticAuthority"
    message_table   = "SyntheticMessages"
  }
  limits = {
    directory = {
      max_read_request_units  = 7
      max_write_request_units = 5
      recovery_period_days    = 1
    }
    authority = {
      max_read_request_units  = 17
      max_write_request_units = 13
      recovery_period_days    = 35
    }
  }
}

run "exact_two_identity_tables" {
  command = plan

  assert {
    condition     = toset(keys(aws_dynamodb_table.identity)) == toset(["directory", "authority"])
    error_message = "Exactly two independently scoped identity resources are expected."
  }

  assert {
    condition = alltrue([
      for purpose, table in aws_dynamodb_table.identity :
      table.region == var.target.region && table.name == module.shape.identity_tables[purpose].table_name &&
      table.name != var.target.message_table &&
      output.tables[purpose].arn == module.shape.identity_tables[purpose].table_arn
    ])
    error_message = "Each observed ARN, Region and name must match the exact identity shape."
  }

  assert {
    condition = alltrue([
      for purpose, table in aws_dynamodb_table.identity :
      table.hash_key == "pk" && table.range_key == "sk" &&
      toset([for key in table.attribute : "${key.name}:${key.type}"]) == toset(["pk:S", "sk:S"]) &&
      table.billing_mode == "PAY_PER_REQUEST" && table.deletion_protection_enabled &&
      table.on_demand_throughput[0].max_read_request_units == var.limits[purpose].max_read_request_units &&
      table.on_demand_throughput[0].max_write_request_units == var.limits[purpose].max_write_request_units &&
      table.point_in_time_recovery[0].enabled &&
      table.point_in_time_recovery[0].recovery_period_in_days == var.limits[purpose].recovery_period_days &&
      !table.stream_enabled && length(table.ttl) == 0 && length(table.global_secondary_index) == 0 &&
      length(table.local_secondary_index) == 0 && length(table.server_side_encryption) == 0 &&
      table.tags["NexVoxPurpose"] == purpose
    ])
    error_message = "Protection, retention, independent capacity and base-only shape must remain exact."
  }
}

run "wrong_observed_account_is_rejected" {
  command = plan

  override_resource {
    target          = aws_dynamodb_table.identity["directory"]
    override_during = plan
    values = {
      arn = "arn:aws:dynamodb:us-east-1:987654321098:table/SyntheticDirectory"
    }
  }

  expect_failures = [aws_dynamodb_table.identity["directory"]]
}

run "upper_capacity_bound_is_rejected" {
  command = plan

  variables {
    limits = {
      directory = {
        max_read_request_units  = 40001
        max_write_request_units = 5
        recovery_period_days    = 1
      }
      authority = {
        max_read_request_units  = 17
        max_write_request_units = 13
        recovery_period_days    = 35
      }
    }
  }

  expect_failures = [var.limits]
}

run "retention_cannot_be_fractional" {
  command = plan

  variables {
    limits = {
      directory = {
        max_read_request_units  = 7
        max_write_request_units = 5
        recovery_period_days    = 1
      }
      authority = {
        max_read_request_units  = 17
        max_write_request_units = 13
        recovery_period_days    = 1.5
      }
    }
  }

  expect_failures = [var.limits]
}
