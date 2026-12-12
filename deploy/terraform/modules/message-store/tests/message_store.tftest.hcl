mock_provider "aws" {
  alias           = "message_store"
  override_during = plan

  mock_resource "aws_dynamodb_table" {
    defaults = {
      arn = "arn:aws:dynamodb:us-east-1:111111111111:table/nexvox-local-fixture"
    }
  }
}

variables {
  table_name              = "nexvox-local-fixture"
  region                  = "us-east-1"
  writer_tenant_id        = "tenant_fixture"
  max_read_request_units  = 64
  max_write_request_units = 32
  tags = {
    NexVoxSchema = "caller-cannot-override"
    Environment  = "mock-only"
  }
}

run "table_contract" {
  command = plan

  assert {
    condition     = aws_dynamodb_table.message_store.hash_key == "pk" && aws_dynamodb_table.message_store.range_key == "sk" && toset([for key in aws_dynamodb_table.message_store.attribute : "${key.name}:${key.type}"]) == toset(["pk:S", "sk:S"])
    error_message = "The v1 Go repository requires exactly the string pk/sk base key."
  }

  assert {
    condition     = aws_dynamodb_table.message_store.billing_mode == "PAY_PER_REQUEST" && aws_dynamodb_table.message_store.on_demand_throughput[0].max_read_request_units == 64 && aws_dynamodb_table.message_store.on_demand_throughput[0].max_write_request_units == 32
    error_message = "On-demand request ceilings must match the caller's explicit controls."
  }

  assert {
    condition     = aws_dynamodb_table.message_store.deletion_protection_enabled && aws_dynamodb_table.message_store.point_in_time_recovery[0].enabled && aws_dynamodb_table.message_store.point_in_time_recovery[0].recovery_period_in_days == 35
    error_message = "The table must enable service deletion protection and 35 days of PITR."
  }

  assert {
    condition     = length(aws_dynamodb_table.message_store.ttl) == 0 && length(aws_dynamodb_table.message_store.global_secondary_index) == 0 && !aws_dynamodb_table.message_store.stream_enabled
    error_message = "The append-only v1 adapter has no TTL, GSI or stream contract."
  }

  assert {
    condition     = length(aws_dynamodb_table.message_store.server_side_encryption) == 0 && output.table_region == "us-east-1" && output.table_name == "nexvox-local-fixture" && aws_dynamodb_table.message_store.tags["NexVoxSchema"] == "nexvox-outbox-v1"
    error_message = "Expect AWS-owned encryption by default, explicit region/name and reserved schema tag."
  }
}

run "least_privilege_write_side" {
  command = plan

  assert {
    condition     = length(jsondecode(output.writer_policy_json).Statement) == 2 && alltrue([for statement in jsondecode(output.writer_policy_json).Statement : statement.Effect == "Allow" && statement.Resource == [output.table_arn]])
    error_message = "Policy must contain two allow statements, scoped only to the exact emitted table ARN."
  }

  assert {
    condition = (
      toset(jsondecode(output.writer_policy_json).Statement[0].Action) == toset(["dynamodb:GetItem"]) &&
      toset(jsondecode(output.writer_policy_json).Statement[0].Condition["ForAllValues:StringLike"]["dynamodb:LeadingKeys"]) == toset(["TENANT#tenant_fixture#SEND#*"]) &&
      jsondecode(output.writer_policy_json).Statement[0].Condition.Null["dynamodb:LeadingKeys"] == "false"
    )
    error_message = "Read-side IAM must permit only this tenant's receipt keyspace and reject a missing key context."
  }

  assert {
    condition = (
      toset(jsondecode(output.writer_policy_json).Statement[1].Action) == toset(["dynamodb:PutItem"]) &&
      jsondecode(output.writer_policy_json).Statement[1].Condition.StringEquals["dynamodb:EnclosingOperation"] == "TransactWriteItems" &&
      toset(jsondecode(output.writer_policy_json).Statement[1].Condition["ForAllValues:StringLike"]["dynamodb:LeadingKeys"]) == toset(["TENANT#tenant_fixture#SEND#*", "TENANT#tenant_fixture#MESSAGE#*"]) &&
      jsondecode(output.writer_policy_json).Statement[1].Condition.Null["dynamodb:LeadingKeys"] == "false" &&
      jsondecode(output.writer_policy_json).Statement[1].Condition.StringEqualsIfExists["dynamodb:ReturnValues"] == "NONE"
    )
    error_message = "Writes must be scoped transactional puts without requested return values."
  }
}

run "allow_only_existing_same_region_customer_key" {
  command = plan

  variables {
    kms_key_arn = "arn:aws:kms:us-east-1:111111111111:key/12345678-1234-1234-1234-123456789abc"
  }

  assert {
    condition     = aws_dynamodb_table.message_store.server_side_encryption[0].enabled && aws_dynamodb_table.message_store.server_side_encryption[0].kms_key_arn == var.kms_key_arn
    error_message = "Explicit customer key injection must not create a key or switch back to the default encryption."
  }
}

run "reject_cross_region_key" {
  command = plan

  variables {
    kms_key_arn = "arn:aws:kms:us-west-2:111111111111:key/12345678-1234-1234-1234-123456789abc"
  }

  expect_failures = [aws_dynamodb_table.message_store]
}

run "reject_unsafe_tenant" {
  command = plan

  variables {
    writer_tenant_id = "tenant#other*"
  }

  expect_failures = [var.writer_tenant_id]
}

run "reject_missing_or_invalid_limits" {
  command = plan

  variables {
    max_write_request_units = -1
    max_read_request_units  = 1.5
  }

  expect_failures = [var.max_read_request_units, var.max_write_request_units]
}
