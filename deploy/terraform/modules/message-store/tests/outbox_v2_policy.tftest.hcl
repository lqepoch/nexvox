mock_provider "aws" {
  alias           = "message_store"
  override_during = plan
  mock_resource "aws_dynamodb_table" {
    defaults = { arn = "arn:aws:dynamodb:us-east-1:111111111111:table/nexvox-local-fixture" }
  }
}

variables {
  table_name              = "nexvox-local-fixture"
  region                  = "us-east-1"
  writer_tenant_id        = "tenant_fixture"
  max_read_request_units  = 64
  max_write_request_units = 32
}

run "candidates_disabled_by_default" {
  command = plan
  assert {
    condition     = output.outbox_v2_writer_policy_json == null && output.outbox_v2_worker_policy_json == null
    error_message = "Neither candidate policy should be available by default."
  }
}

run "v2_candidate_capabilities" {
  command = plan
  variables {
    enable_outbox_v2_policy_candidates = true
  }
  assert {
    condition = (
      length(jsondecode(output.outbox_v2_writer_policy_json).Statement) == 2 &&
      length(jsondecode(output.outbox_v2_worker_policy_json).Statement) == 1 &&
      alltrue(concat(
        [for s in jsondecode(output.outbox_v2_writer_policy_json).Statement : s.Effect == "Allow" && s.Resource == ["arn:aws:dynamodb:us-east-1:111111111111:table/nexvox-local-fixture"]],
        [for s in jsondecode(output.outbox_v2_worker_policy_json).Statement : s.Effect == "Allow" && s.Resource == ["arn:aws:dynamodb:us-east-1:111111111111:table/nexvox-local-fixture"]]
      ))
    )
    error_message = "Policy must use exactly the expected number of table-scoped allow statements."
  }
  assert {
    condition = (
      jsondecode(output.outbox_v2_writer_policy_json).Statement[0].Action == ["dynamodb:GetItem"] &&
      jsondecode(output.outbox_v2_writer_policy_json).Statement[0].Condition["ForAllValues:StringLike"]["dynamodb:LeadingKeys"] == ["TENANT#tenant_fixture#SEND#*"] &&
      jsondecode(output.outbox_v2_writer_policy_json).Statement[0].Condition.Null["dynamodb:LeadingKeys"] == "false" &&
      jsondecode(output.outbox_v2_writer_policy_json).Statement[0].Condition.StringNotEquals["dynamodb:EnclosingOperation"] == "TransactGetItems"
    )
    error_message = "Writer's read grant must cover only direct, same-tenant receipt lookup."
  }
  assert {
    condition = (
      jsondecode(output.outbox_v2_writer_policy_json).Statement[1].Action == ["dynamodb:PutItem"] &&
      toset(jsondecode(output.outbox_v2_writer_policy_json).Statement[1].Condition["ForAllValues:StringLike"]["dynamodb:LeadingKeys"]) == toset(["TENANT#tenant_fixture#MESSAGE#*", "TENANT#tenant_fixture#SEND#*", "TENANT#tenant_fixture#OUTBOX#*"]) &&
      jsondecode(output.outbox_v2_writer_policy_json).Statement[1].Condition.Null["dynamodb:LeadingKeys"] == "false" &&
      jsondecode(output.outbox_v2_writer_policy_json).Statement[1].Condition.StringEquals["dynamodb:EnclosingOperation"] == "TransactWriteItems" &&
      jsondecode(output.outbox_v2_writer_policy_json).Statement[1].Condition.StringEqualsIfExists["dynamodb:ReturnValues"] == "NONE"
    )
    error_message = "Writer may append only transactionally to its three partition namespaces."
  }
  assert {
    condition = (
      jsondecode(output.outbox_v2_worker_policy_json).Statement[0].Action == ["dynamodb:UpdateItem"] &&
      jsondecode(output.outbox_v2_worker_policy_json).Statement[0].Condition["ForAllValues:StringLike"]["dynamodb:LeadingKeys"] == ["TENANT#tenant_fixture#OUTBOX#*"] &&
      toset(jsondecode(output.outbox_v2_worker_policy_json).Statement[0].Condition["ForAllValues:StringEquals"]["dynamodb:Attributes"]) == toset(["pk", "sk", "schema", "tenant", "message_id", "state", "lease_owner", "lease_generation", "lease_expires_ns", "lease_due_ns"]) &&
      jsondecode(output.outbox_v2_worker_policy_json).Statement[0].Condition.Null["dynamodb:LeadingKeys"] == "false" &&
      jsondecode(output.outbox_v2_worker_policy_json).Statement[0].Condition.Null["dynamodb:Attributes"] == "false" &&
      jsondecode(output.outbox_v2_worker_policy_json).Statement[0].Condition.StringNotEquals["dynamodb:EnclosingOperation"] == "TransactWriteItems" &&
      toset(jsondecode(output.outbox_v2_worker_policy_json).Statement[0].Condition.StringEqualsIfExists["dynamodb:ReturnValues"]) == toset(["NONE", "ALL_NEW"])
    )
    error_message = "Worker may only conditionally update isolated V2 metadata with the known return modes."
  }
}
