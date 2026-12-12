mock_provider "aws" {
  alias           = "deployment"
  override_during = plan
}

override_resource {
  target          = module.message_store.aws_dynamodb_table.message_store
  override_during = plan
  values = {
    arn = "arn:aws:dynamodb:us-east-1:123456789012:table/SyntheticMessages"
  }
}

override_resource {
  target          = module.identity_store.aws_dynamodb_table.identity["directory"]
  override_during = plan
  values = {
    arn = "arn:aws:dynamodb:us-east-1:123456789012:table/SyntheticDirectory"
  }
}

override_resource {
  target          = module.identity_store.aws_dynamodb_table.identity["authority"]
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
  writer_tenant_id = "synthetic-tenant"
  message_limits = {
    max_read_request_units  = 64
    max_write_request_units = 32
  }
  identity_limits = {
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

run "exact_greenfield_table_observations" {
  command = plan

  assert {
    condition     = toset(keys(output.tables)) == toset(["messages", "directory", "authority"])
    error_message = "The stack must emit only the three approved datastore scopes."
  }

  assert {
    condition = alltrue([
      for label, name in {
        messages  = "SyntheticMessages"
        directory = "SyntheticDirectory"
        authority = "SyntheticAuthority"
      } : output.tables[label].name == name && output.tables[label].region == "us-east-1" &&
      output.tables[label].arn == "arn:aws:dynamodb:us-east-1:123456789012:table/${name}"
    ])
    error_message = "Each observed provider scope must equal the independently approved tuple."
  }
}

run "wrong_observed_message_scope_is_rejected" {
  command = plan

  override_resource {
    target          = module.message_store.aws_dynamodb_table.message_store
    override_during = plan
    values = {
      arn = "arn:aws:dynamodb:us-west-2:123456789012:table/SyntheticMessages"
    }
  }

  expect_failures = [output.tables]
}

# These inputs fail the root declaration before the shared provider or children consume the tuple.
# 这些输入在共享提供程序或子模块使用目标参数前，由根声明拒绝。
run "root_rejects_identity_message_collision" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "us-east-1"
      account         = "123456789012"
      directory_table = "SyntheticMessages"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "root_rejects_malformed_account" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "us-east-1"
      account         = "12345678901x"
      directory_table = "SyntheticDirectory"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "root_rejects_noncommercial_partition" {
  command = plan

  variables {
    target = {
      partition       = "aws-us-gov"
      region          = "us-east-1"
      account         = "123456789012"
      directory_table = "SyntheticDirectory"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}
