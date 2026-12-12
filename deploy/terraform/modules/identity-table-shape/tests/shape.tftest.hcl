variables {
  target = {
    partition       = "aws"
    region          = "us-east-1"
    account         = "123456789012"
    directory_table = "SyntheticDirectory"
    authority_table = "SyntheticAuthority"
    message_table   = "SyntheticMessages"
  }
}

run "exact_identity_outputs" {
  command = plan

  assert {
    condition     = toset(keys(output.identity_tables)) == toset(["directory", "authority"])
    error_message = "Only the identity directory and authority shapes are expected."
  }

  assert {
    condition = (
      output.identity_tables.directory.table_name == "SyntheticDirectory" &&
      output.identity_tables.directory.table_arn == "arn:aws:dynamodb:us-east-1:123456789012:table/SyntheticDirectory" &&
      output.identity_tables.authority.table_name == "SyntheticAuthority" &&
      output.identity_tables.authority.table_arn == "arn:aws:dynamodb:us-east-1:123456789012:table/SyntheticAuthority"
    )
    error_message = "Expected ARNs must retain the exact synthetic account, Region and table names."
  }

  assert {
    condition = alltrue([
      for table in values(output.identity_tables) :
      table.partition_key.name == "pk" && table.partition_key.type == "S" &&
      table.sort_key.name == "sk" && table.sort_key.type == "S" &&
      length(table.global_secondary_indexes) == 0 && length(table.local_secondary_indexes) == 0 &&
      !table.stream_enabled && !table.ttl_enabled
    ])
    error_message = "Both shapes must stay base-table only with string pk/sk and disabled streams/TTL."
  }
}

run "foreign_partition" {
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

run "restricted_gov_region" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "us-gov-west-1"
      account         = "123456789012"
      directory_table = "SyntheticDirectory"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "restricted_china_region" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "cn-north-1"
      account         = "123456789012"
      directory_table = "SyntheticDirectory"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "implicit_region_rejected" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = ""
      account         = "123456789012"
      directory_table = "SyntheticDirectory"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "invalid_account" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "us-east-1"
      account         = "12345678901*"
      directory_table = "SyntheticDirectory"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "name_is_not_an_arn" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "us-east-1"
      account         = "123456789012"
      directory_table = "arn:aws:dynamodb:us-east-1:123456789012:table/Directory"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "shared_identity_table" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "us-east-1"
      account         = "123456789012"
      directory_table = "SyntheticAuthority"
      authority_table = "SyntheticAuthority"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "directory_aliases_messages" {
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

run "authority_aliases_messages" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "us-east-1"
      account         = "123456789012"
      directory_table = "SyntheticDirectory"
      authority_table = "SyntheticMessages"
      message_table   = "SyntheticMessages"
    }
  }

  expect_failures = [var.target]
}

run "invalid_message_name" {
  command = plan

  variables {
    target = {
      partition       = "aws"
      region          = "us-east-1"
      account         = "123456789012"
      directory_table = "SyntheticDirectory"
      authority_table = "SyntheticAuthority"
      message_table   = "m"
    }
  }

  expect_failures = [var.target]
}
