mock_provider "aws" {
  alias = "message_store"
}

variables {
  table_name              = "nexvox-local-capacity-fixture"
  region                  = "us-east-1"
  writer_tenant_id        = "tenant_fixture"
  max_read_request_units  = 64
  max_write_request_units = 32
}

run "accept_explicit_upper_throughput_bound" {
  command = plan

  variables {
    max_read_request_units  = 40000
    max_write_request_units = 40000
  }

  assert {
    condition     = var.max_read_request_units == 40000 && var.max_write_request_units == 40000
    error_message = "The inclusive upper edge must be valid in the module input contract; it is not deployment capacity approval."
  }
}

run "reject_above_upper_read_bound" {
  command = plan

  variables {
    max_read_request_units = 40001
  }

  expect_failures = [var.max_read_request_units]
}

run "reject_above_upper_write_bound" {
  command = plan

  variables {
    max_write_request_units = 40001
  }

  expect_failures = [var.max_write_request_units]
}
