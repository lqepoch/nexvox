mock_provider "aws" {
  alias = "message_store"
}

variables {
  table_name              = "nexvox-local-region-fixture"
  region                  = "us-gov-west-1"
  writer_tenant_id        = "tenant_fixture"
  max_read_request_units  = 64
  max_write_request_units = 32
}

run "accept_canonical_region_shape" {
  command = plan

  assert {
    condition     = var.region == "us-gov-west-1"
    error_message = "Shape validation must not normalize an explicit syntactically valid target."
  }
}

run "reject_zero_region_suffix" {
  command = plan
  variables {
    region = "us-east-0"
  }
  expect_failures = [var.region]
}

run "reject_zero_padded_region_suffix" {
  command = plan
  variables {
    region = "us-east-01"
  }
  expect_failures = [var.region]
}

run "reject_oversized_region_suffix" {
  command = plan
  variables {
    region = "us-east-100"
  }
  expect_failures = [var.region]
}

run "accept_64_byte_region_shape" {
  command = plan
  variables {
    region = "us-${join("", [for i in range(59) : "a"])}-1"
  }
  assert {
    condition     = length(var.region) == 64
    error_message = "The inclusive 64 ASCII byte limit is accepted by input shape validation only."
  }
}

run "reject_65_byte_region_shape" {
  command = plan
  variables {
    region = "us-${join("", [for i in range(60) : "a"])}-1"
  }
  expect_failures = [var.region]
}
