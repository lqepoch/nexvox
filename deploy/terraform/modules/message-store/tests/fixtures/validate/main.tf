terraform {
  required_version = ">= 1.10.0, < 2.0.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.75.0"
    }
  }
}

# Validation-only caller. Never plan or apply this fixture.
# 仅用于静态校验的调用方。不要对此样例执行计划或部署。
provider "aws" {
  alias  = "validation_only"
  region = "us-east-1"
}

module "validation_only" {
  source = "../../.."
  providers = {
    aws.message_store = aws.validation_only
  }

  table_name              = "nexvox-validation-only"
  region                  = "us-east-1"
  writer_tenant_id        = "fixture_tenant"
  max_read_request_units  = 64
  max_write_request_units = 32
}
