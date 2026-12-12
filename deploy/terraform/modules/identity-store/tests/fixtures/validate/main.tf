terraform {
  required_version = ">= 1.10.0, < 2.0.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.75.0"
    }
  }
}

# Static caller fixture only; never plan or apply it.
# 仅作为调用方静态校验样例，禁止执行 plan 或 apply。
provider "aws" {
  alias               = "validation_only"
  region              = "us-east-1"
  allowed_account_ids = ["123456789012"]
}

module "validation_only" {
  source = "../../.."
  providers = {
    aws.identity_store = aws.validation_only
  }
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
