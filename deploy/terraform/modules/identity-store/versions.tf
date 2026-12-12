terraform {
  required_version = ">= 1.10.0, < 2.0.0"

  required_providers {
    aws = {
      source                = "hashicorp/aws"
      version               = ">= 6.75.0, < 7.0.0"
      configuration_aliases = [aws.identity_store]
    }
  }
}
