variable "table_name" {
  description = "Table name passed verbatim to the NexVox DynamoDB outbox repository."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[A-Za-z0-9_.-]{3,255}$", var.table_name))
    error_message = "table_name must contain 3–255 ASCII letters, digits, underscores, dots, or hyphens."
  }
}

variable "region" {
  description = "Explicit AWS region for this single-region table; configure the injected provider for the same region."
  type        = string
  nullable    = false

  validation {
    # Keep the offline shape aligned with internal/platform/preflight.
    # 与 internal/platform/preflight 的离线区域格式校验保持一致。
    condition     = length(var.region) <= 64 && can(regex("^[a-z]{2}(-[a-z0-9]+)+-[1-9][0-9]?$", var.region))
    error_message = "region must be a canonical region-shaped code of at most 64 characters, e.g. us-east-1."
  }
}

variable "writer_tenant_id" {
  description = "Single canonical tenant ID used to scope the optional write-side IAM policy output."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[A-Za-z0-9_-]{1,128}$", var.writer_tenant_id))
    error_message = "writer_tenant_id must contain 1–128 ASCII letters, digits, underscores, or hyphens."
  }
}

variable "max_read_request_units" {
  description = "Explicit on-demand read throughput ceiling (not a hard spending limit)."
  type        = number
  nullable    = false

  validation {
    condition     = var.max_read_request_units >= 1 && var.max_read_request_units <= 40000 && floor(var.max_read_request_units) == var.max_read_request_units
    error_message = "max_read_request_units must be an integer from 1 to 40000."
  }
}

variable "max_write_request_units" {
  description = "Explicit on-demand write throughput ceiling (not a hard spending limit)."
  type        = number
  nullable    = false

  validation {
    condition     = var.max_write_request_units >= 1 && var.max_write_request_units <= 40000 && floor(var.max_write_request_units) == var.max_write_request_units
    error_message = "max_write_request_units must be an integer from 1 to 40000."
  }
}

variable "kms_key_arn" {
  description = "Optional ARN of an existing customer-managed KMS key in this region; null uses DynamoDB's AWS-owned key."
  type        = string
  default     = null

  validation {
    condition = var.kms_key_arn == null ? true : can(regex(
      "^arn:aws(-[a-z]+)*:kms:[a-z0-9-]+:[0-9]{12}:key/([a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}|mrk-[a-f0-9]{32})$",
      var.kms_key_arn
    ))
    error_message = "kms_key_arn must identify an existing KMS key (not an alias ARN)."
  }
}

variable "tags" {
  description = "Caller tags. The schema and management tags are reserved."
  type        = map(string)
  default     = {}
  nullable    = false
}
