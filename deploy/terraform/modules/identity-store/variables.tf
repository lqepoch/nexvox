variable "target" {
  description = "Independently approved commercial AWS tuple; the existing message table must be distinct and is not managed here."
  type = object({
    partition       = string
    region          = string
    account         = string
    directory_table = string
    authority_table = string
    message_table   = string
  })
  nullable = false
}

variable "limits" {
  description = "Explicit per-table integer on-demand read/write limits and separately approved PITR retention. No defaults."
  type = object({
    directory = object({
      max_read_request_units  = number
      max_write_request_units = number
      recovery_period_days    = number
    })
    authority = object({
      max_read_request_units  = number
      max_write_request_units = number
      recovery_period_days    = number
    })
  })
  nullable = false

  validation {
    condition = try(alltrue(flatten([
      for limit in [var.limits.directory, var.limits.authority] : [
        for units in [limit.max_read_request_units, limit.max_write_request_units] :
        units >= 1 && units <= 40000 && floor(units) == units
      ]
    ])), false)
    error_message = "Each identity table requires integer read and write ceilings from 1 to 40000."
  }

  validation {
    condition = try(alltrue([
      for limit in [var.limits.directory, var.limits.authority] :
      limit.recovery_period_days >= 1 && limit.recovery_period_days <= 35 && floor(limit.recovery_period_days) == limit.recovery_period_days
    ]), false)
    error_message = "Each identity table requires independently approved integer PITR retention from 1 to 35 days."
  }
}
