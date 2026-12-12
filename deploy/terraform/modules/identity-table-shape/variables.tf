variable "target" {
  description = "A separately approved commercial AWS deployment tuple. The existing message table name is used only to reject aliasing."
  type = object({
    partition       = string
    region          = string
    account         = string
    directory_table = string
    authority_table = string
    message_table   = string
  })
  nullable = false

  validation {
    condition = try(
      var.target.partition == "aws" &&
      can(regex("^[a-z]{2}-[a-z0-9]+-[1-9][0-9]?$", var.target.region)) &&
      !startswith(var.target.region, "cn-") &&
      can(regex("^[0-9]{12}$", var.target.account)),
      false
    )
    error_message = "Set an explicit commercial aws partition, Region, and 12-digit account."
  }

  validation {
    condition = try(
      alltrue([for name in [var.target.directory_table, var.target.authority_table, var.target.message_table] :
        can(regex("^[A-Za-z0-9_.-]{3,255}$", name))
      ]) &&
      length(distinct([var.target.directory_table, var.target.authority_table, var.target.message_table])) == 3,
      false
    )
    error_message = "The directory, authority, and existing message table names must be distinct literal DynamoDB table names."
  }
}
