output "tables" {
  description = "Names, observed provider ARNs, and configured Region for the two identity tables."
  value = {
    for purpose, table in aws_dynamodb_table.identity : purpose => {
      name   = table.name
      arn    = table.arn
      region = table.region
    }
  }
}
