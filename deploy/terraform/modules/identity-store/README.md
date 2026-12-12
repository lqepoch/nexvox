# Opt-in DynamoDB identity tables

A reusable child module for the Cognito subject directory and protected
session authority. It consumes the provider-free sibling
`identity-table-shape`, and declares exactly two tables, at stable resource
addresses `aws_dynamodb_table.identity["directory"]` and
`aws_dynamodb_table.identity["authority"]`. It does not adopt, alter or
create another copy of the existing message table.

The caller owns the reviewed provider alias, Region, account, credentials
and Terraform state. Before any separately authorized live use, the caller
must configure a real account guard (for example `allowed_account_ids`)
and verify the approved deployment tuple through its independent process.
The ARN postcondition checks the provider observation when available, which
may be after a service call; it does not prevent a wrong-account API call.
There is no configured provider, backend, IAM, runtime activation, identity
data seeding, or deployment workflow in this module.

Both tables use the adapter's base string `pk` and `sk`, DynamoDB-owned
encryption by default, independent explicit on-demand read/write ceilings,
deletion protection and Terraform `prevent_destroy`. They configure neither
secondary indexes, streams nor TTL. Each table requires explicit PITR
retention (1–35 days); approval must address identity retention and backup
access. Throughput ceilings do not cap spend, and PITR does not establish a
restore procedure. Never remove the module/state or disable deletion
protection as a rollback shortcut. Reuse an existing deployment's ownership
and resource addresses; importing already-owned tables needs separate review.

Credential-free verification uses the repository's pinned Terraform 1.17.3
and AWS provider 6.75.0 from a verified offline filesystem mirror. Tests use
an aliased mock provider and `command = plan`; no real plan or apply is
intended. The validation-only fixture is not an example to provision.
Run these only in an approved offline environment:

```sh
terraform fmt -check -recursive
terraform init -backend=false -input=false
terraform test
terraform -chdir=tests/fixtures/validate init -backend=false -input=false
terraform -chdir=tests/fixtures/validate validate
```

These checks cannot establish cloud permissions, costs, billing,
resource existence, backup guarantees or application readiness.
