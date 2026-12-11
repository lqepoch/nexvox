# NexVox message/outbox DynamoDB table

This reusable module declares one **single-region** DynamoDB table for the existing Go write-side repository. It is not a migration, live plan, deployment, or instruction to provision a test account. The caller supplies the explicit target region, an aliased AWS provider for the intended account and region via `aws.message_store`, the literal table name, one canonical writer tenant, and both on-demand throughput ceilings. Use a reviewed provider lock in the consuming root. The module does not configure credentials, roles, a backend, replication, or live endpoints.

## Schema and retention

| Partition key (`pk`, string) | Sort key (`sk`, string) | Purpose |
|---|---|---|
| `TENANT#<tenant>#SEND#<hash>` | `RECEIPT` | Strongly consistent idempotent receipt lookup |
| `TENANT#<tenant>#MESSAGE#<message id>` | `MESSAGE` | Accepted durable envelope |
| `TENANT#<tenant>#MESSAGE#<message id>` | `OUTBOX` | Pending write-side outbox record |

The Go adapter issues three conditional puts in one transaction and a strongly consistent receipt `GetItem` when acceptance is ambiguous. Non-key attributes belong to the application; the module defines no GSI, Streams, or TTL. In particular, the adapter does **not** write a numerical expiry timestamp or define receipt/outbox retention. Enabling asynchronous TTL now could undermine idempotency or discard a pending handoff. Expiry and replay need explicit contracts first. See [DynamoDB TTL](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html).

At-rest encryption uses the DynamoDB AWS-owned key by default; an optional existing, same-region customer-managed KMS key can be selected without creating a key or policy. The caller owns approved KMS grants and key lifecycle. Fixed 35-day PITR supports the repo's backup/restore ADR; it is not a substitute for a restore rehearsal or an RPO/RTO claim. See [encryption at rest](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/EncryptionAtRest.html) and [PITR](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/PointInTimeRecovery.html).

Terraform `prevent_destroy` and DynamoDB deletion protection are both enabled with no disable switch. Terraform's guard only applies while the resource declaration remains in configuration. Do not remove its module/state or plan a name/region replacement as a cleanup shortcut; the table is intentionally retained. A migration, backup/restore and eventual disposal require separate review. On-demand ceilings limit configured throughput, not total spending; PITR, storage, KMS and bursts are not controlled by an absolute budget.

## Writer policy and outputs

The module outputs the table name, region, ARN and an **unattached** IAM JSON policy for the selected tenant. It allows `GetItem` only for the tenant's receipt prefix and `PutItem` only for that tenant's receipt/message prefixes within `TransactWriteItems`. Both statements require the DynamoDB partition key context and bind to the exact table ARN. There is no `Scan`, `Query`, update, delete, KMS wildcard or resource administration grant. DynamoDB maps transactions to underlying item actions; it does not require a separate bare `dynamodb:TransactWriteItems` grant. See [transaction IAM conditions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html) and [fine-grained item access](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html).

IAM enforces tenant-key and transaction boundaries, **not** the repository's conditions or idempotency logic. Attach only to the trusted write-side service role after review; it is not appropriate for clients or a future query/claim/replay worker. Other attached IAM policies may grant additional permissions. A multi-tenant role, deployment IAM, or real IAM evaluation is separate work.

## Credential-free checks

From this module directory, use an approved provider installation (a checksum-verified filesystem mirror also works). No command below deploys AWS resources. The tests use an aliased mock provider, fabricated ARN and plan-only runs.

```sh
terraform fmt -check -recursive
terraform init -backend=false -input=false
terraform test
terraform -chdir=tests/fixtures/validate init -backend=false -input=false
terraform -chdir=tests/fixtures/validate validate
```

The fixture exists only to validate aliased provider injection; do not plan or apply it. A local provider schema and mocked assertions do not prove AWS quotas, IAM evaluation, encryption permissions, AWS billing, or backup recovery. No live account, AWS credentials, real provider plan, resources or deployment are used by this verification.

## Verification recorded for this module

HashiCorp Terraform 1.17.3 and the AWS provider 6.75.0 linux/amd64 archives matched the official SHA-256 manifests. Recursive formatting, offline provider installation, and provider-free evaluation of the exact policy HCL with a fixed fixture ARN passed, including malformed-tenant rejection. The [pinned AWS provider schema documentation](https://github.com/hashicorp/terraform-provider-aws/blob/v6.75.0/website/docs/r/dynamodb_table.html.markdown) was checked for the table and nested blocks.

The full fixture validation and mocked suite could not start the official plugin on the test host: its Linux Unix-domain socket handshake was prohibited by the sandbox. Neither check is marked passed. Run the checked-in commands on a host that permits provider-process IPC; no AWS access is needed for either.
