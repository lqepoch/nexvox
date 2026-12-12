# Standalone DynamoDB greenfield stack

This opt-in Terraform root composes three tables using the existing
`message-store` and `identity-store` modules. Use it only for a genuinely
new, independently authorized environment with no existing owner or
Terraform state for these table names. Existing deployments must retain
their current root, resource addresses and state; an import or state move
requires a separately approved, no-replacement migration. Never abandon or
delete state as a rollback shortcut.

An operator supplies the reviewed commercial AWS account and Region,
three distinct literal names, a writer tenant, explicit capacities and
independent identity PITR periods. There are no defaults for these values
and no credentials, alternate endpoints, roles, IAM grants or backend in
this root. One pinned provider with the approved `allowed_account_ids` and
Region is passed explicitly to both child aliases. The provider may need a
real identity API call to check its account; this is not a no-AWS-call
check for a live operator. The observed ARN guard checks results when
available, possibly after an AWS operation. Neither guard replaces account,
permissions, cost and trusted-runner review. The root separately validates the
common tuple before either child consumes it, so the three-way name and
commercial-account rules apply at the deployment input boundary. This
does not replace the child modules' reusable validations or establish
the behavior of live identity discovery.

State ownership, backup/restore, approved Terraform credentials,
runtime IAM, Cognito issuer/policy, role attestation and actual runtime
attachment are separate concerns. The stack does not start NexVox or
authenticate identity. Enabling any live `plan` or `apply` requires
separate authorization. The checked-in tests are plan-only with a mock of
the configured provider alias and fabricated ARNs; the workflow uses a
pinned local mirror and has no AWS network. The structural test audits the
actual Terraform JSON configuration, not a second example root.
