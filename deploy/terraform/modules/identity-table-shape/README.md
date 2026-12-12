# NexVox identity table shape contract

This provider-free Terraform module projects the required schema and expected
ARNs for the Cognito subject directory and protected-session authority. It
does not declare or discover AWS resources, configure a provider or backend,
generate IAM, attest identity or grant access. The input must come from an
independently reviewed deployment tuple; its syntax is not proof that the
account, Region or table exists or belongs to the workload. Separate approval
is required for provider initialization in a deploying caller, provisioning,
attachments, cost and any live check.

| Table output | String partition key | String sort key | Existing application rows |
| --- | --- | --- | --- |
| directory | pk | sk | `cognito-binding#<digest>` / `v1` |
| authority | pk | sk | `binding#<digest>` / `v1`, `session#<digest>` / `v1` |

Neither shape has any secondary index, stream or TTL. The application already
enforces expiry using nanosecond `valid_ns`; that is not a DynamoDB TTL field.
This contract does not supply data migration, backup policy, runtime readiness
or directory provisioning. The existing message table is an input only to
prevent name aliasing; its module, data and state are unchanged. Use the same
exact tuple in the independently approved Go workload and issuer preflight.

With the repo's verified Terraform 1.17.3 binary, a private scratch data
directory and no provider credentials, run from this module:

```sh
terraform fmt -check -recursive
terraform init -backend=false -input=false
terraform validate
terraform test
```

The tests only evaluate input and outputs. They have no provider, deployable
resource or account dependency, and perform plan-only checks. They neither
verify AWS permissions nor report that any AWS resource is ready.
