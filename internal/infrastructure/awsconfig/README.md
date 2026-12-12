# Standalone EC2 DynamoDB configuration (unmounted)

This constructor is not a deployment entrypoint, readiness probe, IAM attestation or provisioning tool. It supports the commercial AWS partition and standalone EC2 instance profiles only. The caller must provide a separately reviewed deployment approval and exact target tuple (Region, account, role name and separate authority/message table names); no source for turning a proposed runtime file into an approval is included. This does not enable hosted AWS, ECS, GameLift, private VPC-endpoint aliases or additional partitions.

The pinned AWS Go v2 config loader supplies the official default provider chain. The constructor does not retrieve credentials. It accepts only the official SDK provider chain describing direct EC2 IMDS and does not authorize the resulting AWS identity. Shared profile files are disabled; an ambient static/session/alternate provider that wins selection is rejected, not silently replaced by IMDS. SDK settings can still be inspected by the official loader. A future trusted deployment owner must control SDK-related environment and platform CA/DNS trust before use. There is no user-supplied proxy, endpoint override, provider retry/failover, private-root or alternate provider option. The credential transport and DynamoDB service transport are separate: the former only allows the intended IPv4 IMDS token and role credential routes with an IMDSv2 token on GET; the latter only allows HTTPS to the exact standard regional endpoint with system TLS validation, no proxy, redirects, suffix fallback, dual-stack, FIPS, account endpoint routing or discovery. These are application transport checks, not an account/network egress policy.

Before mounting, the operator must prove the workload attachment/account and actual role, resource ownership and scoped table privileges using separately authorized evidence, control environment and IMDSv2 on the owned host, and verify usable scoped readiness with deadlines. The account and role declarations do not replace IAM or an identity check; port/TLS and route checks do not prove destination ownership by themselves. The message adapter retains its preexisting default repository behavior; no write-profile cutover, dispatch, history or production activation is implied. Rollback is to leave the constructor unmounted, not to activate a local/fake provider.

Tests construct through the pinned real config loader in a clean subprocess with synthetic inputs only; no Retrieve or service call. They independently exercise exact SDK client options and the final no-dial route policy through an in-process transport test double. They do not prove an AWS connection or instance-profile authorization.

## Optional same-region Cognito directory

`NewDynamoDirectory` is a separate, unmounted capability. One preflight
approval seals the workload, exact Cognito issuer and tenant, a third literal
directory table distinct from both existing tables, and a lookup budget within
both the deployment authority budget and the resolver's 3-second cap. Only the
selected canonical commercial Cognito issuer in the same Region is accepted.
The verified policy and directory resolver can be retrieved together without
exposing a mutable policy slice or the SDK client. The three adapters share the
same guarded client and endpoint; the existing two-table constructor is
unchanged. Neither constructor loads JWKS, issues a session, or enables a
provider. Trusted approval ingestion, exact role/table attestation and
independent directory provisioning remain deployment gates.
