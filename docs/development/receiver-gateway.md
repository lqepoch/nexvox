# Reviewed receiver gateway

The Linux standalone EC2 process can be invoked with:

`nexvox --mode receiver-gateway <candidate.json> <approval.json> <signature> <server-cert.pem> <server-key.pem> <edge-client-ca.pem>`

The command is not a provisioning tool. It refuses missing or unverified startup
inputs before contacting a provider, cannot run with emulator endpoints, and
only owns a receiver gateway. The fixed root-managed deployment trust is the
same one used by `verify-deployment`. The detached approval's exact subject
and candidate schema are both `receiver-gateway-v1` and its profile is
`standalone`. Authentication covers the exact candidate bytes loaded once;
private keys are not part of the candidate and must be readable only by the
non-root process owner. The signed plan pins both the backend leaf and edge
client CA by lowercase SHA-256 over DER. Do not distribute private keys or
include them in source, signed payloads or diagnostics.

Candidate fields are defined by the versioned receiver gateway schema in
`internal/platform/preflight/gateway_startup.go`: explicit AWS account, region,
and role; the private listener, IPv4 edge peer subnets, WSS authority and exact
browser origin list; one tenant/world/channel; one Cognito issuer, client,
audience and required scopes; separate session authority and identity directory
tables; the reviewed standalone Valkey primary, IAM cache/user, private peer
networks and protected namespace. No message table or Streams role is accepted.
Time budgets are fixed for v1.

The independent operator must first authorize the EC2 role and regional
providers and deploy a customer-controlled edge that authenticates to the
backend over TLS 1.3 with a client certificate from the pinned CA. Direct
Host/Origin policy applies; forwarding headers are rejected, never used as
identity. A load balancer HTTPS target group alone is not this mutual TLS
contract. The process checks the approved workload's EC2 instance role via
regional STS before application assembly, contacts Cognito and the approved
broker, and observes route authority before serving. A private authenticated
`GET /healthz/ready` returns 204 while admission and the route's audience lease
remain current, otherwise 503. It does not attest ongoing broker IAM
reauthentication or failover. Verify health, monitored egress, least privilege,
rollback and real managed dependencies in separately approved staging.

The managed profile's session reconciliation starts a bounded pass after a
200 ms rest, attempts up to 32 distinct local principals, and allows at most
four concurrent scheduled authority reads. The pass budget is 500 ms; the
independent three-second session freshness lease is unchanged. This is a
limit for the scheduler, not all process-level requests or measured
capacity. An unavailable or overdue refresh cannot renew a lease. Local
expiry and the transport-dequeue guard remain separate: blocking new frame
writes after expiry does not recall frames already in flight or prove the
physical connection has closed.
