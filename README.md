# NexVox

NexVox is a cross-engine game messaging service built with Go and the
upstream Centrifuge library. The current repository is a development
baseline with real local integration tests, not a production deployment.

## What you can verify locally

- The formal `cmd/nexvox --mode local` shares its implementation with the
  developer command. It serves only an owner-configured loopback fixture. Other
  runtime modes are unavailable, not silently redirected to local providers.
- The historical World endpoint preserves accepted-only, same-key replay.
  Explicit World and Trade direct paths have separate quotas, publish on the
  real broker, and do not promise durable storage or replay. Official pinned Go
  SDK clients exercise Trade over JSON and Protobuf. An opt-in Alliance delta
  changes fresh subscription admission only, not publishing or recovery.
- The guarded official DynamoDB Local suite exercises authorized REST writes
  and receipt reconciliation. It also exercises an opaque protected-session
  authority against isolated signed Cognito-format input and actual local REST
  admission; no managed Cognito, real accounts or production session mode is used.
- Independent real local Valkey tests cover two-host delivery and the planned
  cold handoff. The retained-instance issue remains open; these tests do not
  establish safe formal provider configuration or continuous service.
- TypeScript, C# and C++ REST clients build locally and have exercised the same
  Go host. Browser, Unity and Unreal certification are separate checks.
- Earlier synthetic-host tests reconciled up to 1,000 sockets. An independent
  formal World calibration uses 32 local SDK sockets on one fixture account.
  Neither establishes a production capacity tier or latency objective.

Run `make check` using the pinned Go version. Follow the
[local demo](docs/development/local-demo.md) and
[historical evidence and reproduction guide](docs/release/evidence-2026-12-11.md)
for optional test environments. DynamoDB and GameLift have not been deployed
to an AWS account as part of this baseline. The [message-store Terraform
module](deploy/terraform/modules/message-store/README.md) is validated with
local mocked checks, not deployed infrastructure. The repository's project-wide
source license remains to be confirmed; upstream dependencies do not license
NexVox.

## Start here

- [Architecture](docs/architecture/system-overview.md)
- [Repository audit](docs/architecture/repository-audit.md)
- [ADR index](docs/adr/README.md)
- [Development](docs/development/workflow.md)
- [Local development demo](docs/development/local-demo.md)
- [Run the protected service with local AWS Emulator](docs/development/protected-emulator.md)
- [Roadmap and workstreams](https://github.com/lqepoch/nexvox/issues/1)
