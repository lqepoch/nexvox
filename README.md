# NexVox

NexVox is a cross-engine game messaging service built with Go and the
upstream Centrifuge library. The current repository is a development
baseline with real local integration tests, not a production deployment.

## What you can verify locally

- A REST send reaches the local outbox and a real WebSocket. Separate
  transport tests cover both JSON and Protobuf.
  Authenticated replay preserves the original message ID. The memory adapter
  does not promise durability or exactly-once delivery.
- Two local hosts can use Valkey. Tests cover tenant isolation, explicit outage
  failures, and the return of cross-node delivery after a cold restart.
- TypeScript, C# and C++ REST clients build locally. The three clients have
  exercised the same NexVox Go host over loopback. Browser, Unity and Unreal
  runtime certification are separate checks.
- Two short, in-process 1,000-client runs reconciled every expected delivery
  with varying tail latency. The separate four-worker 1,000-client profile
  reconciled 8,000 deliveries. These results do not establish production
  capacity or a latency objective.

Run `make check` using the pinned Go version. Follow the
[local evidence and reproduction guide](docs/release/evidence-2026-12-11.md)
for optional Valkey and load tests, and [REST interop](tests/interop/rest/README.md)
for the cross-language proof.

DynamoDB and GameLift integration code in this repository has not been deployed
to an AWS account as part of this baseline. The [message-store Terraform
module](deploy/terraform/modules/message-store/README.md) provides a local,
starting point with mocked checks, not deployed infrastructure. The repository's
project-wide source license remains to be confirmed; upstream dependency
licenses do not license NexVox.

## Start here

- [Architecture](docs/architecture/system-overview.md)
- [Repository audit](docs/architecture/repository-audit.md)
- [ADR index](docs/adr/README.md)
- [Development](docs/development/workflow.md)
- [Local development demo](docs/development/local-demo.md)
- [Roadmap and workstreams](https://github.com/lqepoch/nexvox/issues/1)
