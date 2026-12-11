# Direct dependency license evidence

Snapshot: NexVox main `fa354bbd33be4ea496a0584a683b2161d1056dd96bcfb3c056a88df168aa2bbc` (2026-12-11). This records upstream notices, not an approval to release a binary or a license for NexVox. Version choices are from this snapshot's [Go module](../../go.mod), [SDK CI](../../.github/workflows/sdk-checks.yml), [Terraform CI](../../.github/workflows/terraform-message-store.yml), and checked-in build/fixture instructions.

## Go source dependencies

These are all direct module requirements at the snapshot. The SPDX identifiers describe the pinned module notices observed in the Go module cache; linked notices are upstream. The source-use distinction is not a complete linked dependency classification.

| Module and version | Declared license and evidence | Direct source use |
| --- | --- | --- |
| `amazon-gamelift-servers-go-server-sdk/v5` 5.6.1 | Apache-2.0 ([tagged LICENSE](https://github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/blob/v5.6.1/LICENSE)) | GameLift lifecycle adapter. |
| `aws-sdk-go-v2/service/dynamodb` 1.75.1 | Apache-2.0 ([tagged LICENSE.txt](https://github.com/aws/aws-sdk-go-v2/blob/service/dynamodb/v1.75.1/LICENSE.txt); also in the DynamoDB module archive) | DynamoDB adapter; distinct from the local emulator. |
| `centrifugal/centrifuge` 0.40.1 | MIT ([tagged LICENSE](https://github.com/centrifugal/centrifuge/blob/v0.40.1/LICENSE)) | Realtime server and app composition. |
| `centrifugal/centrifuge-go` 0.13.0 | MIT ([tagged LICENSE](https://github.com/centrifugal/centrifuge-go/blob/v0.13.0/LICENSE)) | First-party load tool. |
| `centrifugal/protocol` 0.23.1 | MIT ([tagged LICENSE](https://github.com/centrifugal/protocol/blob/v0.23.1/LICENSE)) | Direct imports in wire and load tests; runtime transitive use still requires artifact inspection. |
| `go-jose/go-jose/v4` 4.1.9 | Apache-2.0 ([tagged LICENSE](https://github.com/go-jose/go-jose/blob/v4.1.9/LICENSE)) | Identity/JWKS verification. |
| `gorilla/websocket` 1.5.3 | BSD-2-Clause ([tagged LICENSE](https://github.com/gorilla/websocket/blob/v1.5.3/LICENSE)) | Direct imports in WebSocket tests and local interop fixture host; check linked/transitive use separately. |
| `google.golang.org/grpc` 1.86.0 | Apache-2.0 ([tagged LICENSE](https://github.com/grpc/grpc-go/blob/v1.86.0/LICENSE)) | Generated bindings and gRPC transport. |
| `google.golang.org/protobuf` 1.36.12 | BSD-3-Clause ([tagged LICENSE](https://github.com/protocolbuffers/protobuf-go/blob/v1.36.12/LICENSE)) | Generated protocol runtime and verification. |

## SDK build, runtime and local evidence

| Component and snapshot pin or requirement | Upstream notice and use |
| --- | --- |
| Go 1.27.5 | BSD-3-Clause ([tagged LICENSE](https://github.com/golang/go/blob/go1.27.5/LICENSE)) for the build and test toolchain. Review the compiler/runtime linked into each published binary separately. |
| protoc 37.0; `protoc-gen-go` 1.36.12; `protoc-gen-go-grpc` 1.6.2 | BSD-3-Clause for [protoc](https://github.com/protocolbuffers/protobuf/blob/v37.0/LICENSE) and [protoc-gen-go](https://github.com/protocolbuffers/protobuf-go/blob/v1.36.12/LICENSE), Apache-2.0 for [protoc-gen-go-grpc](https://github.com/grpc/grpc-go/blob/cmd/protoc-gen-go-grpc/v1.6.2/LICENSE). These are generators, not added runtime dependencies; inspect checked-in generated files and the source notices used for release. |
| TypeScript 5.8.3 and Node.js 24.24.0 | TypeScript compiler Apache-2.0 ([tagged LICENSE.txt](https://github.com/microsoft/TypeScript/blob/v5.8.3/LICENSE.txt)); Node's own code MIT, with additional bundled notices ([tagged LICENSE](https://github.com/nodejs/node/blob/v24.24.0/LICENSE)). Node runs build/interop checks; the browser-facing source uses Fetch rather than shipping the Node runtime. |
| .NET SDK 10.0.405 | MIT in the exact [official SDK archive](https://builds.dotnet.microsoft.com/dotnet/Sdk/10.0.405/dotnet-sdk-10.0.405-linux-x64.tar.gz) `LICENSE.txt`, plus its bundled notices. The C# client uses framework APIs; the local interop host uses a framework test fixture. Inspect the host dependency and framework distribution separately if shipping any binary or self-contained app. |
| nlohmann/json 3.12.0 and libcurl ≥7.85 | nlohmann/json MIT ([tagged LICENSE.MIT](https://github.com/nlohmann/json/blob/v3.12.0/LICENSE.MIT)). libcurl upstream identifier `curl` ([upstream licensing page](https://curl.se/docs/copyright.html)); no exact libcurl binary, TLS backend, or system packaging notice is pinned by the SDK. Record actual versions, link mode and notices for each C++ build. |
| CycloneDX Go module CLI 1.12.0 and govulncheck 1.11.0 | Apache-2.0 ([CycloneDX tagged LICENSE](https://github.com/CycloneDX/cyclonedx-gomod/blob/v1.12.0/LICENSE)) and BSD-3-Clause ([Go vulnerability tool tagged LICENSE](https://github.com/golang/vuln/blob/v1.11.0/LICENSE)); local/build checks, not SDK runtime. |
| Terraform 1.17.3; AWS provider 6.75.0 | BUSL-1.1 ([Terraform tagged LICENSE](https://github.com/hashicorp/terraform/blob/v1.17.3/LICENSE)) and MPL-2.0 ([provider tagged LICENSE](https://github.com/hashicorp/terraform-provider-aws/blob/v6.75.0/LICENSE)); infrastructure checks, not a core server or SDK dependency. Record separate notices if either tool is included in a release. |
| Valkey 9.2.2 | BSD-3-Clause ([tagged COPYING](https://github.com/valkey-io/valkey/blob/9.2.2/COPYING)); optional broker service and local integration fixture. Test evidence does not establish the license inventory of a production Valkey distribution. |
| Amazon DynamoDB Local 3.3.2 | AWS-specific *Amazon DynamoDB Local License Agreement*, plus `THIRD-PARTY-LICENSES.txt` in the pinned [official AWS download referenced in the fixture instructions](../../tests/integration/dynamo/README.md). The notice states eligibility and use/distribution restrictions. This is not the Go SDK's Apache-2.0 notice; review fixture use and distribution separately before a release. |

Cognito and HTTPS test credentials, keys and certificates are locally generated synthetic fixtures, not hosted accounts, AWS credentials, or shipped TLS keys. The table neither inventories OS/platform packages, TLS and crypto libraries/roots shipped inside a chosen artifact, nor certifies browser, Unity or Unreal tooling.

## Release gates still open

- Owner selection and confirmation of the **NexVox project license** remain open; upstream notices do not supply one.
- Generate and reconcile an artifact-specific SBOM for each target/link mode, then verify exact versions, transitive licenses, optional components, embedded/bundled materials, and notices against each actual release artifact. The [repository SBOM tool](../../tools/sbom/README.md) supplies module reachability evidence with test scope, not this release audit.
- Retain the exact upstream license/notice sets alongside version and provenance records, including any upstream `NOTICE` or bundled notices applicable to distributed artifacts. A package's top-level notice here is not an audit of all bundled files or a permission decision.
