# Local development binary reproducibility check

This is a same-environment check for the [synthetic development host](../../cmd/nexvox-local/README.md). It does not install or start the host, read any identity fixture, retain the binaries, sign/publish an artifact, or establish production, Windows, browser or engine runtime compatibility.

Use checksum-verified Go 1.27.5 and a trusted cache already populated from the committed `go.mod` / `go.sum` using normal Go checksum verification. From this checkout:

```bash
tools/repro-local-build/verify.sh "$PWD" /absolute/go/bin/go /absolute/prewarmed-module-cache
```

The script resolves HEAD once, disables Git replacement objects, and exports only that exact commit independently into two private temporary trees. Uncommitted source is excluded even if the checkout is dirty. Each build has its own HOME, Go build cache, GOPATH, and temporary directory. Toolchain and verified module-cache bytes are the shared inputs. The script clears shell/Go configuration, disables dependency retrieval, verifies cached modules, and builds with `-trimpath -mod=readonly -buildvcs=false`, fixed Linux/amd64, GOAMD64=v1 and CGO disabled. A missing cache or nonmatching toolchain fails closed. It checks both SHA-256 and byte equality and reports commit, toolchain, target, and digest; all temporary build output is removed. It does not change sandbox protections.

The reported digest is evidence for the named source and these exact inputs, not a universal digest or an assertion about another environment's distribution dependencies.

Observed on 2026-12-11: both cold-cache builds of commit
`43c25b7c39e86907138b5b7b711bb1833ca41ee9f780791f6dbef2a2a521b9d6` on Linux/x86-64
using Go 1.27.5 produced SHA-256
`a4d6625d6a711c0e17defe8616100d9cf3b3dbff35dfdc67456d26b8ae53d8e2` and
compared byte-identical. Both module checks passed. A synthetic wrong-toolchain
test returned exit 2 before building.

## Bind the binary inventory to the reproducible build

Capture both successful checks from the same committed checkout, then compare
their metadata before relying on the component list:

```sh
set -eu
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
commit="$(git rev-parse --verify 'HEAD^{commit}')"
tools/repro-local-build/verify.sh "$PWD" "$verified_go" "$prewarmed_modules" >"$work/repro"
tools/binary-inventory/inventory.sh "$PWD" "$verified_go" "$prewarmed_modules" >"$work/inventory"
tools/repro-local-build/bind-evidence.sh "$commit" "$work/repro" "$work/inventory"
```

The binder accepts only the two approved output formats for this Go and target
pin. It rejects malformed, duplicated or mismatched metadata before emitting
either complete report. It uses no network, does not run either input, and
does not authenticate reports made by an untrusted producer. This binds the
Go inventory to the same reproducible local binary; it does not grant a
license, sign a release, or verify third-party notices or a production SBOM.

Run the pure synthetic parser fixtures with
`tools/repro-local-build/bind-evidence-test.sh`.
