# NexVox local binary module inventory

On Linux, use Bash, Git, GNU coreutils, tar, jq, the separately verified
Go 1.27.5 toolchain, and a trusted prewarmed module cache:

```sh
tools/binary-inventory/inventory.sh /absolute/nexvox \
  /absolute/go/bin/go /absolute/prewarmed-module-cache
```

The helper exports committed HEAD, verifies the cached modules, and builds
only `./cmd/nexvox-local` with `-trimpath -mod=readonly -buildvcs=false`,
`GOOS=linux GOARCH=amd64 GOAMD64=v1 CGO_ENABLED=0`. It ignores uncommitted
files, disables module fetches and external VCS operations, and removes
its temporary binary and metadata on exit. It never launches NexVox.
Use only successful output. This helper only builds and inspects trusted
project source and does not consume arbitrary external binaries.

The commit, target, Go version, and binary SHA-256 precede sorted Go module
path/version rows from [embedded BuildInfo](https://pkg.go.dev/runtime/debug#BuildInfo),
extracted with [`go version -m -json`](https://pkg.go.dev/cmd/go#hdr-Print_Go_version).
This is a per-binary text inventory, not a CycloneDX document. It omits
raw settings, module hashes, and local filesystem paths. The NexVox main
module is identified by the source commit; the standard library is tracked
by the toolchain version, not listed as a third-party dependency.

The separate [source module CycloneDX inventory](../sbom/README.md) covers the
whole source module with tests enabled. Its extra modules can come from
other packages/tools as well as from tests; absence from the local binary
does not by itself prove a module is only used by tests. Neither inventory
asserts runtime use of every reported module, function-level linker
reachability, external services, bundled resources, dependencies of a
different build, vulnerability status, or license clearance. No binary
or inventory is signed, distributed, or uploaded by this helper.

## Measured comparison

On commit `92951dad0242fe8a3c3db6f67fb5440ca839c302e26db8b06439721fc573b297`,
the local binary contained **17** third-party module coordinates. The
whole-module CycloneDX test-scope inventory contained **37**: all 17
binary components and 20 others, including the GameLift and DynamoDB SDKs.
The binary digest was
`a4d6625d6a711c0e17defe8616100d9cf3b3dbff35dfdc67456d26b8ae53d8e2`.

For comparison only, the verified
[cyclonedx-gomod v1.12.0](https://github.com/CycloneDX/cyclonedx-gomod/releases/tag/v1.12.0)
CLI's `bin` mode emitted CycloneDX JSON 1.6 twice with byte-identical output,
whose 17 sorted component coordinates exactly matched Go's metadata:

```sh
cyclonedx-gomod bin -version 0.0.0-local -json -notimestamp -noserial \
  -short-purls -output-version 1.6 /path/to/disposable/nexvox-local
```

The version shown is only a local comparison label, not a release version.
The CLI reads the same Go metadata, so agreement confirms output mapping,
not an independent audit of what the linker included. The inventory script
does not need CycloneDX to run.
