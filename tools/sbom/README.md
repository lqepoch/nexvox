# NexVox Go module SBOM

The gate emits unmodified **CycloneDX JSON 1.6** from the official
[cyclonedx-gomod v1.12.0 release](https://github.com/CycloneDX/cyclonedx-gomod/releases/tag/v1.12.0)
(signed tag at `07257d5b9cbd2a3d4338a880c0ca50081e1ac445`,
[Go checksum record](https://sum.golang.org/lookup/github.com/!cyclone!d!x/cyclonedx-gomod@v1.12.0):
`h1:OuFUYNhnjpju7RNArOVPPchFPWNobGfhrHODDPKcgZs=`). Its module
uses [Apache-2.0](https://github.com/CycloneDX/cyclonedx-gomod/blob/v1.12.0/LICENSE).
This does not say anything about the license of NexVox or resolve dependency
license obligations.

Run from the NexVox module root with the repository's pinned Go version.
The setup commands may contact the public Go proxy and checksum database.
Use a temporary directory outside all Git checkouts. On Linux/macOS:

```sh
work="$(mktemp -d /tmp/nexvox-release-sbom.XXXXXX)"
export TMPDIR="$work"
GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
  GOPRIVATE= GONOPROXY= GONOSUMDB= GOINSECURE= GOFLAGS= GOWORK=off GOTOOLCHAIN=local \
  GOBIN="$work" go install -trimpath -buildvcs=false \
  github.com/CycloneDX/cyclonedx-gomod/cmd/cyclonedx-gomod@v1.12.0
GOWORK=off go list -mod=readonly -m all >/dev/null
GOWORK=off go list -mod=readonly -deps -test ./... >/dev/null
go build -o "$work/nexvox-sbom" ./tools/sbom
"$work/nexvox-sbom" -tool "$work/cyclonedx-gomod" >"$work/module.cdx.json"
"$work/nexvox-sbom" -tool "$work/cyclonedx-gomod" >"$work/module.second.cdx.json"
cmp "$work/module.cdx.json" "$work/module.second.cdx.json"
```

Run the module-cache setup on the commit being inventoried. If using a custom
`GOCACHE`, `GOPATH` or `GOMODCACHE`, use absolute locations. Only use the
output when the command exits successfully. No artifacts are uploaded. Record
the source commit, Go version and artifact digest separately in release evidence.

The gate takes **committed HEAD**, not uncommitted or untracked files. It runs in
a fresh Git-free archive, omits timestamps and serial numbers, refuses module
replacements, verifies the cached modules, and checks component names, versions,
counts and dependency edges against Go's selected module graph. Scope is the
whole source module with `-test`, using the vendoring reachability rules; only
reachable modules are components, not every entry in the selected build list.
The standard library is excluded. This is not a per-binary deployment SBOM, a
vulnerability scan, or a license audit. The tool's hash is part of the output,
so byte comparison uses the same pinned binary and platform.
