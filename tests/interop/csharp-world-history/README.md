# Pinned managed local World history tools

This opt-in test uses the repository-pinned Go toolchain and .NET SDK
10.0.405. In the test process environment, set
`NEXVOX_LOCAL_WORLD_DOTNET` to the absolute path of the verified .NET
executable, then run from the repository root:

```text
go test -mod=readonly -race -v ./tests/interop/csharp-world-history -run '^TestPinnedCSharpLocalWorldHistory$' -count=3 -timeout=85s
```

This test is **Linux-only**: it checks graceful shutdown of the actual
formal process via SIGINT, rather than substituting a forced termination.
The native Go test builds the probe with the repository's no-feed NuGet
configuration and private caches/artifacts, and builds the formal host
using a warmed Go module cache with downloads disabled. If you use custom
Go cache locations, set absolute `GOMODCACHE` and `GOCACHE` paths.
The test owns the fresh literal loopback listener and separate synthetic
publisher and viewer. Credentials reach the probe only over stdin.
The client checks exact accepted IDs/timestamps, the bounded count, stale
advance, local authority separation, wrong scope and pre-canceled mutation.

This is stock .NET REST interop, not Unity/Vivox engine, browser, or managed
service verification. No server address, cloud account, certificate override,
or existing client credentials are supplied to the probe.


The same owned fixture also verifies the opt-in correction projection: a
separate viewer and author, untouched nullable overlay, a full 4,096-byte
UTF-8 correction and exact latest replay, stale conflict, original history
unchanged, scope concealment, and pre-canceled writes that acquire no credential.
