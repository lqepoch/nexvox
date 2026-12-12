# Pinned managed local World history tools

Run against the actual formal local Go runtime on Linux:

```sh
sh tests/interop/csharp-world-history/verify.sh /absolute/path/to/verified/dotnet
```

Use .NET SDK 10.0.405 and the repository-pinned Go toolchain with a warmed
module cache. Restore uses no feeds or NuGet packages. The Go test owns the
formal binary, fresh literal loopback listener, and separate synthetic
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
