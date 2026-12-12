# Native C# Protobuf Trade interop

This is an opt-in Linux test of the official Centrifugal.Centrifuge 0.1.1
native .NET client against `cmd/nexvox --mode local`. It is separate from the
existing C# REST SDK and does not register a tool, ship packages, or run in
ordinary `go test ./...` without setup.

Use an installed, trusted .NET 10 SDK, Go, Bash, GNU coreutils and OpenSSL.
Bring the seven archives listed in [packages.sha](packages.sha) to one
caller-owned directory that other users cannot modify. The [official
Centrifuge release](https://github.com/centrifugal/centrifuge-csharp/releases/tag/v0.1.1)
publishes the first archive and its SHA-256. That release asset does not have
a NuGet author or repository signature. The following exact package links
identify the other six archives, pinned to the SHA-512 values in the
official NuGet catalog:

- [Google.Protobuf 3.25.1](https://api.nuget.org/v3/catalog0/data/2023.11.15.23.24.51/google.protobuf.3.25.1.json)
- [Microsoft.Extensions.DependencyInjection 6.0.0](https://api.nuget.org/v3/catalog0/data/2021.11.08.06.39.47/microsoft.extensions.dependencyinjection.6.0.0.json)
- [Microsoft.Extensions.DependencyInjection.Abstractions 6.0.0](https://api.nuget.org/v3/catalog0/data/2021.11.08.06.39.47/microsoft.extensions.dependencyinjection.abstractions.6.0.0.json)
- [Microsoft.Extensions.Logging.Abstractions 6.0.0](https://api.nuget.org/v3/catalog0/data/2021.11.08.06.31.41/microsoft.extensions.logging.abstractions.6.0.0.json)
- [Microsoft.JSInterop 6.0.0](https://api.nuget.org/v3/catalog0/data/2021.11.08.06.17.57/microsoft.jsinterop.6.0.0.json)
- [System.Runtime.CompilerServices.Unsafe 6.0.0](https://api.nuget.org/v3/catalog0/data/2021.11.08.06.35.52/system.runtime.compilerservices.unsafe.6.0.0.json)

The six may also be obtained from [Microsoft's public .NET package
feed](https://pkgs.dev.azure.com/dnceng/public/_packaging/dotnet-public/nuget/v3/index.json)
if the archive bytes match the pinned catalog. Use the exact basenames.
Declared licenses are MIT for the Centrifuge release and Microsoft
packages, and BSD-3-Clause for Google.Protobuf. This test does not select
a NexVox license or clear these dependencies for release.

```bash
bash tests/interop/csharp/verify.sh /absolute/path/to/dotnet /absolute/path/to/archives
```

The runner copies only the named, size- and digest-verified archives into
a private scratch feed, verifies the six NuGet signatures with normal
certificate checks, rejects signature or certificate warnings, and
restores from only that feed in locked mode. Signature verification alone
can use the system's normal trust paths and HTTPS proxy for revocation;
package restore and compilation use no online package source. The test
uses no package build targets, analyzers or browser assets. This is
functional compatibility evidence, not a live NuGet advisory audit.

Each run starts a fresh literal IPv4 loopback server with separate
synthetic manager and player credentials. It checks that the player
cannot create the Trade channel, the manager cannot publish, and native
client publish is denied. The subscribed official C# client must receive a
publication with matching message ID and marker body after an authorized REST
broadcast, with one connect attempt. There is no external endpoint
parameter, external broker or cloud service; the local broker is in-memory. The optional runner also starts a separate formal native TLS listener for
a WSS case. Both probes run with a fresh private home and temporary CA
environment, without changing the machine trust store. Each process checks
that its effective Linux machine-root view contains only its test root
and its user root store adds nothing. The negative probe uses an unrelated
CA, makes no REST call, holds no app credentials, and rejects the WSS
handshake before app admission. The positive probe uses the correct CA to
verify the HTTPS receipt and exact native Protobuf WSS publication.
These cases do not verify Unity, Unreal, WebGL, Windows, reconnect,
sustained load, or production compatibility.
