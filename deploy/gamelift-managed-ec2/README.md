# Offline Linux adjunct package

This is a runnable, local-only NexVox adjunct artifact for Managed EC2
deployment preparation. **It is not a GameLift Build payload.** Do not
upload it, set it as a fleet launch path, or use it in place of the game
server executable. The formal NexVox command supports only explicit local
mode here.

## Build and qualify

Use a Linux x86-64 host, Bash, Git, GNU tar/coreutils, gzip, Python 3 (standard
library only), independently verified Go 1.27.5, and the existing verified
module cache. Supply an existing, private output directory in the controlled
workspace and a full committed source ID. No credentials or external services
are needed.

```sh
deploy/gamelift-managed-ec2/package.sh \
  /workspace/nexvox FULL_COMMIT /workspace/go/bin/go \
  /workspace/prewarmed-module-cache /workspace/adjunct-output
```

Build inputs exclude uncommitted files. Module downloads and VCS fallback
are off, and the builder verifies the module cache. The archive stages only
`MANIFEST` and the formal `nexvox` ELF, pins target/ownership/modes/timestamps,
and reports binary and archive SHA-256. Repeating with the same inputs in a
different output directory must give the same archive digest. The tool will
not overwrite an existing archive.

Before staging, the tool reads only the two expected regular archive members
and checks their metadata and the extracted executable. It starts that exact
executable with an ephemeral, owner-only synthetic fixture on `127.0.0.1:0`.
It checks the literal loopback announcement and real readiness response,
then requires clean SIGTERM shutdown. Before the positive run it also
checks that an unsupported GameLift mode exits with status 2, emits no
readiness announcement, and does not use the supplied absent fixture. The
fixture, process output and build scratch files are removed. No sample
credential is packaged. Local readiness is not managed readiness.

## Held on purpose

A real GameLift server executable must own native SDK registration and
`InitSDK`/`ProcessReady` and use its actual launch path. An independent owner
must define how the chat service starts and drains. Networking, WSS, game
identity, provider endpoints, dedicated egress and managed health/termination
need separate qualification. Do not substitute a launch shell or assume
installation is per-host startup. No GameLift assets, infrastructure,
players, placement, credentials or cost implications are introduced here.
See the [Managed EC2 lifecycle guidance](https://docs.aws.amazon.com/gameliftservers/latest/developerguide/gamelift-sdk-server-api.html).

See the [fleet launch-path contract](https://docs.aws.amazon.com/gameliftservers/latest/apireference/API_ServerProcess.html) for the required game-server executable.
