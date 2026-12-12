# One approved Valkey retained-topology diagnostic

One protected-main transition from the exact reviewed anchor triggers the approved experiment. Other pushes and reruns are ineligible. The job uses the existing exact negative diagnostic fixture at the locked NexVox source tree and three compiled upstream arms: v0.40.1, the direct parent of #691, and the exact #691 head (the verified two-file source delta, not a released Go archive). Published artifact pins come from [Go downloads](https://go.dev/dl/), [Valkey 9.2.2](https://valkey.io/download/releases/v9-2-2/), the [official change](https://github.com/centrifugal/centrifuge/commit/77cf8f9fe645f4431af42244f96d404590744167) and Go checksum verification. The actual squash integration is not tested.

Stage and compile first; none of those steps runs the test. Each arm then starts with a new private PID and network namespace, only loopback, no pre-existing listeners, no inherited sockets, scrubbed environment, and ordinary UID/GID before exec. The existing fixture owns all dynamic TCP listeners and uses its original TLS and certificate checks. This is not a static four-port ACL or a guarantee of filesystem/Unix socket isolation; the fixture uses TCP. Any missing qualification stops that arm before its workload and withholds remaining arms. Raw outputs are kept only in disposable runner scratch and omitted from the job evidence. The job reports each first outcome and preserves red exits.

This is a sharded Pub/Sub role change diagnostic, not ordinary Pub/Sub or ACL qualification, restart-as-fix, production activation, new dependency pinning, throughput, or proof of every 3004 cause. No AWS resources or credentials.

只允许经审核的主分支变更触发已批准的实验。每个试验组均使用全新命名空间和原有 TLS 测试；不运行外部目标，不把诊断结果当作正式启用、自动恢复或容量证明。
