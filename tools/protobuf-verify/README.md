# Check committed NexVox Go protobuf bindings offline

Run on Linux x86-64 with Bash, Git, tar, unzip, jq and GNU coreutils. Supply
tools you have already obtained and verified through their official sources:

```sh
tools/protobuf-verify/verify.sh /absolute/nexvox /absolute/go/bin/go \
  /absolute/protoc-37.0-linux-x86_64.zip /absolute/protoc-gen-go /absolute/protoc-gen-go-grpc
```

Use the same arguments with `tools/protobuf-verify/test.sh` for the positive
and negative checks. Tests make commits only in a disposable synthetic repo.

- [Go 1.27.5](https://go.dev/dl/): use the official distribution and verify
  its OS/architecture archive checksum before installing it.
- [protoc 37.0 Linux x86-64 release asset](https://github.com/protocolbuffers/protobuf/releases/tag/v37.0):
  the verifier checks the GitHub-published SHA-256
  `afa8f4004b4c8f446c03359258f6819d57bf061e6a92d5d52b42949a28c6ba88`
  before extracting the executable and standard imports.
- [protoc-gen-go v1.36.12](https://sum.golang.org/lookup/google.golang.org/protobuf@v1.36.12):
  `h1:pJOKDDOyeXErUroCihFAd5LQuwXBSpVnKGrj5o/fwxc=`.
- [protoc-gen-go-grpc v1.6.2](https://sum.golang.org/lookup/google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2):
  `h1:rgSNvqscFZ1JgV/4wH5GOsZFSFkR2Eua9As3KIr2LlM=`.

Supply plugins previously built with Go 1.27.5 from those exact official
modules using the public Go checksum database. The embedded build identity
check detects a wrong module, checksum, replacement, or Go version, but does
not authenticate an arbitrary binary. Supply only trusted local binaries.

The verifier reads committed HEAD, archives exactly one schema and two Go
bindings, requires mode 100644, and checks that the archive bytes match the
Git blobs. It then executes only the pinned generators and compares the
generated source bytes. It ignores untracked and uncommitted content and
never runs a script from the archived tree. Output contains a generic
result and, on success, the commit; it does not print source diffs.
No download, upload, sudo, workflow installation, or runtime validation is
performed. To enforce network isolation, run the verifier using an external
network-disabled sandbox; the verifier does not configure one.
