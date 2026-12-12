#!/bin/sh
set -eu
umask 077

# Verify the AWS distribution before loading code. Do not follow its floating
# latest version automatically or pass ambient credentials to either process.
# 加载代码前校验 AWS 分发包。不自动跟随 latest，也不向进程传递环境凭据。
: "${NEXVOX_DYNAMO_LOCAL_ARCHIVE:?Set the path to the pinned official DynamoDB Local 3.3.2 archive}"
case "$(uname -s):$(uname -m)" in Linux:x86_64) ;; *) echo 'Requires Linux x86_64' >&2; exit 1 ;; esac
test -f "$NEXVOX_DYNAMO_LOCAL_ARCHIVE"
here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
root=$(CDPATH='' cd -- "$here/../../.." && pwd)
go_bin=$(command -v go)
java_bin=$(command -v java)
go_cache=$(GOTOOLCHAIN=local "$go_bin" env GOCACHE)
mod_cache=$(GOTOOLCHAIN=local "$go_bin" env GOMODCACHE)
work=$(mktemp -d)
server_pid=
cleanup() {
  if [ -n "$server_pid" ]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
mkdir "$work/dist" "$work/home" "$work/tmp"
cp -- "$NEXVOX_DYNAMO_LOCAL_ARCHIVE" "$work/emulator.tar.gz"
printf '%s  %s\n' 7a94eb65f81aee270738751a4e5e3e6a7ad02a5d25194f55b83e08ec2ba6342b "$work/emulator.tar.gz" | sha256sum --strict --check
tar --no-same-owner --no-same-permissions -xzf "$work/emulator.tar.gz" -C "$work/dist"

(
  cd "$work"
  exec env -i PATH=/usr/bin:/bin HOME="$work/home" TMPDIR="$work/tmp" \
    "$java_bin" "-Djava.io.tmpdir=$work/tmp" "-Djava.library.path=$work/dist/DynamoDBLocal_lib" \
    -cp "$work/dist/DynamoDBLocal.jar:$work/dist/DynamoDBLocal_lib/*" "$here/Loopback.java"
) >"$work/server.log" 2>&1 &
server_pid=$!
local_port=
i=0
while [ "$i" -lt 200 ]; do
  local_port=$(sed -n 's/^NEXVOX_DYNAMO_LOCAL_PORT=\([0-9][0-9]*\)$/\1/p' "$work/server.log")
  if [ -n "$local_port" ]; then break; fi
  if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
  i=$((i + 1))
  sleep 0.1
done
case "$local_port" in
  ''|*[!0-9]*) cat "$work/server.log" >&2; echo 'No verified loopback listener' >&2; exit 1 ;;
esac
# An optional second official local fixture is digest-checked before loading
# only its server member. No external endpoint or executable override.
# 可选的第二个官方本地夹具须先校验，只提取服务器；不允许外部端点或可执行文件覆盖。
valkey_bin=
if [ -n "${NEXVOX_DYNAMO_VALKEY_ARCHIVE:-}" ]; then
  archive=$NEXVOX_DYNAMO_VALKEY_ARCHIVE
  case "$archive" in /*) ;; *) echo 'Valkey archive path must be absolute' >&2; exit 1 ;; esac
  if [ ! -f "$archive" ] || [ -L "$archive" ]; then
    echo 'Valkey archive must be a regular file' >&2; exit 1
  fi
  head -c 50331649 -- "$archive" >"$work/valkey.tar.gz"
  printf '%s  %s\n' b6c293fe97ca05fc189258ae5ebe8ff3efddfb68d4060305b2be024884ec7c73 "$work/valkey.tar.gz" | sha256sum --strict --check
  valkey_bin="$work/valkey-server"
  tar -xOzf "$work/valkey.tar.gz" valkey-9.2.2-jammy-x86_64/bin/valkey-server >"$valkey_bin"
  chmod 700 "$valkey_bin"
fi
cd "$root"
env -i PATH=/usr/bin:/bin HOME="$work/home" TMPDIR="$work/tmp" \
  GOCACHE="$go_cache" GOMODCACHE="$mod_cache" GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOWORK=off GOENV=off \
  NEXVOX_DYNAMO_LOCAL_TEST=1 NEXVOX_DYNAMO_LOCAL_PORT="$local_port" \
  "$go_bin" test -race -count=1 -timeout=45s -v ./tests/integration/dynamo/... ./internal/infrastructure/dynamo

env -i PATH=/usr/bin:/bin HOME="$work/home" TMPDIR="$work/tmp" \
  GOCACHE="$go_cache" GOMODCACHE="$mod_cache" GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOWORK=off GOENV=off \
  NEXVOX_DYNAMO_LOCAL_TEST=1 NEXVOX_DYNAMO_LOCAL_PORT="$local_port" \
  "$go_bin" test -mod=readonly -race -count=1 -timeout=25s -v ./internal/app/localchat -run '^TestDynamoDBLocalAuthorizedSendAcceptance$'

if [ -n "$valkey_bin" ]; then
  env -i PATH=/usr/bin:/bin HOME="$work/home" TMPDIR="$work/tmp" \
    GOCACHE="$go_cache" GOMODCACHE="$mod_cache" GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOWORK=off GOENV=off \
    NEXVOX_DYNAMO_LOCAL_TEST=1 NEXVOX_DYNAMO_LOCAL_PORT="$local_port" NEXVOX_DYNAMO_VALKEY_SERVER="$valkey_bin" \
    "$go_bin" test -mod=readonly -race -count=1 -timeout=30s -v ./tests/integration/broker -run '^TestDynamoDBLocalV2ToValkeyCrossNode$'
fi
