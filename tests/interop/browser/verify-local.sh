#!/usr/bin/env bash
set -euo pipefail
umask 077
if [[ $# != 3 || $1 != /* || $2 != /* || $3 != /* || ! -x $1 || ! -x $2 || ! -f $3 ]]; then
  printf '%s\n' 'Usage: verify-local.sh /absolute/go /absolute/node /absolute/tsc' >&2
  exit 2
fi
go=$1 node=$2 tsc=$3
root="$(cd -- "$(dirname -- "$0")/../../.." && pwd -P)"
cd "$root"
export GOENV=off GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOVCS='*:off'
export GOFLAGS=
unset HTTP_PROXY HTTPS_PROXY ALL_PROXY http_proxy https_proxy all_proxy NODE_OPTIONS
if [[ $("$go" env GOVERSION) != go1.27.5 || $("$node" --version) != v24.24.0 ||
      $("$node" "$tsc" --version) != 'Version 5.8.3' ]]; then
  printf '%s\n' 'Verified pinned Go, Node and TypeScript tools are required.' >&2
  exit 2
fi
work="$(mktemp -d)"
pid=
cleanup() {
  if [[ -n "$pid" ]]; then
    kill -TERM "$pid" 2>/dev/null || true
    wait "$pid" || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT
"$go" test -race -mod=readonly -count=1 ./tests/interop/browser
"$go" build -trimpath -mod=readonly -o "$work/nexvox-local" ./cmd/nexvox-local
"$go" build -trimpath -mod=readonly -o "$work/browser-fixture" ./tests/interop/browser
"$node" "$tsc" --project sdk/typescript/tsconfig.json --outDir "$work/sdk"
"$work/browser-fixture" --host "$work/nexvox-local" --module "$work/sdk/client.mjs" >"$work/origin" &
pid=$!
for _ in {1..100}; do
  [[ -s "$work/origin" ]] && break
  kill -0 "$pid" 2>/dev/null || break
  sleep 0.1
done
if [[ ! -s "$work/origin" ]]; then
  printf '%s\n' 'Owned loopback fixture readiness unavailable.' >&2
  exit 1
fi
"$node" tests/interop/browser/verify-node.mjs "$(cat "$work/origin")"
