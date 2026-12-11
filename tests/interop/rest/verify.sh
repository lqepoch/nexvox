#!/bin/sh
set -eu
umask 077

# This proof requires the real SDKs and Go app. Credentials only transit a private fixture file.
# 此验证要求真实 SDK 和 Go 应用；凭据仅通过私有测试文件传递。
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
root=$(CDPATH= cd -- "$here/../../.." && pwd)
work=$(mktemp -d)
host_pid=
ts_pid=
cs_pid=
cpp_pid=
cleanup() {
  for pid in "$host_pid" "$ts_pid" "$cs_pid" "$cpp_pid"; do
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$work"
}
trap cleanup EXIT
go_bin=${GO:-go}
node_bin=${NODE:-node}
dotnet_bin=${DOTNET:-dotnet}
cxx=${CXX:-c++}
: "${NLOHMANN_INCLUDE:?Set the include root for verified nlohmann/json 3.12.0}"
export DOTNET_CLI_HOME="$work/dotnet-home" DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1

cd "$root"
"$go_bin" version
"$go_bin" build -o "$work/host" ./tests/interop/rest/host
"$node_bin" --version
if [ -n "${TSC_JS:-}" ]; then
  "$node_bin" "$TSC_JS" --version
  "$node_bin" "$TSC_JS" --project sdk/typescript/tsconfig.json --outDir "$work/ts"
else
  tsc --project sdk/typescript/tsconfig.json --outDir "$work/ts"
fi
"$dotnet_bin" --version
"$dotnet_bin" restore "$here/csharp/NexVox.Rest.Interop.csproj" --configfile sdk/csharp/NuGet.Config --artifacts-path "$work/csharp"
"$dotnet_bin" build "$here/csharp/NexVox.Rest.Interop.csproj" --no-restore -p:EnableSourceLink=false -c Release --artifacts-path "$work/csharp"
printf '%s  %s\n' aaf127c04cb31c406e5b04a63f1ae89369fccde6d8fa7cdda1ed4f32dfc5de63 "$NLOHMANN_INCLUDE/nlohmann/json.hpp" | sha256sum --check
pkg-config --atleast-version=7.85.0 libcurl
pkg-config --modversion libcurl
"$cxx" --version | head -1
# shellcheck disable=SC2046
"$cxx" -std=c++20 -Wall -Wextra -Wpedantic -Werror -O2 -Isdk/cpp/include \
  -isystem "$NLOHMANN_INCLUDE" $(pkg-config --cflags libcurl) \
  sdk/cpp/src/rest_client.cpp "$here/cpp/main.cpp" $(pkg-config --libs libcurl) -o "$work/cpp-client"

mkfifo "$work/control"
exec 3<> "$work/control"
timeout 35 "$work/host" "$work/inputs" < "$work/control" > "$work/host.log" 2>&1 &
host_pid=$!
i=0
while [ ! -f "$work/inputs" ]; do
  if ! kill -0 "$host_pid" 2>/dev/null; then cat "$work/host.log" >&2; exit 1; fi
  i=$((i + 1))
  [ "$i" -lt 100 ]
  sleep 0.05
done

# All clients concurrently use the same canonical mutation and same key.
# 所有客户端并发提交同一个规范化写入请求及同一个幂等键。
timeout 10 "$node_bin" "$here/typescript.mjs" "$work/ts/client.mjs" "$work/inputs" > "$work/typescript.id" &
ts_pid=$!
timeout 10 "$dotnet_bin" "$work/csharp/bin/NexVox.Rest.Interop/release/NexVox.Rest.Interop.dll" "$work/inputs" > "$work/csharp.id" &
cs_pid=$!
timeout 10 "$work/cpp-client" "$work/inputs" > "$work/cpp.id" &
cpp_pid=$!
wait "$ts_pid"; ts_pid=
wait "$cs_pid"; cs_pid=
wait "$cpp_pid"; cpp_pid=

same_id=$(cat "$work/typescript.id")
if [ -z "$same_id" ] || ! cmp -s "$work/typescript.id" "$work/csharp.id" || ! cmp -s "$work/typescript.id" "$work/cpp.id"; then
  printf '%s\n' 'Clients did not agree on a stable replay ID.' >&2
  exit 1
fi
printf 'verify %s\n' "$same_id" >&3
if ! wait "$host_pid"; then cat "$work/host.log" >&2; exit 1; fi
host_pid=
cat "$work/host.log"
printf '%s\n' 'Node Fetch (TypeScript), .NET HttpClient (C#), and native libcurl (C++) agreed on replay, bounded history pagination, and safe public errors against the actual Go host.'
