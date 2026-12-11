#!/bin/sh
set -eu

# Build with the local SDK and no package feeds, in a temporary artifact tree.
# 使用本地 SDK 构建到临时目录，不访问包源。
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
dotnet_bin=${DOTNET:-dotnet}
export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 DOTNET_CLI_HOME="$work/home"
"$dotnet_bin" --version
"$dotnet_bin" restore "$root/tests/NexVox.Rest.Smoke.csproj" --configfile "$root/NuGet.Config" --artifacts-path "$work/out"
"$dotnet_bin" build "$root/tests/NexVox.Rest.Smoke.csproj" --no-restore -p:EnableSourceLink=false -c Release --artifacts-path "$work/out"
"$dotnet_bin" "$work/out/bin/NexVox.Rest.Smoke/release/NexVox.Rest.Smoke.dll"
