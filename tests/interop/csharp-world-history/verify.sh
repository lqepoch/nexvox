#!/bin/sh
set -eu
umask 077

# Restore only framework references with an empty feed list.
# 仅使用空包源列表恢复框架引用。
repo=$(CDPATH= cd -- "$(dirname -- "$0")/../../.." && pwd)
dotnet=${1:?Provide the absolute verified .NET 10.0.405 executable}
go_bin=$(command -v go)
test "$("$dotnet" --version)" = 10.0.405
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/home"
export DOTNET_CLI_HOME="$work/home" DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
project="$repo/tests/interop/csharp-world-history/probe/NexVox.LocalWorldProbe.csproj"
"$dotnet" restore "$project" --configfile "$repo/sdk/csharp/NuGet.Config" --artifacts-path "$work/out"
"$dotnet" build "$project" --no-restore -p:EnableSourceLink=false -c Release --artifacts-path "$work/out"
cd "$repo"
NEXVOX_LOCAL_WORLD_DOTNET="$dotnet" NEXVOX_LOCAL_WORLD_ASSEMBLY="$work/out/bin/NexVox.LocalWorldProbe/release/NexVox.LocalWorldProbe.dll"   "$go_bin" test -mod=readonly -race -v ./tests/interop/csharp-world-history -run '^TestPinnedCSharpLocalWorldHistory$' -count=3 -timeout=85s
