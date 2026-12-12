#!/usr/bin/env bash
set -euo pipefail
umask 077

die() { printf '%s\n' "$*" >&2; exit 1; }
[[ "$(uname -s)" == Linux && $# -eq 2 ]] ||
	die "Usage (Linux): bash tests/interop/csharp/verify.sh /absolute/path/to/dotnet /absolute/path/to/verified-archives"
dotnet=$1
archives=$2
go_bin=$(command -v go)
[[ "$go_bin" == /* && -x "$go_bin" ]] || die "Expected a trusted Go executable on PATH"
go_modcache=${GOMODCACHE:-"${GOPATH:-"$HOME/go"}/pkg/mod"}
go_build_cache=${GOCACHE:-"${XDG_CACHE_HOME:-"$HOME/.cache"}/go-build"}
[[ "$go_modcache" == /* && "$go_build_cache" == /* ]] || die "Go cache paths must be absolute"
export PATH=/usr/bin:/bin
[[ "$dotnet" == /* && -f "$dotnet" && -x "$dotnet" && "$archives" == /* && -d "$archives" && ! -L "$archives" ]] ||
	die "Expected an explicit .NET executable and local archive directory"
# Never search accounts, package feeds or the caller's global NuGet cache.
# 不搜索账户、包源或调用者的全局 NuGet 缓存。
[[ "$(stat -c %u "$archives")" == "$(id -u)" ]] || die "Archive directory must be owned by the caller"
perm=$(stat -c %a "$archives")
(( (8#$perm & 8#22) == 0 )) || die "Archive directory must not be writable by others"
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
repo=$(cd "$here/../../.." && pwd -P)
work=$(mktemp -d /tmp/nexvox-csharp-interop.XXXXXX)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/feed" "$work/project" "$work/home" "$work/home/run" "$work/home/config" "$work/home/data" "$work/home/cache"
declare -A expected=(
	[Centrifugal.Centrifuge.0.1.1.nupkg]=sha256-hex
	[google.protobuf.3.25.1.nupkg]=sha512-base64
	[microsoft.extensions.dependencyinjection.6.0.0.nupkg]=sha512-base64
	[microsoft.extensions.dependencyinjection.abstractions.6.0.0.nupkg]=sha512-base64
	[microsoft.extensions.logging.abstractions.6.0.0.nupkg]=sha512-base64
	[microsoft.jsinterop.6.0.0.nupkg]=sha512-base64
	[system.runtime.compilerservices.unsafe.6.0.0.nupkg]=sha512-base64
)
signed=()
total=0
while IFS=$'\t' read -r name size mode digest origin extra; do
	[[ "$name" == \#* ]] && continue
	[[ "$name" =~ ^[A-Za-z0-9._-]+\.nupkg$ && ${expected[$name]:-} == "$mode" && -z "$extra" &&
		"$size" =~ ^[1-9][0-9]{0,6}$ && -n "$origin" ]] || die "Invalid package manifest row"
	[[ -f "$archives/$name" && ! -L "$archives/$name" ]] || die "Missing regular package archive: $name"
	timeout 8s head -c "$((size + 1))" -- "$archives/$name" > "$work/feed/$name"
	[[ "$(wc -c < "$work/feed/$name")" -eq "$size" ]] || die "Archive size mismatch: $name"
	if [[ "$mode" == sha256-hex ]]; then
		[[ "$origin" == github-release-v0.1.1 && "$digest" =~ ^[0-9a-f]{64}$ ]] || die "Invalid release digest"
		actual=$(sha256sum -- "$work/feed/$name")
		actual=${actual%% *}
	else
		[[ "$origin" == nuget-catalog && "$digest" =~ ^[A-Za-z0-9+/]{86}==$ ]] || die "Invalid catalog digest"
		actual=$(openssl dgst -sha512 -binary "$work/feed/$name" | openssl base64 -A)
		signed+=("$work/feed/$name")
	fi
	[[ "$actual" == "$digest" ]] || die "Archive digest mismatch: $name"
	unset 'expected[$name]'
	total=$((total + 1))
done < "$here/packages.sha"
[[ "$total" -eq 7 && "${#signed[@]}" -eq 6 ]] || die "Incomplete package manifest"

cp "$here"/TradeProbe/{TradeProbe.csproj,Program.cs,packages.lock.json} "$work/project/"
cat > "$work/project/NuGet.Config" <<'CONFIG'
<configuration>
  <packageSources><clear /><add key="verified-local-archives" value="../feed" /></packageSources>
  <fallbackPackageFolders><clear /></fallbackPackageFolders>
</configuration>
CONFIG

cat > "$work/project/global.json" <<'SDK'
{"sdk":{"version":"10.0.100","rollForward":"latestFeature","allowPrerelease":false}}
SDK

# Only explicit tools, caches and private paths reach the children.
# 子进程只接收显式工具、缓存和私有路径。
common=(PATH=/usr/bin:/bin "HOME=$work/home" "TMPDIR=$work" LANG=C.UTF-8)
dotnet_env=("${common[@]}" "DOTNET_ROOT=$(dirname -- "$dotnet")" "DOTNET_CLI_HOME=$work/home"
	"XDG_RUNTIME_DIR=$work/home/run" "XDG_CONFIG_HOME=$work/home/config"
	"XDG_DATA_HOME=$work/home/data" "XDG_CACHE_HOME=$work/home/cache"
	DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1
	"NUGET_PACKAGES=$work/packages" MSBUILDDISABLENODEREUSE=1)
msbuild=(-p:ImportDirectoryBuildProps=false -p:ImportDirectoryBuildTargets=false
	-p:ImportDirectoryPackagesProps=false -p:ManagePackageVersionsCentrally=false)
run_dotnet() { env -i "${dotnet_env[@]}" timeout "$1" "$dotnet" "${@:2}"; }
(
	cd "$work/project"
	# Only signature verification may inherit the normal public PKI routes.
	# 只有签名校验可继承常规公共 PKI 网络路径。
	pki_env=()
	for key in HTTP_PROXY HTTPS_PROXY ALL_PROXY NO_PROXY http_proxy https_proxy all_proxy no_proxy SSL_CERT_FILE SSL_CERT_DIR; do
		if [[ -v "$key" ]]; then pki_env+=("$key=${!key}"); fi
	done
	if ! env -i "${dotnet_env[@]}" "${pki_env[@]}" timeout 90s "$dotnet" nuget verify --all "${signed[@]}" > "$work/signature.log" 2>&1; then
		cat "$work/signature.log" >&2
		die "NuGet signature verification failed"
	fi
	if grep -Eq -i '(^[[:space:]]*(warn|warning)[[:space:]]*:|NU30[0-9][0-9])' "$work/signature.log"; then
		cat "$work/signature.log" >&2
		die "NuGet signature or certificate checks were not conclusive"
	fi
	printf '%s\n' "Verified all six NuGet signatures without a certificate warning."
	run_dotnet 70s restore TradeProbe.csproj --locked-mode --configfile NuGet.Config \
		--source "$work/feed" --packages "$work/packages" --disable-parallel \
		-p:RestoreAdditionalProjectSources= -p:RestoreFallbackFolders= "${msbuild[@]}"
	# Check generated imports before building the verified probe.
	# 构建经过验证的探针前检查生成的导入文件。
	if grep -Eq '<(Import([[:space:]>])|UsingTask([[:space:]>])|Exec([[:space:]>]))' obj/*.nuget.g.{props,targets}; then
		die "Offline package restore generated a build import"
	else
		status=$?
		[[ "$status" -eq 1 ]] || die "Could not inspect the generated build imports"
	fi
	run_dotnet 45s build TradeProbe.csproj --no-restore --disable-build-servers -p:UseSharedCompilation=false \
		"${msbuild[@]}" -o "$work/probe"
)
go_env=("${common[@]}" "GOMODCACHE=$go_modcache" "GOCACHE=$go_build_cache" "GOPATH=$work/gopath"
	GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOTELEMETRY=off GOENV=off GOWORK=off)
cd "$repo"
env -i "${go_env[@]}" "$go_bin" build -mod=readonly -o "$work/nexvox" ./cmd/nexvox
env -i "${go_env[@]}" NEXVOX_CSHARP_INTEROP_WORK="$work" NEXVOX_CSHARP_INTEROP_DOTNET="$dotnet" \
	"$go_bin" test -mod=readonly -race -v ./tests/interop/csharp -run '^TestNativeCSharpTrade(WSS)?$' -count=3 -timeout=85s
