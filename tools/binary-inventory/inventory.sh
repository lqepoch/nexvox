#!/usr/bin/env bash
set -euo pipefail
umask 077
if [[ $# != 3 || "$1" != /* || "$2" != /* || "$3" != /* || ! -x "$2" || ! -d "$3" ]]; then
  printf '%s\n' 'Usage: inventory.sh /absolute/nexvox /absolute/go /absolute/prewarmed-module-cache' >&2
  exit 2
fi
repo="$1"
go="$2"
modules="$3"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/home"
run_git() {
  env -i PATH=/usr/bin:/bin HOME="$work/home" GIT_CONFIG_NOSYSTEM=1 \
    GIT_CONFIG_GLOBAL=/dev/null GIT_NO_REPLACE_OBJECTS=1 GIT_TERMINAL_PROMPT=0 \
    GIT_ALLOW_PROTOCOL= git -C "$repo" "$@"
}
if ! commit="$(run_git rev-parse --verify 'HEAD^{commit}' 2>/dev/null)" ||
   ! source_mod="$(run_git show "$commit:go.mod" 2>/dev/null)" ||
   [[ "${source_mod%%$'\n'*}" != 'module github.com/lqepoch/nexvox' ]]; then
  printf '%s\n' 'Expected committed NexVox source.' >&2
  exit 2
fi

# Trust the separately verified Go distribution and warmed module cache, not shell configuration.
# 仅信任单独校验的 Go 发行包与预热模块缓存，不信任调用环境配置。
run_go() {
  local build="$1"
  shift
  env -i PATH=/usr/bin:/bin HOME="$build/home" TMPDIR="$build/tmp" \
    GOENV=off GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOVCS='*:off' \
    GOCACHE="$build/cache" GOPATH="$build/gopath" GOMODCACHE="$modules" \
    GOOS=linux GOARCH=amd64 GOAMD64=v1 CGO_ENABLED=0 "$go" "$@"
}

mkdir -p "$work"/{source,tmp,cache,gopath,bin}
if ! (run_git archive --format=tar "$commit" | tar --no-same-owner -xf - -C "$work/source") 2>/dev/null; then
  printf '%s\n' 'Cannot export committed NexVox source.' >&2
  exit 1
fi
(
  cd "$work/source"
  if [[ "$(run_go "$work" env GOVERSION 2>/dev/null)" != go1.27.5 ]]; then
    printf '%s\n' 'Inventory requires exactly Go 1.27.5.' >&2
    exit 2
  fi
  if ! run_go "$work" mod verify >/dev/null 2>&1; then
    printf '%s\n' 'Cached Go module verification failed.' >&2
    exit 1
  fi
  if ! run_go "$work" build -trimpath -mod=readonly -buildvcs=false \
      -o "$work/bin/nexvox-local" ./cmd/nexvox-local >/dev/null 2>&1; then
    printf '%s\n' 'Offline nexvox-local build failed.' >&2
    exit 1
  fi
)
# Read only toolchain-embedded metadata, never execute the target binary.
# 只读取工具链嵌入的元数据，绝不执行目标二进制。
if ! run_go "$work" version -m -json "$work/bin/nexvox-local" >"$work/raw.json" 2>/dev/null ||
   [[ $(wc -c <"$work/raw.json") -gt 1048576 ]] || ! jq -er '
  def coordinate:
    type == "object" and .Replace == null
    and (.Path | type == "string" and length <= 512 and test("^[A-Za-z0-9][A-Za-z0-9._~/-]*$"))
    and (.Version | type == "string" and length <= 160 and test("^v[0-9][A-Za-z0-9.+-]*$"));
  if .GoVersion != "go1.27.5" or .Path != "github.com/lqepoch/nexvox/cmd/nexvox-local"
     or .Main.Path != "github.com/lqepoch/nexvox" or .Main.Replace != null
     or (.Deps | type != "array" or length == 0 or length > 1024)
     or (all(.Deps[]; coordinate) | not)
     or ([.Deps[].Path] | length != (unique | length))
    then error("unexpected build metadata")
    else .Deps | sort_by(.Path)[] | [.Path, .Version] | @tsv
    end
' "$work/raw.json" >"$work/components.tsv" 2>/dev/null; then
  printf '%s\n' 'Cannot validate embedded module coordinates.' >&2
  exit 1
fi
digest="$(sha256sum "$work/bin/nexvox-local")"
printf 'commit=%s\ntoolchain=go1.27.5\ntarget=linux/amd64 GOAMD64=v1 CGO_ENABLED=0\nbinary_sha256=%s\n' \
  "$commit" "${digest%% *}"
printf 'module\tversion\n'
cat "$work/components.tsv"
