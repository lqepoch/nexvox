#!/usr/bin/env bash
set -euo pipefail
umask 077
if [[ $# != 3 || "$1" != /* || "$2" != /* || "$3" != /* || ! -x "$2" || ! -d "$3" ]]; then
  printf '%s\n' 'Usage: verify.sh /absolute/nexvox /absolute/go /absolute/prewarmed-module-cache' >&2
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
commit="$(run_git rev-parse --verify 'HEAD^{commit}')"
source_mod="$(run_git show "$commit:go.mod")"
if [[ "${source_mod%%$'\n'*}" != 'module github.com/lqepoch/nexvox' ]]; then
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

for trial in first second; do
  build="$work/$trial"
  mkdir -p "$build"/{source,tmp,cache,gopath,bin,home}
  # Export one pinned commit into independent trees; never build uncommitted workspace content.
  # 将同一个固定提交分别导出到独立源码树，绝不构建工作区未提交内容。
  run_git archive --format=tar "$commit" | tar --no-same-owner -xf - -C "$build/source"
  (
    cd "$build/source"
    version="$(run_go "$build" env GOVERSION)"
    if [[ "$version" != go1.27.5 ]]; then
      printf '%s\n' 'Reproduction requires exactly Go 1.27.5.' >&2
      exit 2
    fi
    run_go "$build" mod verify
    run_go "$build" build -trimpath -mod=readonly -buildvcs=false \
      -o "$build/bin/nexvox-local" ./cmd/nexvox-local
  )
done
left="$(sha256sum "$work/first/bin/nexvox-local")"
right="$(sha256sum "$work/second/bin/nexvox-local")"
if [[ "${left%% *}" != "${right%% *}" ]] ||
   ! cmp -s "$work/first/bin/nexvox-local" "$work/second/bin/nexvox-local"; then
  printf '%s\n' 'The two NexVox builds did not match.' >&2
  exit 1
fi
printf 'commit=%s\ntoolchain=go1.27.5\ntarget=linux/amd64 GOAMD64=v1 CGO_ENABLED=0\nbinary_sha256=%s\n' \
  "$commit" "${left%% *}"
