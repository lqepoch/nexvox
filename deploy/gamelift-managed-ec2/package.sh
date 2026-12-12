#!/usr/bin/env bash
# Build, verify, and stage one *local-only* Linux adjunct; never upload.
# 构建、验证并暂存仅本地使用的 Linux 附属程序，不执行上传。
set -euo pipefail
umask 077
export PATH=/usr/bin:/bin LC_ALL=C
fail() { printf '%s\n' 'NexVox offline adjunct verification failed.' >&2; exit 1; }
if [[ $# != 5 || "$1" != /* || "$3" != /* || "$4" != /* || "$5" != /* ]]; then
  printf '%s\n' 'Usage: package.sh /repo full-commit /go /verified-module-cache /existing-workspace-output-dir' >&2
  exit 2
fi
repo="$1" commit="$2" go="$3" modules="$4" dest="$5"
[[ "$commit" =~ ^([a-f0-9]{40}|[a-f0-9]{64})$ && -d "$repo" && -x "$go" && -d "$modules" && -d "$dest" ]] || fail
[[ "$(uname -s):$(uname -m)" == Linux:x86_64 ]] || fail
base="$(cd -P -- "$(dirname -- "$0")" && pwd)"
dest="$(cd -P -- "$dest" && pwd)"
name=nexvox-linux-amd64-local-adjunct.tar.gz
[[ ! -e "$dest/$name" && ! -L "$dest/$name" ]] || fail
work="$(mktemp -d -- "$dest/.nexvox-adjunct.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
mkdir "$work"/{home,tmp,source,cache,gopath,stage}
clean() {
  env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$work/home" TMPDIR="$work/tmp" "$@"
}
run_git() {
  clean env GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_NO_REPLACE_OBJECTS=1 \
    GIT_TERMINAL_PROMPT=0 GIT_ALLOW_PROTOCOL= git -C "$repo" "$@"
}
run_go() {
  clean env GOENV=off GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOVCS='*:off' \
    GOCACHE="$work/cache" GOPATH="$work/gopath" GOMODCACHE="$modules" \
    GOOS=linux GOARCH=amd64 GOAMD64=v1 CGO_ENABLED=0 "$go" "$@"
}
[[ "$(run_git rev-parse --verify "$commit^{commit}")" == "$commit" ]] || fail
source_mod="$(run_git show "$commit:go.mod")"
[[ "${source_mod%%$'\n'*}" == 'module github.com/lqepoch/nexvox' ]] || fail
tree="$(run_git rev-parse --verify "$commit^{tree}")"
# Never build workspace source or read the caller's environment.
# 不构建工作区源码，也不读取调用者环境。
run_git archive --format=tar "$commit" | clean tar --no-same-owner -xf - -C "$work/source"
(
  cd -- "$work/source"
  [[ "$(run_go env GOVERSION)" == go1.27.5 ]] || fail
  run_go mod verify >/dev/null
  run_go build -trimpath -mod=readonly -buildvcs=false -o "$work/stage/nexvox" ./cmd/nexvox
  run_go version -m -json "$work/stage/nexvox" > "$work/buildinfo.json"
)
chmod 0755 "$work/stage/nexvox"
digest="$(sha256sum "$work/stage/nexvox")"
printf 'source_commit=%s\nsource_tree=%s\ntoolchain=go1.27.5\ntarget=linux/amd64/v1\nentry=./nexvox\nmode=local-only\nbinary_sha256=%s\n' \
  "$commit" "$tree" "${digest%% *}" > "$work/stage/MANIFEST"
chmod 0644 "$work/stage/MANIFEST"
# Stable member names, permission bits, timestamps, ownership and gzip header.
# 固定成员名、权限位、时间戳、所有权及 gzip 头。
clean tar --format=ustar --owner=0 --group=0 --numeric-owner --mtime='@0' \
  -C "$work/stage" -cf - MANIFEST nexvox | clean gzip -n -9 > "$work/$name"
clean python3 -I -B "$base/verify-package.py" "$work/$name" "$work" "$commit" "$tree" "${digest%% *}"
# Do not replace an existing destination, including a competing creator.
# 不覆盖已有目标，包括并发创建的目标。
ln -T -- "$work/$name" "$dest/$name"
archive="$(sha256sum "$dest/$name")"
printf 'source_commit=%s\nsource_tree=%s\nbinary_sha256=%s\narchive_sha256=%s\nartifact=%s\n' \
  "$commit" "$tree" "${digest%% *}" "${archive%% *}" "$name"
