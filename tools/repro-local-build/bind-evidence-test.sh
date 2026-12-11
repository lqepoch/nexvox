#!/usr/bin/env bash
set -euo pipefail
umask 077
here="$(cd -- "$(dirname -- "$0")" && pwd -P)"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
commit=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
digest=123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0
other=223456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0
header() {
  printf 'commit=%s\ntoolchain=go1.27.5\ntarget=linux/amd64 GOAMD64=v1 CGO_ENABLED=0\nbinary_sha256=%s\n' "$commit" "$digest"
}
{ printf '%s\n' 'all modules verified' 'all modules verified'; header; } >"$work/repro"
{ header; printf 'module\tversion\nexample.invalid/a\tv1.2.3\nexample.invalid/b\tv2.0.0\n'; } >"$work/inventory"
cat "$work/repro" "$work/inventory" >"$work/expected"
"$here/bind-evidence.sh" "$commit" "$work/repro" "$work/inventory" >"$work/actual"
cmp -s "$work/expected" "$work/actual"
reject() {
  if "$here/bind-evidence.sh" "$@" >"$work/actual" 2>"$work/error"; then
    printf '%s\n' 'Accepted invalid release evidence.' >&2
    exit 1
  fi
  [[ ! -s "$work/actual" && -s "$work/error" ]]
}
reject "${commit:0:63}0" "$work/repro" "$work/inventory"
for command in \
  "s/$digest/$other/" '/^binary_sha256=/d' '/^binary_sha256=/p' \
  's/^binary_sha256=.*/binary_sha256=invalid/' 's/^toolchain=.*/toolchain=go1.0.0/' \
  's/GOAMD64=v1/GOAMD64=v2/' 's/^commit=.*/commit=other/' '/^example.invalid\/a/p'; do
  sed "$command" "$work/inventory" >"$work/mutated"
  reject "$commit" "$work/repro" "$work/mutated"
done
sed '/^target=/p' "$work/repro" >"$work/mutated"
reject "$commit" "$work/mutated" "$work/inventory"
{ cat "$work/inventory"; printf '\000'; } >"$work/mutated"
reject "$commit" "$work/repro" "$work/mutated"
head -c -1 "$work/inventory" >"$work/mutated"
reject "$commit" "$work/repro" "$work/mutated"
printf '%s\n' 'Evidence binding fixtures passed.'
