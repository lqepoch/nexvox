#!/usr/bin/env bash
set -euo pipefail
umask 077
export LC_ALL=C

fail() {
  printf '%s\n' "$1" >&2
  exit 1
}
if [[ $# != 3 ]]; then
  printf '%s\n' 'Usage: bind-evidence.sh EXPECTED_COMMIT REPRO_STDOUT INVENTORY_STDOUT' >&2
  exit 2
fi
expected="$1"
[[ "$expected" =~ ^([0-9a-f]{40}|[0-9a-f]{64})$ ]] && [[ ! "$expected" =~ ^0+$ ]] ||
  fail 'Expected a canonical, nonzero Git commit ID.'
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT

snapshot() {
  local source="$1" dest="$2" limit="$3" bytes
  [[ -f "$source" ]] || return 1
  head -c "$((limit+1))" -- "$source" >"$dest" || return 1
  bytes="$(wc -c <"$dest")"
  ((bytes > 0 && bytes <= limit)) || return 1
  # Require complete LF-terminated text and reject NUL before Bash line parsing.
  # 要求完整的换行结尾文本，并在 Bash 行解析前拒绝 NUL。
  [[ "$(tail -c 1 -- "$dest" | od -An -tu1)" =~ ^[[:space:]]*10$ ]] || return 1
  cmp -s -- "$dest" <(tr -d '\000' <"$dest")
}

snapshot "$2" "$work/repro" 512 || fail 'Invalid reproducibility evidence file.'
snapshot "$3" "$work/inventory" 1048576 || fail 'Invalid inventory evidence file.'
mapfile -t repro <"$work/repro"
mapfile -t inventory <"$work/inventory"

header_matches() {
  local commit="$1" toolchain="$2" target="$3" digest="$4"
  [[ "$commit" == "commit=$expected" &&
     "$toolchain" == 'toolchain=go1.27.5' &&
     "$target" == 'target=linux/amd64 GOAMD64=v1 CGO_ENABLED=0' &&
     "$digest" =~ ^binary_sha256=[0-9a-f]{64}$ &&
     ! "${digest#binary_sha256=}" =~ ^0+$ ]]
}
if ((${#repro[@]} != 6)) || [[ "${repro[0]}" != 'all modules verified' || "${repro[1]}" != 'all modules verified' ]] ||
   ! header_matches "${repro[@]:2:4}"; then
  fail 'Unexpected reproducibility evidence metadata.'
fi
if ((${#inventory[@]} < 6 || ${#inventory[@]} > 1029)) ||
   ! header_matches "${inventory[@]:0:4}" || [[ "${inventory[4]}" != $'module\tversion' ]]; then
  fail 'Unexpected inventory evidence metadata.'
fi
if [[ "${repro[5]}" != "${inventory[3]}" ]]; then
  fail 'Reproducibility and inventory describe different binary digests.'
fi

# Validate the exact canonical inventory row shape without emitting unvalidated fields.
# 校验规范清单行结构，不输出未经校验的字段。
row_pattern=$'^([A-Za-z0-9][A-Za-z0-9._~/-]*)\t(v[0-9][A-Za-z0-9.+-]*)$'
previous=''
for row in "${inventory[@]:5}"; do
  if [[ ! "$row" =~ $row_pattern ]]; then
    fail 'Invalid inventory component row.'
  fi
  module="${BASH_REMATCH[1]}" version="${BASH_REMATCH[2]}"
  if ((${#module} > 512 || ${#version} > 160)) || [[ ! "$module" > "$previous" ]]; then
    fail 'Invalid inventory component order or size.'
  fi
  previous="$module"
done

cat -- "$work/repro" "$work/inventory"
