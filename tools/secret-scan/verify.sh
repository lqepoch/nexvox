#!/usr/bin/env bash
set -euo pipefail
umask 077
if [[ $# != 2 || "$1" != /* || "$2" != /* || ! -x "$1" ]]; then
  printf '%s\n' 'Usage: verify.sh /absolute/path/to/gitleaks /absolute/path/to/nexvox' >&2
  exit 2
fi
scanner="$1"
repo="$2"
# Scan only HEAD ancestry in an isolated object database, never source worktree files.
# 只扫描隔离对象库中的 HEAD 祖先提交，不读取源码工作树文件。
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/home"
clean_git() {
  env -i PATH=/usr/bin:/bin HOME="$work/home" GIT_CONFIG_NOSYSTEM=1 \
    GIT_CONFIG_GLOBAL=/dev/null GIT_NO_REPLACE_OBJECTS=1 GIT_TERMINAL_PROMPT=0 \
    GIT_ALLOW_PROTOCOL=file git "$@"
}
scan() {
  env -i PATH=/usr/bin:/bin HOME="$work/home" GIT_CONFIG_NOSYSTEM=1 \
    GIT_CONFIG_GLOBAL=/dev/null GIT_NO_REPLACE_OBJECTS=1 GIT_TERMINAL_PROMPT=0 \
    GIT_ALLOW_PROTOCOL= "$scanner" git --config "$work/rules.toml" \
    --gitleaks-ignore-path "$work/reviewed-fingerprints" --ignore-gitleaks-allow \
    --redact=100 --no-banner --no-color --exit-code 42 --timeout 120 \
    --log-opts='--full-history --root -m --no-renames --no-ext-diff --no-textconv HEAD' "$1"
}
printf '[extend]\nuseDefault = true\n' > "$work/rules.toml"
: > "$work/reviewed-fingerprints"

# An inert, generated sentinel verifies detections fail the gate without committing a token.
# 动态生成的无效哨兵验证发现会使检查失败，不提交任何令牌。
if ! (
  clean_git init -q --template= "$work/sentinel"
  printf '%s%s\n' 'ghp_' 'X8kbI2jw59PNx7Q4Tg3vcA10WMreKRuJz5dH' > "$work/sentinel/sentinel.txt"
  clean_git -C "$work/sentinel" add -- sentinel.txt
  clean_git -C "$work/sentinel" -c user.name='NexVox fixture' \
    -c user.email='fixture@example.invalid' -c commit.gpgSign=false commit -qm sentinel
); then
  printf '%s\n' 'Secret scan could not prepare its synthetic fixture.' >&2
  exit 2
fi
sentinel_status=0
scan "$work/sentinel" >/dev/null 2>&1 || sentinel_status=$?
if [[ "$sentinel_status" != 42 ]]; then
  printf '%s\n' 'Secret scan did not detect the synthetic fixture.' >&2
  exit 2
fi

if [[ "$(clean_git -C "$repo" rev-parse --is-shallow-repository 2>/dev/null)" != false ]] ||
   ! clean_git -C "$repo" bundle create "$work/head.bundle" HEAD >/dev/null 2>&1 ||
   ! clean_git clone --quiet --bare --no-local "$work/head.bundle" "$work/scan.git" >/dev/null 2>&1 ||
   ! clean_git -C "$work/scan.git" rev-parse --verify 'HEAD^{commit}' >/dev/null 2>&1 ||
   ! clean_git -C "$work/scan.git" rev-list --objects --missing=error HEAD >/dev/null 2>&1; then
  printf '%s\n' 'Secret scan could not isolate complete committed HEAD ancestry.' >&2
  exit 2
fi
# Reviewed exception for one immutable, non-credential test digest in committed history.
# 仅豁免提交历史中一条经审查的不可变测试摘要，该值不是凭据。
fixture_commit='fa354bbd33be4ea496a0584a683b2161d1056dd96bcfb3c056a88df168aa2bbc'
fixture_path='internal/infrastructure/dynamo/layout_test.go'
fixture_sha256='88dfa2a5736824276aedeec355d123587dae1ed074022dc068d9022274b6f62e'
if clean_git -C "$work/scan.git" merge-base --is-ancestor "$fixture_commit" HEAD >/dev/null 2>&1; then
  if ! actual_hash="$(clean_git -C "$work/scan.git" cat-file blob "$fixture_commit:$fixture_path" 2>/dev/null | sha256sum)" ||
     [[ "${actual_hash%% *}" != "$fixture_sha256" ]]; then
    printf '%s\n' 'Secret scan could not verify the reviewed historical fixture bytes.' >&2
    exit 2
  fi
  printf '%s:%s:generic-api-key:16\n' "$fixture_commit" "$fixture_path" > "$work/reviewed-fingerprints"
fi
status=0
# Never emit raw findings, file names, commit text, or a scanner report.
# 不输出原始发现、文件名、提交文本或扫描报告。
scan "$work/scan.git" >/dev/null 2>&1 || status=$?
case "$status" in
  0) printf '%s\n' 'Secret scan passed (committed HEAD ancestry only).' ;;
  42) printf '%s\n' 'Potential secret detected. Use your authorized incident-review process.' >&2; exit 1 ;;
  *) printf '%s\n' 'Secret scanner failed; no clean result was established.' >&2; exit 2 ;;
esac
