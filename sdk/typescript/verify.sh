#!/bin/sh
set -eu

# Compile into a temporary directory; do not require npm or generated files.
# 编译到临时目录，不依赖 npm 安装或仓库生成文件。
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
node_bin=${NODE:-node}
"$node_bin" --version
if [ -n "${TSC_JS:-}" ]; then
  "$node_bin" "$TSC_JS" --version
  "$node_bin" "$TSC_JS" --project "$root/tsconfig.json" --outDir "$work"
else
  tsc --version
  tsc --project "$root/tsconfig.json" --outDir "$work"
fi
NEXVOX_SDK_BUILD="$work" "$node_bin" --test "$root/client.test.mjs"
