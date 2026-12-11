#!/bin/sh
set -eu

# Build locally without downloading libraries, and only contact the synthetic loopback peer.
# 使用本地依赖构建，不下载库，只连接模拟回环对端。
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
work=$(mktemp -d)
peer_pid=
cleanup() {
  if [ -n "$peer_pid" ]; then
    kill "$peer_pid" 2>/dev/null || true
    wait "$peer_pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT
cxx=${CXX:-c++}
: "${NLOHMANN_INCLUDE:?Set the include root containing official nlohmann/json.hpp 3.12.0}"
printf '%s  %s\n' aaf127c04cb31c406e5b04a63f1ae89369fccde6d8fa7cdda1ed4f32dfc5de63 "$NLOHMANN_INCLUDE/nlohmann/json.hpp" | sha256sum --check
pkg-config --atleast-version=7.85.0 libcurl
pkg-config --modversion libcurl
"$cxx" --version | head -1
# Expand the toolchain's compilation/linking flags into distinct arguments.
# 将工具链的编译和链接标记拆分成独立参数。
# shellcheck disable=SC2046
"$cxx" -std=c++20 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$root/include" -isystem "$NLOHMANN_INCLUDE" $(pkg-config --cflags libcurl) \
  "$root/src/rest_client.cpp" "$root/tests/smoke.cpp" $(pkg-config --libs libcurl) -o "$work/smoke"
python3 "$root/tests/fixture.py" > "$work/origin" &
peer_pid=$!
i=0
while [ ! -s "$work/origin" ]; do
  kill -0 "$peer_pid"
  i=$((i + 1))
  [ "$i" -lt 100 ]
  sleep 0.05
done
"$work/smoke" "$(cat "$work/origin")"
