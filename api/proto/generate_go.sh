#!/bin/sh
set -eu

# Regenerate into a disposable directory before comparing or replacing the reviewed outputs.
# 在临时目录再生成，之后才对比或替换已审阅的产物。
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
mode=${1:---check}
case "$mode" in
  --check|--write) ;;
  *) printf '%s\n' 'Usage: generate_go.sh [--check|--write]' >&2; exit 2 ;;
esac
[ "$#" -le 1 ]
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
protoc_bin=${PROTOC:-protoc}
go_gen=${PROTOC_GEN_GO:-$(command -v protoc-gen-go)}
grpc_gen=${PROTOC_GEN_GO_GRPC:-$(command -v protoc-gen-go-grpc)}
[ "$("$protoc_bin" --version)" = "libprotoc 37.0" ]
[ "$("$go_gen" --version)" = "protoc-gen-go v1.36.12" ]
[ "$("$grpc_gen" --version)" = "protoc-gen-go-grpc 1.6.2" ]
if [ -n "${PROTOC_INCLUDE:-}" ]; then
  set -- "-I$PROTOC_INCLUDE"
else
  set --
fi
"$protoc_bin" -I"$root" "$@" --fatal_warnings \
  --plugin="protoc-gen-go=$go_gen" --plugin="protoc-gen-go-grpc=$grpc_gen" \
  --go_out="$work" --go_opt=paths=source_relative \
  --go-grpc_out="$work" --go-grpc_opt=paths=source_relative,require_unimplemented_servers=true \
  nexvox/v1/message.proto

for file in message.pb.go message_grpc.pb.go; do
  relative="nexvox/v1/$file"
  case "$mode" in
    --check) diff -u "$root/$relative" "$work/$relative" ;;
    --write) cp "$work/$relative" "$root/$relative" ;;
  esac
done
printf '%s\n' 'NexVox Go protobuf and gRPC bindings match the pinned generators.'
