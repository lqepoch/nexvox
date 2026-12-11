#!/bin/sh
set -eu

# Use the caller's installed Protobuf compiler, optionally given an include directory.
# 使用调用者安装的 Protobuf 编译器；可选传入其头文件目录。
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
protoc_bin=${PROTOC:-protoc}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
proto=nexvox/v1/message.proto
if [ -n "${PROTOC_INCLUDE:-}" ]; then
  set -- "-I$PROTOC_INCLUDE"
else
  set --
fi

"$protoc_bin" --version
mkdir "$work/cpp" "$work/csharp"
"$protoc_bin" -I"$root" "$@" --fatal_warnings --include_imports \
  --descriptor_set_out="$work/contract.pb" \
  --cpp_out="$work/cpp" --csharp_out="$work/csharp" "$proto"
test -s "$work/cpp/nexvox/v1/message.pb.h"
test -s "$work/csharp/Message.cs"

# Assert service types and round-trip the approved synthetic requests and initial result.
# 校验服务类型，并对获准的模拟请求和初始结果做编解码往返验证。
"$protoc_bin" -I"$root" "$@" --decode=google.protobuf.FileDescriptorSet \
  google/protobuf/descriptor.proto < "$work/contract.pb" > "$work/descriptor.txt"
for line in \
  'package: "nexvox.v1"' \
  'name: "MessageService"' \
  'name: "SendMessage"' \
  'input_type: ".nexvox.v1.SendMessageRequest"' \
  'output_type: ".nexvox.v1.SendMessageResponse"' \
  'name: "ListMessages"' \
  'input_type: ".nexvox.v1.ListMessagesRequest"' \
  'output_type: ".nexvox.v1.ListMessagesResponse"'; do
  grep -Fq "$line" "$work/descriptor.txt"
done

for pair in 'SendMessageRequest:send_message' 'ListMessagesRequest:list_messages' 'SendMessageResponse:send_result'; do
  type="nexvox.v1.${pair%:*}"
  fixture="$root/testdata/${pair#*:}.textproto"
  "$protoc_bin" -I"$root" "$@" --encode="$type" "$proto" < "$fixture" > "$work/fixture.pb"
  test -s "$work/fixture.pb"
  printf '%s ' "${pair#*:}" >> "$work/wire.hex"
  od -An -v -tx1 "$work/fixture.pb" | tr -d '[:space:]' >> "$work/wire.hex"
  printf '\n' >> "$work/wire.hex"
  "$protoc_bin" -I"$root" "$@" --decode="$type" "$proto" < "$work/fixture.pb" > "$work/decoded"
  diff -u "$fixture" "$work/decoded"
done
diff -u "$root/testdata/v1_wire.hex" "$work/wire.hex"
printf '%s\n' 'NexVox v1 descriptor, synthetic wire round-trips, and C++/C# model generation passed.'
