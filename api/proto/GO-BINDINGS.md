# Go protobuf and gRPC bindings

The checked-in Go bindings are generated from `nexvox/v1/message.proto` with official tools: protoc 37.0, `google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12`, and `google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2`. Use `./generate_go.sh --check` to verify reproducibility or `--write` for a reviewed schema change. Set `PROTOC`, `PROTOC_INCLUDE`, `PROTOC_GEN_GO` and `PROTOC_GEN_GO_GRPC` if needed.

仓库中的 Go 绑定由官方 protoc 37.0、`protoc-gen-go@v1.36.12` 和 `protoc-gen-go-grpc@v1.6.2` 根据 `nexvox/v1/message.proto` 生成。用 `./generate_go.sh --check` 检查可复现性，或在架构审核后用 `--write` 更新生成文件。必要时通过环境变量指定上述工具的位置。

The Go tests verify descriptors, the existing v1 golden wire fixtures, and both unary RPC calls using a real gRPC stack on an in-memory test listener. They do not expose a production gRPC endpoint or verify deployed authorization, storage, and TLS.

Go 测试校验描述符、现有 v1 线格式黄金样本以及内存监听器上的两项真实 gRPC 单次调用；不提供生产 gRPC 端点，也不验证部署后的授权、存储或 TLS。

## Native local contract check

Set `NEXVOX_LOCAL_PROTOC` in the test environment to the absolute path of a
separately verified, native protoc 37.0 executable for your platform.
Set `PROTOC_INCLUDE` to its absolute include directory only if the
installed compiler cannot locate its standard imports. Then run:

```text
go test -mod=readonly -v ./api/proto -run ^TestLocalProtobufContract$
```

The native test builds C++ and C# models in private scratch, checks the
unary service descriptor, and compares all three native text round trips
and encoded bytes to the checked-in v1 fixtures. It uses no shell or
downloads. CRLF is normalized only in text comparisons; the protobuf
wire bytes must still match. The test checks the executable's exact
version, not its supply-chain provenance. Linux amd64 was verified with
the official release; Windows and macOS execution are unverified. The
isolated committed-input verifier under `tools/protobuf-verify` is unchanged.

在测试环境中将 `NEXVOX_LOCAL_PROTOC` 指定为已单独验证的本机 protoc 37.0
绝对路径；仅在找不到标准导入时设置 `PROTOC_INCLUDE` 的绝对路径。
上述测试不经 shell，也不下载工具；临时生成 C++ 和 C# 模型，校验一元
服务描述符、三组文本往返及精确线格式。仅归一化文本行尾，线格式仍按字节
比较。测试核对版本，不代替发布来源验证。已验证 Linux amd64；
未验证 Windows 和 macOS。用于提交内容的独立校验器保持不变。
