# Go protobuf and gRPC bindings

The checked-in Go bindings are generated from `nexvox/v1/message.proto` with official tools: protoc 37.0, `google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12`, and `google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2`. Use `./generate_go.sh --check` to verify reproducibility or `--write` for a reviewed schema change. Set `PROTOC`, `PROTOC_INCLUDE`, `PROTOC_GEN_GO` and `PROTOC_GEN_GO_GRPC` if needed.

仓库中的 Go 绑定由官方 protoc 37.0、`protoc-gen-go@v1.36.12` 和 `protoc-gen-go-grpc@v1.6.2` 根据 `nexvox/v1/message.proto` 生成。用 `./generate_go.sh --check` 检查可复现性，或在架构审核后用 `--write` 更新生成文件。必要时通过环境变量指定上述工具的位置。

The Go tests verify descriptors, the existing v1 golden wire fixtures, and both unary RPC calls using a real gRPC stack on an in-memory test listener. They do not expose a production gRPC endpoint or verify deployed authorization, storage, and TLS.

Go 测试校验描述符、现有 v1 线格式黄金样本以及内存监听器上的两项真实 gRPC 单次调用；不提供生产 gRPC 端点，也不验证部署后的授权、存储或 TLS。
