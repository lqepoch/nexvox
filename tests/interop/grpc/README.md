# gRPC send application interoperability

`go test -race ./tests/interop/grpc` runs the actual generated grpc-go client and v1 server over an in-memory listener. The fixture connects the transport to the real send service, authorization gate, volatile transactional memory outbox, dispatcher and Centrifuge node. A real WebSocket client subscribes on `127.0.0.1:0` and observes the publication with the same ID, body and exact timestamp.

`go test -race ./tests/interop/grpc` 通过内存监听运行真实生成的 grpc-go 客户端和 v1 服务端。测试将传输层接入真实发送服务、权限关口、易失性内存事务发件箱、调度器及 Centrifuge 节点。真实 WebSocket 客户端订阅 `127.0.0.1:0`，并观察到标识、正文及时间戳完全对应的发布事件。

The test verifies authentication/tenant rejection before application mutation, the original ID on same-key replay, conflict on changed body, denial when current authority is revoked before another replay, one acknowledged outbox claim and no later pending claim. The credential and policy records are synthetic. This proves neither production authorization/TLS nor AWS, durable history, delivery acknowledgements or engine runtime compatibility.

测试验证鉴权或跨租户拒绝早于应用层写入、同幂等键重放保留原标识、变更正文返回冲突、撤权后重放被拒绝、发件箱确认一条认领且不再有待认领记录。凭据及策略记录均为模拟数据。本测试不证明生产鉴权、TLS、AWS、持久化历史记录、应用层送达回执或引擎运行时兼容性。
