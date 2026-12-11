# NexVox REST v1 C++20 client

The native adapter uses stock libcurl 7.85+ and the official nlohmann/json 3.12.0 header. It verifies HTTPS, sends no ambient cookies, follows no redirects, and does not automatically replay mutations or fetch subsequent pages. Supply a trusted service origin and a credential callback; HTTP is allowed only on loopback for testing. Each transfer has a timeout. Call this blocking client off the game/engine thread and make the credential callback respond to cancellation.

这套原生适配器使用标准 libcurl 7.85+ 和官方 nlohmann/json 3.12.0 头文件。客户端校验 HTTPS，不发送环境 Cookie，不跟随重定向，也不会自动重放写入请求或查询后续分页。调用方提供可信服务源站及凭据回调，仅测试时可使用回环 HTTP。每次传输均有超时；应在游戏或引擎的后台线程调用阻塞式客户端，并确保凭据回调响应取消。

```cpp
nexvox::rest::RestClient api(origin, get_credential, std::chrono::seconds(3));
nexvox::rest::ChannelRoute channel{"tenant-a", "world-a", "general"};
auto receipt = api.SendMessage(channel, "Hello", "send-unique-id", stop);
auto page = api.ListMessages(channel, 20, {}, stop);
```

For an intentional replay, reuse the same key only with the exact same canonical request. A 404 does not reveal whether a route is absent or concealed. An accepted message is not necessarily published, delivered, or read.

显式重放必须使用相同幂等键和相同的规范化请求。404 不区分路由不存在或被隐藏；已接收不代表已发布、送达或已读。

Set `NLOHMANN_INCLUDE` to the directory containing `nlohmann/json.hpp` from the [official release](https://github.com/nlohmann/json/releases/tag/v3.12.0). Run `./verify.sh` with a C++20 compiler, pkg-config, libcurl development files, and Python 3 for the synthetic localhost fixture. The script rechecks the header SHA-256, compiles with warnings as errors, and runs real loopback HTTP. No Unreal engine runtime, packaging, remote authentication, or live browser interoperability is verified here.

将 `NLOHMANN_INCLUDE` 指向包含[官方发布版本](https://github.com/nlohmann/json/releases/tag/v3.12.0)中 `nlohmann/json.hpp` 的目录。使用 C++20 编译器、pkg-config、libcurl 开发文件及运行模拟回环所需的 Python 3，执行 `./verify.sh`。脚本复核头文件 SHA-256、将编译警告视为错误并运行真实回环 HTTP；本验证不涵盖 Unreal 引擎运行时、打包、远程鉴权或真实浏览器互操作。
