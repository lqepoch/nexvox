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

Use CMake 3.25+, Python 3.9+, a C++20 toolchain and an existing libcurl
development package (7.85+). On Windows select a matching compiler and
libcurl ABI; a dynamic libcurl and its dependent DLLs must be available to
the executable without relying on a developer PATH. Use the absolute
include directory containing `nlohmann/json.hpp` from the
[3.12.0 release](https://github.com/nlohmann/json/releases/tag/v3.12.0).
The three native commands are the same on Windows, Linux and macOS; the
caller owns the private build directory and its cleanup:

```text
cmake -S sdk/cpp -B "<private build directory>" -DBUILD_TESTING=ON -DCMAKE_BUILD_TYPE=Release -DNEXVOX_NLOHMANN_INCLUDE="<absolute include directory>"
cmake --build "<private build directory>" --config Release
ctest --test-dir "<private build directory>" --build-config Release --output-on-failure --no-tests=error
```

CMake rechecks the published header digest, compiles with warnings as errors,
and fetches no dependencies. CTest uses a bounded native client and a private
IPv4 loopback Python peer, not an engine or deployed service. Linux evidence
does not qualify Windows, macOS, Unreal packaging, remote authentication,
or browser interoperability.

需要 CMake 3.25+、Python 3.9+、C++20 工具链及现有 libcurl 7.85+ 开发包。
Windows 需匹配编译器和 libcurl ABI；动态 DLL 必须可供执行程序直接加载，
不依赖开发者 PATH。指定上游 3.12.0 头文件所在绝对目录后，三平台均使用
上述原生命令并自行清理私有构建目录。CMake 复核摘要、将警告视为错误，
不下载依赖；CTest 只运行有界的本机 IPv4 回环测试。Linux 结果不代表
Windows、macOS、Unreal 打包、远程鉴权或浏览器互操作已验收。
