#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

namespace nexvox::rest {

// A channel selector only; never proof of authorization.
// 仅用于选择频道，不是授权凭据。
struct ChannelRoute {
    std::string tenant_id, world_id, channel_id;
};

// Independently observed delivery evidence.
// 独立观察到的投递凭证。
enum class Milestone { accepted, persisted, published, delivered, read };

// A receipt of acceptance, not a future delivery guarantee.
// 接收回执，不代表保证后续送达。
struct SendReceipt {
    std::string message_id;
    std::vector<Milestone> milestones;
};

// Authorized message history without recipient receipts; timestamp precision is preserved.
// 获准访问的消息历史不含收件人回执，保留时间戳精度。
struct HistoryMessage {
    std::string message_id, body, accepted_at;
};

// One history page, optionally followed by an opaque continuation.
// 一页历史记录及可选的不透明续页游标。
struct HistoryPage {
    std::vector<HistoryMessage> messages;
    std::string next_page_token;
};

// A canonical, sanitized API failure. 404 does not distinguish absence from concealment.
// 规范且不含内部细节的 API 错误；404 不区分资源不存在或被隐藏。
class ApiError : public std::runtime_error {
public:
    ApiError(long status, std::string_view reason, std::string_view retry);
    long status() const noexcept { return status_; }
    std::string_view reason() const noexcept { return what(); }
    std::string_view retry() const noexcept { return retry_; }
private:
    long status_;
    std::string retry_;
};

// A response outside the public v1 contract or unable to fit the response budget.
// 响应不符合公开 v1 契约，或超出响应大小预算。
class ProtocolError : public std::runtime_error {
public:
    ProtocolError();
};

// A request canceled or unable to complete at the HTTP transport.
// 请求已取消，或 HTTP 传输未能完成。
class TransportError : public std::runtime_error {
public:
    explicit TransportError(bool canceled);
    bool canceled() const noexcept { return canceled_; }
private:
    bool canceled_;
};

// Blocking, stock libcurl REST v1 adapter. Call off an engine's main thread.
// 基于原生 libcurl 的阻塞 REST v1 适配器；不要在游戏引擎主线程调用。
class RestClient {
public:
    using Credential = std::function<std::string(std::stop_token)>;

    // HTTPS is required except for explicit loopback; timeout applies to each HTTP transfer.
    // 除显式回环地址外必须使用 HTTPS；超时适用于每次 HTTP 传输。
    RestClient(std::string_view origin, Credential credential, std::chrono::milliseconds timeout);

    // Submit once. Retry manually only with the same key and canonical send request.
    // 只提交一次；手动重试必须保留原幂等键及相同规范化请求。
    SendReceipt SendMessage(const ChannelRoute&, std::string_view body, std::string_view key,
                            std::stop_token = {}) const;

    // Fetch one page; explicit follow-ups must keep the query used for the cursor.
    // 查询一页；显式请求续页时须保留生成游标的原查询条件。
    HistoryPage ListMessages(const ChannelRoute&, std::optional<std::uint32_t> page_size = {},
                             std::string_view page_token = {}, std::stop_token = {}) const;

private:
    struct Response {
        long status;
        std::string body;
    };

    Response Request(std::string path, std::optional<std::string> payload, std::string_view key,
                     long expected, std::size_t max_body, std::stop_token) const;
    std::string origin_;
    Credential credential_;
    long timeout_ms_;
};

} // namespace nexvox::rest
