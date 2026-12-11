#include "nexvox/rest_client.hpp"

#include <algorithm>
#include <array>
#include <climits>
#include <limits>
#include <memory>
#include <string_view>
#include <unordered_set>
#include <utility>

#include <curl/curl.h>
#include <nlohmann/json.hpp>

static_assert(LIBCURL_VERSION_NUM >= 0x075500, "libcurl 7.85 or higher is required");
static_assert(NLOHMANN_JSON_VERSION_MAJOR == 3 && NLOHMANN_JSON_VERSION_MINOR == 12 &&
              NLOHMANN_JSON_VERSION_PATCH == 0, "verified nlohmann/json 3.12.0 is required");

namespace nexvox::rest {
namespace {

using Json = nlohmann::json;
constexpr std::size_t input_max = 16 * 1024;
constexpr std::size_t escaped_max = input_max - 256;
constexpr std::size_t small_response_max = 64 * 1024;
constexpr std::size_t history_response_max = 16 * 1024 * 1024;

struct CurlGlobal {
    CURLcode status = curl_global_init(CURL_GLOBAL_DEFAULT);
    ~CurlGlobal() { if (status == CURLE_OK) curl_global_cleanup(); }
};

void RequireCurl() {
    static const CurlGlobal global;
    if (global.status != CURLE_OK) throw TransportError(false);
}

template <typename T>
void Set(CURL* easy, CURLoption key, T value) {
    if (curl_easy_setopt(easy, key, value) != CURLE_OK) throw TransportError(false);
}

bool AlphaNum(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9');
}

bool IsID(std::string_view value) {
    return !value.empty() && value.size() <= 128 &&
        std::ranges::all_of(value, [](char c) { return AlphaNum(c) || c == '-' || c == '_'; });
}

bool IsCursor(std::string_view value) {
    return value.size() <= 2048 && std::ranges::all_of(value, [](char c) {
        return AlphaNum(c) || std::string_view("-._~").find(c) != std::string_view::npos;
    });
}

bool IsBearer(std::string_view value) {
    if (value.empty() || value.size() > input_max) return false;
    while (!value.empty() && value.back() == '=') value.remove_suffix(1);
    return !value.empty() && std::ranges::all_of(value, [](char c) {
        return AlphaNum(c) || std::string_view("-._~+/").find(c) != std::string_view::npos;
    });
}

std::string Path(const ChannelRoute& route) {
    if (!IsID(route.tenant_id) || !IsID(route.world_id) || !IsID(route.channel_id))
        throw std::invalid_argument("Invalid world-local channel ID.");
    return "/v1/tenants/" + route.tenant_id + "/worlds/" + route.world_id + "/channels/" + route.channel_id + "/messages";
}

std::string Origin(std::string_view raw) {
    if (raw.empty() || raw.size() > 2048 ||
        raw.find_first_of("?#\r\n\t ") != std::string_view::npos ||
        raw.find('\0') != std::string_view::npos)
        throw std::invalid_argument("Expected a secure origin without credentials or route.");
    const std::string value(raw);
    std::unique_ptr<CURLU, decltype(&curl_url_cleanup)> url(curl_url(), &curl_url_cleanup);
    if (!url) throw TransportError(false);
    if (curl_url_set(url.get(), CURLUPART_URL, value.c_str(), CURLU_DISALLOW_USER) != CURLUE_OK)
        throw std::invalid_argument("Expected a secure origin without credentials or route.");
    auto part = [&](CURLUPart field) {
        char* data = nullptr;
        if (curl_url_get(url.get(), field, &data, 0) != CURLUE_OK)
            throw std::invalid_argument("Malformed origin.");
        std::unique_ptr<char, decltype(&curl_free)> owned(data, &curl_free);
        return std::string(owned.get());
    };
    const auto scheme = part(CURLUPART_SCHEME);
    const auto host = part(CURLUPART_HOST);
    const bool local = host == "127.0.0.1" || host == "::1" || host == "[::1]" || host == "localhost";
    if (part(CURLUPART_PATH) != "/" || (scheme != "https" && !(scheme == "http" && local)))
        throw std::invalid_argument("Use an HTTPS origin or HTTP on loopback.");
    auto normalized = part(CURLUPART_URL);
    if (normalized.empty() || normalized.back() != '/') throw std::invalid_argument("Malformed origin.");
    normalized.pop_back();
    return normalized;
}

std::string Body(std::string_view value) {
    if (value.size() > input_max) throw std::invalid_argument("Message exceeds the REST send budget.");
    try {
        auto encoded = Json(value).dump();
        std::size_t escaped_size = encoded.size();
        // Apply the receiver's conservative HTML and line-separator escaping budget.
        // 按接收方的保守规则计算 HTML 字符和行分隔符的转义额度。
        for (std::size_t i = 0; i < encoded.size(); ++i) {
            const auto c = encoded[i];
            if (c == '<' || c == '>' || c == '&') escaped_size += 5;
            if (i + 2 < encoded.size() && static_cast<unsigned char>(c) == 0xe2 &&
                static_cast<unsigned char>(encoded[i + 1]) == 0x80 &&
                (static_cast<unsigned char>(encoded[i + 2]) == 0xa8 ||
                 static_cast<unsigned char>(encoded[i + 2]) == 0xa9)) escaped_size += 3;
        }
        std::string body = "{\"body\":" + encoded + "}";
        if (escaped_size > escaped_max || body.size() > input_max)
            throw std::invalid_argument("Message exceeds the REST send budget.");
        return body;
    } catch (const Json::exception&) {
        throw std::invalid_argument("Invalid UTF-8 message text.");
    }
}

struct Headers {
    curl_slist* head = nullptr;
    ~Headers() { curl_slist_free_all(head); }
    void Add(std::string_view line) {
        const std::string owned(line);
        auto* next = curl_slist_append(head, owned.c_str());
        if (!next) throw TransportError(false);
        head = next;
    }
};

struct Buffer {
    std::size_t limit;
    std::string body;
    bool oversized = false;
};

std::size_t Write(char* data, std::size_t size, std::size_t count, void* arg) noexcept {
    auto& buffer = *static_cast<Buffer*>(arg);
    if (size != 0 && count > std::numeric_limits<std::size_t>::max() / size) {
        buffer.oversized = true;
        return 0;
    }
    const auto length = size * count;
    if (length > buffer.limit - buffer.body.size()) {
        buffer.oversized = true;
        return 0;
    }
    try {
        buffer.body.append(data, length);
        return length;
    } catch (...) {
        return 0;
    }
}

int Progress(void* arg, curl_off_t, curl_off_t, curl_off_t, curl_off_t) noexcept {
    return static_cast<const std::stop_token*>(arg)->stop_requested() ? 1 : 0;
}

bool JsonMedia(const char* value) {
    if (!value) return false;
    auto media = std::string_view(value);
    media = media.substr(0, media.find(';'));
    while (!media.empty() && (media.back() == ' ' || media.back() == '\t')) media.remove_suffix(1);
    std::string lower(media);
    std::ranges::transform(lower, lower.begin(), [](char c) {
        return c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : c;
    });
    return lower == "application/json";
}

Json Parse(std::string_view raw) {
    // Use the upstream parser, with a bound on nesting and explicit duplicate-key rejection.
    // 使用上游解析器，限制嵌套深度并拒绝重复键。
    std::vector<std::unordered_set<std::string>> keys;
    auto policy = [&](int depth, Json::parse_event_t event, Json& value) {
        if (depth > 32) throw ProtocolError();
        switch (event) {
        case Json::parse_event_t::object_start: keys.emplace_back(); break;
        case Json::parse_event_t::object_end: keys.pop_back(); break;
        case Json::parse_event_t::key:
            if (keys.empty() || !keys.back().insert(value.get<std::string>()).second) throw ProtocolError();
            break;
        default: break;
        }
        return true;
    };
    try {
        return Json::parse(raw, policy);
    } catch (const Json::exception&) {
        throw ProtocolError();
    }
}

void Shape(const Json& obj, std::initializer_list<std::string_view> required,
           std::initializer_list<std::string_view> optional = {}) {
    if (!obj.is_object()) throw ProtocolError();
    for (auto name : required) if (!obj.contains(name)) throw ProtocolError();
    for (const auto& prop : obj.items())
        if (std::ranges::find(required, prop.key()) == required.end() &&
            std::ranges::find(optional, prop.key()) == optional.end()) throw ProtocolError();
}

std::string String(const Json& obj, std::string_view name) {
    if (!obj.contains(name) || !obj.at(name).is_string()) throw ProtocolError();
    return obj.at(name).get<std::string>();
}

void CheckError(long status, const Json& obj, bool send) {
    std::string_view reason, retry = "no_retry";
    switch (status) {
    case 400: reason = "invalid_request"; break;
    case 401: reason = "unauthenticated"; break;
    case 403: reason = "permission_denied"; break;
    case 404: reason = "not_found"; break;
    case 409: if (!send) throw ProtocolError(); reason = "conflict"; break;
    case 429: reason = "resource_exhausted"; retry = "retry_with_hint"; break;
    case 500: reason = "internal"; break;
    case 503: reason = "unavailable"; retry = "retry_with_backoff"; break;
    default: throw ProtocolError();
    }
    Shape(obj, {"reason", "retry"});
    if (String(obj, "reason") != reason || String(obj, "retry") != retry) throw ProtocolError();
    throw ApiError(status, reason, retry);
}

SendReceipt Receipt(const Json& obj) {
    Shape(obj, {"messageId", "milestones"});
    SendReceipt result{String(obj, "messageId"), {}};
    const auto& values = obj.at("milestones");
    if (!IsID(result.message_id) || !values.is_array() || values.size() > 5) throw ProtocolError();
    constexpr std::array<std::string_view, 5> names{
        "DELIVERY_MILESTONE_ACCEPTED", "DELIVERY_MILESTONE_PERSISTED", "DELIVERY_MILESTONE_PUBLISHED",
        "DELIVERY_MILESTONE_DELIVERED", "DELIVERY_MILESTONE_READ",
    };
    for (const auto& value : values) {
        if (!value.is_string()) throw ProtocolError();
        const auto found = std::ranges::find(names, value.get<std::string>());
        if (found == names.end()) throw ProtocolError();
        const auto milestone = static_cast<Milestone>(found - names.begin());
        if (std::ranges::find(result.milestones, milestone) != result.milestones.end()) throw ProtocolError();
        result.milestones.push_back(milestone);
    }
    if (std::ranges::find(result.milestones, Milestone::accepted) == result.milestones.end()) throw ProtocolError();
    return result;
}

bool Timestamp(std::string_view value) {
    if (value.size() < 20 || value.size() > 30 || value.back() != 'Z' || value[4] != '-' ||
        value[7] != '-' || value[10] != 'T' || value[13] != ':' || value[16] != ':') return false;
    auto digits = [](std::string_view s) {
        return !s.empty() && std::ranges::all_of(s, [](char c) { return c >= '0' && c <= '9'; });
    };
    auto read = [&](std::size_t index, std::size_t n) {
        const auto part = value.substr(index, n);
        if (!digits(part)) return -1;
        int result = 0;
        for (char c : part) result = result * 10 + c - '0';
        return result;
    };
    if (value.size() > 20 && (value[19] != '.' || !digits(value.substr(20, value.size() - 21)))) return false;
    const int y = read(0, 4), m = read(5, 2), d = read(8, 2);
    const int h = read(11, 2), minute = read(14, 2), second = read(17, 2);
    return y >= 0 && m >= 1 && d >= 1 && h >= 0 && h <= 23 && minute >= 0 && minute <= 59 &&
        second >= 0 && second <= 59 && std::chrono::year_month_day(
            std::chrono::year(y), std::chrono::month(static_cast<unsigned>(m)), std::chrono::day(static_cast<unsigned>(d))).ok();
}

HistoryPage History(const Json& obj, std::optional<std::uint32_t> size, std::string_view prior) {
    Shape(obj, {"messages"}, {"nextPageToken"});
    HistoryPage page{{}, obj.contains("nextPageToken") ? String(obj, "nextPageToken") : ""};
    const auto& values = obj.at("messages");
    if (!IsCursor(page.next_page_token) || (!page.next_page_token.empty() && page.next_page_token == prior) ||
        !values.is_array() || (size && *size != 0 && values.size() > *size)) throw ProtocolError();
    for (const auto& value : values) {
        Shape(value, {"messageId", "body", "acceptedAt"});
        auto record = HistoryMessage{String(value, "messageId"), String(value, "body"), String(value, "acceptedAt")};
        if (!IsID(record.message_id) || !Timestamp(record.accepted_at)) throw ProtocolError();
        page.messages.push_back(std::move(record));
    }
    return page;
}

} // namespace

ApiError::ApiError(long status, std::string_view reason, std::string_view retry)
    : std::runtime_error(std::string(reason)), status_(status), retry_(retry) {}

ProtocolError::ProtocolError() : std::runtime_error("Unexpected NexVox response.") {}

TransportError::TransportError(bool canceled)
    : std::runtime_error(canceled ? "NexVox request canceled." : "NexVox transport unavailable."), canceled_(canceled) {}

RestClient::RestClient(std::string_view origin, Credential credential, std::chrono::milliseconds timeout)
    : credential_(std::move(credential)), timeout_ms_(0) {
    if (!credential_ || timeout.count() <= 0 || timeout.count() > LONG_MAX)
        throw std::invalid_argument("A credential provider and positive transfer budget are required.");
    RequireCurl();
    origin_ = Origin(origin);
    timeout_ms_ = static_cast<long>(timeout.count());
}

SendReceipt RestClient::SendMessage(const ChannelRoute& route, std::string_view body, std::string_view key,
                                    std::stop_token stop) const {
    if (!IsID(key)) throw std::invalid_argument("Invalid idempotency key.");
    const auto response = Request(Path(route), Body(body), key, 202, small_response_max, stop);
    const auto value = Parse(response.body);
    if (response.status != 202) CheckError(response.status, value, true);
    return Receipt(value);
}

HistoryPage RestClient::ListMessages(const ChannelRoute& route, std::optional<std::uint32_t> size,
                                     std::string_view cursor, std::stop_token stop) const {
    if (!IsCursor(cursor)) throw std::invalid_argument("Invalid page token.");
    auto path = Path(route);
    if (size) path += "?pageSize=" + std::to_string(*size);
    if (!cursor.empty()) {
        path += size ? "&pageToken=" : "?pageToken=";
        path += cursor;
    }
    const auto response = Request(std::move(path), {}, {}, 200, history_response_max, stop);
    const auto value = Parse(response.body);
    if (response.status != 200) CheckError(response.status, value, false);
    return History(value, size, cursor);
}

RestClient::Response RestClient::Request(std::string path, std::optional<std::string> payload,
                                        std::string_view key, long expected, std::size_t max_body,
                                        std::stop_token stop) const {
    if (stop.stop_requested()) throw TransportError(true);
    auto token = credential_(stop);
    if (stop.stop_requested()) throw TransportError(true);
    if (!IsBearer(token)) throw std::invalid_argument("Invalid bearer credential.");
    const auto full_url = origin_ + path;
    Headers headers;
    headers.Add("Accept: application/json");
    headers.Add("Cache-Control: no-store");
    headers.Add("Authorization: Bearer " + token);
    Buffer buffer{max_body, {}, false};
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> easy(curl_easy_init(), &curl_easy_cleanup);
    if (!easy) throw TransportError(false);
    Set(easy.get(), CURLOPT_URL, full_url.c_str());
    Set(easy.get(), CURLOPT_PROTOCOLS_STR, "http,https");
    Set(easy.get(), CURLOPT_PROXY, "");
    Set(easy.get(), CURLOPT_NETRC, static_cast<long>(CURL_NETRC_IGNORED));
    Set(easy.get(), CURLOPT_FOLLOWLOCATION, 0L);
    Set(easy.get(), CURLOPT_UNRESTRICTED_AUTH, 0L);
    Set(easy.get(), CURLOPT_SSL_VERIFYPEER, 1L);
    Set(easy.get(), CURLOPT_SSL_VERIFYHOST, 2L);
    Set(easy.get(), CURLOPT_NOSIGNAL, 1L);
    Set(easy.get(), CURLOPT_TIMEOUT_MS, timeout_ms_);
    Set(easy.get(), CURLOPT_CONNECTTIMEOUT_MS, std::min(timeout_ms_, 3000L));
    Set(easy.get(), CURLOPT_WRITEFUNCTION, Write);
    Set(easy.get(), CURLOPT_WRITEDATA, &buffer);
    Set(easy.get(), CURLOPT_NOPROGRESS, 0L);
    Set(easy.get(), CURLOPT_XFERINFOFUNCTION, Progress);
    Set(easy.get(), CURLOPT_XFERINFODATA, &stop);
    if (payload) {
        headers.Add("Content-Type: application/json");
        headers.Add("Idempotency-Key: " + std::string(key));
        Set(easy.get(), CURLOPT_POST, 1L);
        Set(easy.get(), CURLOPT_POSTFIELDS, payload->data());
        Set(easy.get(), CURLOPT_POSTFIELDSIZE, static_cast<long>(payload->size()));
    }
    Set(easy.get(), CURLOPT_HTTPHEADER, headers.head);
    const auto completed = curl_easy_perform(easy.get());
    if (stop.stop_requested()) throw TransportError(true);
    if (buffer.oversized) throw ProtocolError();
    if (completed != CURLE_OK) throw TransportError(false);
    long status = 0;
    char* media = nullptr;
    if (curl_easy_getinfo(easy.get(), CURLINFO_RESPONSE_CODE, &status) != CURLE_OK ||
        curl_easy_getinfo(easy.get(), CURLINFO_CONTENT_TYPE, &media) != CURLE_OK || !JsonMedia(media) ||
        (status != expected && buffer.body.size() > small_response_max)) throw ProtocolError();
    return {status, std::move(buffer.body)};
}

} // namespace nexvox::rest
