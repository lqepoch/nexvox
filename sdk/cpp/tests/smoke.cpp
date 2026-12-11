#include "nexvox/rest_client.hpp"

#include <array>
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>
#include <utility>

namespace {

using namespace std::chrono_literals;
using namespace nexvox::rest;

void Check(bool condition, std::string_view failure) {
    if (!condition) throw std::runtime_error(std::string(failure));
}

template <typename Error, typename Work>
Error Throws(Work work) {
    try { work(); }
    catch (const Error& error) { return error; }
    throw std::runtime_error("Expected fixture operation to fail.");
}

} // namespace

int main(int argc, char** argv) try {
    Check(argc == 2, "Supply the synthetic loopback origin.");
    int acquired = 0;
    const auto credential = [&](std::stop_token) { ++acquired; return "synthetic.native.token"; };
    const RestClient client(argv[1], credential, 3s);
    const ChannelRoute chat{"tenant-a", "world-a", "chat"};
    auto route = chat;
    const auto receipt = client.SendMessage(chat, "原文😀", "send-01");
    Check(receipt.message_id == "stable-1" &&
          receipt.milestones == std::vector{Milestone::accepted}, "acceptance evidence mismatch");
    const auto first = client.ListMessages(chat, 20);
    Check(first.messages.size() == 1 && first.messages.front().body == "原文😀" &&
          first.messages.front().accepted_at == "2026-12-11T12:00:00.000000007Z" &&
          first.next_page_token == "opaque.page_2", "history pagination or wire precision mismatch");
    const auto end = client.ListMessages(chat, 20, first.next_page_token);
    Check(end.messages.empty() && end.next_page_token.empty(), "invalid final page");
    Check(acquired == 3, "unexpected replay or hidden page fetch");

    route.channel_id = "outage";
    const auto outage = Throws<ApiError>([&] { client.SendMessage(route, "body", "send-01"); });
    Check(outage.status() == 503 && outage.reason() == "unavailable" &&
          outage.retry() == "retry_with_backoff" && acquired == 4, "outage escaped mapping or retried mutation");

    for (auto id : {"absent", "concealed"}) {
        route.channel_id = id;
        const auto error = Throws<ApiError>([&] { client.ListMessages(route); });
        Check(error.status() == 404 && error.reason() == "not_found" && error.retry() == "no_retry",
              "404 did not preserve concealment");
    }

    for (auto id : {"duplicate", "false-evidence", "oversized", "deep"}) {
        route.channel_id = id;
        Throws<ProtocolError>([&] { client.SendMessage(route, "body", "send-01"); });
    }
    for (auto id : {"redirect", "invalid-date"}) {
        route.channel_id = id;
        Throws<ProtocolError>([&] { client.ListMessages(route); });
    }
    const auto checkpoint = acquired;

    for (auto bad : {"", "a/b", "a%2Fb", "a\n", "a.b"}) {
        Throws<std::invalid_argument>([&] { client.SendMessage(chat, "body", bad); });
        auto invalid = chat;
        invalid.tenant_id = bad;
        Throws<std::invalid_argument>([&] { client.ListMessages(invalid); });
    }
    Throws<std::invalid_argument>([&] { client.ListMessages(chat, 1, "a/b"); });
    Throws<std::invalid_argument>([&] { client.SendMessage(chat, std::string(3000, '<'), "send-01"); });
    Throws<std::invalid_argument>([&] { client.SendMessage(chat, std::string(1, static_cast<char>(0xff)), "send-01"); });
    Throws<std::invalid_argument>([&] { RestClient bad("http://api.example.invalid", credential, 1s); });
    Throws<std::invalid_argument>([&] { RestClient bad("https://user:pass@api.example.invalid", credential, 1s); });

    std::stop_source canceled;
    canceled.request_stop();
    Check(Throws<TransportError>([&] { client.ListMessages(chat, {}, {}, canceled.get_token()); }).canceled(),
          "pre-canceled request was not recognized");
    Check(acquired == checkpoint, "invalid or pre-canceled request invoked credential acquisition");
    std::stop_source during_auth;
    RestClient auth_cancel(argv[1], [&](std::stop_token) { during_auth.request_stop(); return "synthetic.native.token"; }, 1s);
    Check(Throws<TransportError>([&] { auth_cancel.ListMessages(chat, {}, {}, during_auth.get_token()); }).canceled(),
          "canceled credential acquisition submitted a request");
    route.channel_id = "slow";
    RestClient timeout(argv[1], credential, 40ms);
    Check(!Throws<TransportError>([&] { timeout.ListMessages(route); }).canceled(),
          "timeout conflated with caller cancellation");
    std::cout << "NexVox C++20 REST localhost, strict JSON, privacy, timeout and no-replay checks passed.\n";
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
