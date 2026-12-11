#include "nexvox/rest_client.hpp"

#include <chrono>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

using namespace std::chrono_literals;
using namespace nexvox::rest;

template <typename F>
void Expect(F call, long status, std::string_view reason, std::string_view retry = "no_retry") {
    try { call(); }
    catch (const ApiError& error) {
        if (error.status() == status && error.reason() == reason && error.retry() == retry &&
            std::string_view(error.what()).find("synthetic private history authority diagnostic") == std::string_view::npos) return;
        throw;
    }
    throw std::runtime_error("Fixture did not return the expected public error.");
}

int main(int argc, char** argv) try {
    if (argc != 2) throw std::runtime_error("Invalid fixture inputs.");
    std::ifstream source(argv[1]);
    std::string origin, allowed, denied;
    if (!std::getline(source, origin) || !std::getline(source, allowed) || !std::getline(source, denied))
        throw std::runtime_error("Invalid fixture inputs.");
    const ChannelRoute scope{"tenant-a", "world-a", "chat"};
    const std::string body = "interop 原文 😀";
    constexpr auto key = "shared-replay-key";
    const RestClient client(origin, [&](std::stop_token) { return allowed; }, 3s);
    const RestClient restricted(origin, [&](std::stop_token) { return denied; }, 3s);
    const auto first = client.SendMessage(scope, body, key);
    const auto replay = client.SendMessage(scope, body, key);
    if (first.message_id != replay.message_id || first.milestones != std::vector{Milestone::accepted} ||
        first.milestones != replay.milestones) throw std::runtime_error("Replay changed receipt or lifecycle.");
    Expect([&] { client.SendMessage(scope, body + " mutated", key); }, 409, "conflict");
    Expect([&] { restricted.SendMessage(scope, body, key); }, 403, "permission_denied");
    auto foreign = scope;
    foreign.tenant_id = "absent-tenant";
    Expect([&] { client.SendMessage(foreign, body, key); }, 404, "not_found");
    const auto expectMessage = [](const HistoryPage& page, std::string_view id, std::string_view body, std::string_view at) {
        if (page.messages.size() != 1 || page.messages[0].message_id != id ||
            page.messages[0].body != body || page.messages[0].accepted_at != at)
            throw std::runtime_error("Missing exact history page.");
    };
    const auto page = client.ListMessages(scope, 1);
    expectMessage(page, "history-newer", "newer 😀", "2026-12-11T12:00:01.000000007Z");
    if (page.next_page_token.empty()) throw std::runtime_error("Missing history continuation.");
    const auto last = client.ListMessages(scope, 1, page.next_page_token);
    expectMessage(last, "history-older", "older 原文", "2026-12-11T12:00:00.000000007Z");
    if (!last.next_page_token.empty()) throw std::runtime_error("Unexpected history continuation.");
    Expect([&] { restricted.ListMessages(scope, 1, page.next_page_token); }, 403, "permission_denied");
    auto unavailable = scope;
    unavailable.channel_id = "history-unavailable-cpp";
    Expect([&] { client.ListMessages(unavailable, 1); }, 503, "unavailable", "retry_with_backoff");
    std::cout << first.message_id << '\n';
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
