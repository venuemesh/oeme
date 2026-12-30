// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/admin.hpp"
#include "oeme/app/lifecycle_log.hpp"
#include "oeme/client/client.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/wire/admin.hpp"

#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::app {
namespace {

using namespace std::chrono_literals;

constexpr std::chrono::seconds kWait{30};
constexpr auto kSuccess = static_cast<std::int32_t>(core::CommandResultCode::SUCCESS);
constexpr auto kAccepted = static_cast<std::int32_t>(core::CommandResultCode::ACCEPTED);

std::string text_of(const std::filesystem::path& path) {
    std::ifstream in{path, std::ios::binary};
    return {std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
}

std::string numbered_lines(std::size_t lines, std::size_t width) {
    std::string text;
    text.reserve(lines * width);
    for (std::size_t i = 0; i < lines; ++i) {
        std::string line = "line " + std::to_string(i) + " ";
        line.resize(width - 1, 'x');
        text += line + "\n";
    }
    return text;
}

std::vector<std::byte> request_frame(const wire::AdminRequest& request,
                                     std::string_view text = {}) {
    std::vector<std::byte> frame(sizeof(wire::Header) + sizeof(wire::AdminRequest) + text.size());
    wire::put_with_text(frame.data(), request, text);
    return frame;
}

struct Part {
    wire::AdminResult head;
    std::string text;
};

std::vector<Part> parts_of(client::Connection& connection) {
    std::vector<Part> parts;
    while (true) {
        const auto frame = connection.next(kWait);
        if (!frame) {
            return parts;
        }
        const auto result = wire::as_with_text<wire::AdminResult>(*frame);
        if (!result) {
            ADD_FAILURE() << "a frame that is not an ADMIN_RESULT";
            return parts;
        }
        parts.push_back(Part{.head = result->head, .text = std::string{result->text}});
        if ((result->head.flags & wire::kAdminMore) == 0) {
            return parts;
        }
    }
}

class Channel : public ::testing::Test {
protected:
    test::TempFolder folder{"admin_channel"};
    std::filesystem::path log_path = folder.path() / "log";
    std::FILE* sink = std::fopen(log_path.c_str(), "a");
    LifecycleLog log{"admin", sink};
    core::PipelinedExchangeCore core;
    std::unique_ptr<AdminServer> admin;
    std::string sessions_text;

    void SetUp() override {
        ASSERT_NE(sink, nullptr);
        core.set_results_handler([](const core::OrderCommand&, const core::EventPoolView&) {});
        core.start();
    }

    void TearDown() override {
        admin.reset();
        core.stop();
        std::fclose(sink);
    }

    [[nodiscard]] std::string socket(std::string_view name = "admin.sock") const {
        return (folder.path() / std::string{name}).string();
    }

    [[nodiscard]] std::unique_ptr<AdminServer> started(std::string_view name = "admin.sock") {
        auto server = std::make_unique<AdminServer>(socket(name), core, log, nullptr);
        server->on(wire::AdminAction::SESSIONS,
                   [this](const wire::AdminRequest& request, std::string_view) {
                       std::string text = sessions_text;
                       if (request.value == 1 && !text.empty()) {
                           text.pop_back();
                       }
                       return std::pair{kSuccess, text};
                   });
        std::string error;
        EXPECT_TRUE(server->start(error)) << error;
        return server;
    }

    [[nodiscard]] std::unique_ptr<client::Connection> open() const {
        std::string error;
        auto connection = client::Connection::open_local(socket(), error);
        EXPECT_NE(connection, nullptr) << error;
        return connection;
    }

    [[nodiscard]] std::optional<client::AdminAnswer> ask(wire::AdminRequest request,
                                                         std::string_view text = {}) const {
        std::string error;
        auto answer = client::ask_admin(socket(), request, text, kWait, error);
        EXPECT_TRUE(answer.has_value()) << error;
        return answer;
    }

    [[nodiscard]] std::size_t logged(std::string_view event,
                                     std::string_view part = {},
                                     std::chrono::milliseconds wait = kWait) const {
        const std::string needle = "\"event\":\"" + std::string{event} + "\"";
        const auto deadline = std::chrono::steady_clock::now() + wait;
        while (true) {
            std::size_t found = 0;
            const std::string text = text_of(log_path);
            for (std::size_t begin = 0; begin < text.size();) {
                std::size_t end = text.find('\n', begin);
                end = end == std::string::npos ? text.size() : end;
                const std::string_view line{text.data() + begin, end - begin};
                if (line.find(needle) != std::string_view::npos
                    && line.find(part) != std::string_view::npos) {
                    ++found;
                }
                begin = end + 1;
            }
            if (found > 0 || std::chrono::steady_clock::now() >= deadline) {
                return found;
            }
            std::this_thread::sleep_for(10ms);
        }
    }
};

TEST_F(Channel, ALongAnswerComesInFramesOfWholeLinesEachButTheLastMarkedMore) {
    // 10,000 bytes: three frames.
    sessions_text = numbered_lines(200, 50);
    admin = started();
    auto connection = open();
    ASSERT_NE(connection, nullptr);
    ASSERT_TRUE(connection->send(
        request_frame(wire::AdminRequest{.request = 31, .action = wire::AdminAction::SESSIONS})));
    const std::vector<Part> parts = parts_of(*connection);
    ASSERT_EQ(parts.size(), 3U);
    std::string whole;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        const Part& part = parts[i];
        EXPECT_EQ(part.head.request, 31U) << i;
        EXPECT_EQ(part.head.result, kSuccess) << i;
        EXPECT_LE(part.text.size(), wire::kMaxAdminText) << i;
        EXPECT_EQ(part.text.back(), '\n') << "frame " << i << " ends mid-line";
        EXPECT_EQ(part.head.flags, i + 1 < parts.size() ? wire::kAdminMore : wire::kAdminLast) << i;
        whole += part.text;
    }
    EXPECT_EQ(whole, sessions_text);

    const std::optional<client::AdminAnswer> answer =
        ask(wire::AdminRequest{.request = 32, .action = wire::AdminAction::SESSIONS});
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(answer->result, kSuccess);
    EXPECT_EQ(answer->text, sessions_text);
}

TEST_F(Channel, AShortAnswerIsOneFrameMarkedLast) {
    sessions_text = "session 1 account 100 not connected\n";
    admin = started();
    auto connection = open();
    ASSERT_NE(connection, nullptr);
    ASSERT_TRUE(connection->send(
        request_frame(wire::AdminRequest{.request = 5, .action = wire::AdminAction::SESSIONS})));
    const std::vector<Part> parts = parts_of(*connection);
    ASSERT_EQ(parts.size(), 1U);
    EXPECT_EQ(parts[0].head.flags, wire::kAdminLast);
    EXPECT_EQ(parts[0].text, sessions_text);
}

TEST_F(Channel, ALineLongerThanAFrameIsCutAtTheFramesEndAndContinued) {
    sessions_text = std::string(5'000, 'y') + "\nthe end\n";
    admin = started();
    auto connection = open();
    ASSERT_NE(connection, nullptr);
    ASSERT_TRUE(connection->send(
        request_frame(wire::AdminRequest{.request = 6, .action = wire::AdminAction::SESSIONS})));
    const std::vector<Part> parts = parts_of(*connection);
    ASSERT_EQ(parts.size(), 2U);
    EXPECT_EQ(parts[0].text.size(), wire::kMaxAdminText);
    EXPECT_EQ(parts[0].head.flags, wire::kAdminMore);
    EXPECT_EQ(parts[1].head.flags, wire::kAdminLast);
    EXPECT_EQ(parts[0].text + parts[1].text, sessions_text);
}

TEST_F(Channel, AnAnswerPastItsRoomIsCutAtAWholeLineAndCountsTheLinesCut) {
    constexpr std::size_t kLines = 30'000;
    sessions_text = numbered_lines(kLines, 20);
    admin = started();
    for (const std::int64_t without_last_newline : {0, 1}) {
        const std::optional<client::AdminAnswer> answer = ask(wire::AdminRequest{
            .request = 7, .action = wire::AdminAction::SESSIONS, .value = without_last_newline});
        ASSERT_TRUE(answer.has_value());
        const std::string& text = answer->text;
        EXPECT_LE(text.size(), AdminServer::kMostAnswer) << without_last_newline;
        EXPECT_GT(text.size(), AdminServer::kMostAnswer - 100) << without_last_newline;
        EXPECT_EQ(text.rfind("line 0 ", 0), 0U);
        const auto shown = static_cast<std::size_t>(std::ranges::count(text, '\n')) - 1;
        EXPECT_NE(text.find("x\n... " + std::to_string(kLines - shown) + " more lines\n"),
                  std::string::npos)
            << without_last_newline << ": " << text.substr(text.size() - 80);
        EXPECT_EQ(text.back(), '\n');
    }
}

TEST_F(Channel, AClientThatSendsHalfARequestIsClosedAfterTheTimeoutAndTheNextIsAnswered) {
    sessions_text = "one line\n";
    admin = started();
    admin->set_client_timeout(300ms);
    auto half = open();
    ASSERT_NE(half, nullptr);
    const std::vector<std::byte> frame =
        request_frame(wire::AdminRequest{.action = wire::AdminAction::SESSIONS});
    ASSERT_TRUE(half->send(std::span<const std::byte>{frame}.first(10)));
    auto silent = open();
    ASSERT_NE(silent, nullptr);
    const auto began = std::chrono::steady_clock::now();
    EXPECT_FALSE(half->next(kWait).has_value());
    EXPECT_TRUE(half->closed()) << "the half request was not let go";
    EXPECT_FALSE(silent->next(kWait).has_value());
    EXPECT_TRUE(silent->closed()) << "a connection that sent nothing was not let go";
    EXPECT_GE(std::chrono::steady_clock::now() - began, 250ms) << "closed before its time";
    EXPECT_GE(logged("admin_client_dropped", "no whole request within admin.client_timeout_ms"),
              1U);
    const std::optional<client::AdminAnswer> answer =
        ask(wire::AdminRequest{.action = wire::AdminAction::SESSIONS});
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(answer->text, "one line\n");
}

TEST_F(Channel, AClientThatAsksWithinTheTimeoutEachTimeIsNeverClosed) {
    sessions_text = "one line\n";
    admin = started();
    admin->set_client_timeout(300ms);
    auto connection = open();
    ASSERT_NE(connection, nullptr);
    for (std::uint64_t request = 1; request <= 12; ++request) {
        std::this_thread::sleep_for(100ms);
        ASSERT_TRUE(connection->send(request_frame(
            wire::AdminRequest{.request = request, .action = wire::AdminAction::SESSIONS})));
        const std::vector<Part> parts = parts_of(*connection);
        ASSERT_EQ(parts.size(), 1U)
            << "request " << request << ": closed after " << request * 100 << " ms";
        EXPECT_EQ(parts[0].head.request, request);
    }
    EXPECT_EQ(logged("admin_client_dropped", {}, 0ms), 0U);
}

TEST_F(Channel, AClientThatDoesNotReadItsAnswersIsClosedAndTheChannelGoesOn) {
    // Four 256 KiB answers are more than a Unix socket holds unread.
    sessions_text = numbered_lines(30'000, 20);
    admin = started();
    admin->set_client_timeout(300ms);
    auto stuck = open();
    ASSERT_NE(stuck, nullptr);
    for (std::uint64_t request = 1; request <= 4; ++request) {
        ASSERT_TRUE(stuck->send(request_frame(
            wire::AdminRequest{.request = request, .action = wire::AdminAction::SESSIONS})));
    }
    EXPECT_GE(logged("admin_client_dropped", "did not take its answer within"), 1U)
        << text_of(log_path);
    const std::optional<client::AdminAnswer> answer =
        ask(wire::AdminRequest{.action = wire::AdminAction::SESSIONS});
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(answer->result, kSuccess);
}

TEST_F(Channel, AStopDoesNotWaitForAClientThatDoesNotRead) {
    sessions_text = numbered_lines(30'000, 20);
    admin = started();
    auto stuck = open();
    ASSERT_NE(stuck, nullptr);
    for (std::uint64_t request = 1; request <= 4; ++request) {
        ASSERT_TRUE(stuck->send(request_frame(
            wire::AdminRequest{.request = request, .action = wire::AdminAction::SESSIONS})));
    }
    std::this_thread::sleep_for(500ms);
    const auto began = std::chrono::steady_clock::now();
    admin->stop();
    EXPECT_LT(std::chrono::steady_clock::now() - began, 2s) << "the stop waited for the client";
    EXPECT_EQ(logged("admin_client_dropped", "the node is stopping", 0ms), 1U) << text_of(log_path);
}

TEST_F(Channel, TheSeventeenthConnectionIsClosedAsItComesAndRoomIsMadeByOneLeaving) {
    sessions_text = "one line\n";
    admin = started();
    std::vector<std::unique_ptr<client::Connection>> held;
    for (std::uint64_t i = 0; i < AdminServer::kMostClients; ++i) {
        held.push_back(open());
        ASSERT_NE(held.back(), nullptr);
        ASSERT_TRUE(held.back()->send(request_frame(
            wire::AdminRequest{.request = i, .action = wire::AdminAction::SESSIONS})));
        ASSERT_EQ(parts_of(*held.back()).size(), 1U) << i;
    }
    auto one_more = open();
    ASSERT_NE(one_more, nullptr);
    EXPECT_FALSE(one_more->next(kWait).has_value());
    EXPECT_TRUE(one_more->closed()) << "a seventeenth connection was held";
    EXPECT_EQ(logged("admin_connection_refused", "\"connections\":16"), 1U) << text_of(log_path);

    held.front()->close();
    std::this_thread::sleep_for(300ms);
    auto again = open();
    ASSERT_NE(again, nullptr);
    ASSERT_TRUE(again->send(
        request_frame(wire::AdminRequest{.request = 99, .action = wire::AdminAction::SESSIONS})));
    const std::vector<Part> parts = parts_of(*again);
    ASSERT_EQ(parts.size(), 1U) << "no room after a connection left";
    EXPECT_EQ(parts[0].head.request, 99U);
}

TEST_F(Channel, AChannelStartedAgainDoesNotHandOutTheCookiesOfTheOneBefore) {
    const auto ticket_of = [this](std::string_view name) -> std::int64_t {
        std::unique_ptr<AdminServer> server = started(name);
        std::string error;
        const std::optional<client::AdminAnswer> answer =
            client::ask_admin(socket(name),
                              wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE_NOWAIT,
                                                 .uid = 100,
                                                 .value = 1,
                                                 .transaction = 1,
                                                 .currency = 15},
                              {}, kWait, error);
        server->stop();
        if (!answer.has_value() || answer->result != kAccepted) {
            ADD_FAILURE() << error << (answer.has_value() ? answer->text : std::string{});
            return 0;
        }
        const std::size_t at = answer->text.find(" ticket ");
        return at == std::string::npos ? 0 : std::stoll(answer->text.substr(at + 8));
    };
    const std::int64_t first = ticket_of("first.sock");
    std::this_thread::sleep_for(5ms);
    const std::int64_t second = ticket_of("second.sock");
    ASSERT_LT(first, 0);
    ASSERT_LT(second, 0);
    EXPECT_LT(second, first) << "the second run began where the first did, or before it";
    EXPECT_LT(first, -2) << "the count began at the old -2";
}

} // namespace
} // namespace oeme::app
