// SPDX-License-Identifier: Apache-2.0

#include "oeme/journal/journal_tool.hpp"

#include "oeme/config/config_file.hpp"
#include "oeme/core/common/crc32.hpp"
#include "oeme/core/common/wall_clock.hpp"
#include "oeme/core/persistence/journal.hpp"

#include "support/running_node.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

namespace oeme::journal {
namespace {

using core::OrderCommandType;

constexpr std::int32_t kSymbol = 240;
constexpr std::int64_t kSeller = 100;
constexpr std::int64_t kBuyer = 101;
constexpr std::int64_t kHolder = 102;
constexpr std::uint32_t kOperator = 31;
/// 2026-12-25T10:03:00Z.
constexpr std::int64_t kTenOhThree = 1'798'192'980'000'000'000;
constexpr std::int64_t kSecond = 1'000'000'000;

config::ReferenceData reference() {
    config::ReferenceData data;
    config::ReferenceSymbol spot;
    spot.spec = core::CoreSymbolSpecification{.base_scale_k = 1,
                                              .quote_scale_k = 1,
                                              .taker_fee = 2,
                                              .maker_fee = 1,
                                              .symbol_id = kSymbol,
                                              .base_currency = 11,
                                              .quote_currency = 15};
    data.symbols.push_back(spot);
    data.accounts.push_back(config::ReferenceAccounts{.uid = 100, .count = 4});
    for (const std::int32_t currency : {11, 15}) {
        data.deposits.push_back(config::ReferenceDeposit{
            .uid = 100, .count = 4, .currency = currency, .amount = 1'000'000});
    }
    return data;
}

core::OrderCommand place(std::int64_t uid,
                         std::int64_t order,
                         core::OrderAction side,
                         std::int64_t price,
                         std::int64_t size,
                         std::int32_t session,
                         std::int64_t client_seq,
                         std::int64_t time) {
    core::OrderCommand cmd;
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.uid = uid;
    cmd.symbol = kSymbol;
    cmd.order_id = order;
    cmd.action = side;
    cmd.price = price;
    cmd.reserve_bid_price = side == core::OrderAction::BID ? price : 0;
    cmd.size = size;
    cmd.session_id = session;
    cmd.client_seq = client_seq;
    cmd.timestamp = time;
    return cmd;
}

struct Outcome {
    int code = -1;
    std::string out;
    std::string err;
};

Outcome tool(const std::vector<std::string>& args) {
    std::ostringstream out;
    std::ostringstream err;
    Outcome outcome;
    outcome.code = run(args, out, err);
    outcome.out = out.str();
    outcome.err = err.str();
    return outcome;
}

std::vector<std::string> lines_of(const std::string& text) {
    std::vector<std::string> lines;
    std::istringstream in{text};
    for (std::string line; std::getline(in, line);) {
        lines.push_back(line);
    }
    return lines;
}

std::vector<std::string> lines_with(const std::string& text,
                                    const std::vector<std::string>& needles) {
    std::vector<std::string> found;
    for (const std::string& line : lines_of(text)) {
        if (std::ranges::all_of(needles, [&line](const std::string& needle) {
                return line.find(needle) != std::string::npos;
            })) {
            found.push_back(line);
        }
    }
    return found;
}

std::int64_t value_in(const std::string& line, const std::string& name) {
    const std::size_t at = line.find(" " + name + "=");
    EXPECT_NE(at, std::string::npos) << name << " in " << line;
    return at == std::string::npos ? -1 : std::stoll(line.substr(at + name.size() + 2));
}

class JournalTool : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        constexpr std::int64_t kMinute = 60 * kSecond;
        node_from_ = core::wall_clock_ns();
        t0_ = node_from_ / kMinute * kMinute + 60 * kMinute;
        folder_ = std::make_unique<test::TempFolder>("journal_tool");
        config::NodeConfig c;
        c.pipeline.journaling_enabled = true;
        c.pipeline.group_commit = true;
        c.pipeline.ring_buffer_size = 1'024;
        c.pipeline.msgs_in_group_limit = 64;
        c.journal_dir = (folder_->path() / "journal").string();
        c.snapshot_interval_s = 0;
        c.snapshot_keep = 0;
        {
            std::ofstream out{config_file()};
            out << config::print_config(c);
        }
        c.core.risk.margin_trading_enabled = true;
        {
            std::ofstream out{folder_->path() / "other.toml"};
            out << config::print_config(c);
        }
        c.core.risk.margin_trading_enabled = false;

        std::atomic<bool> first_done{false};
        app::NodeHooks first;
        first.serving = [&first_done](core::PipelinedExchangeCore& core, std::uint64_t) {
            const core::OrderCommand ask =
                place(kSeller, 1, core::OrderAction::ASK, 100, 5, 1, 1, t0_ + kSecond);
            const core::OrderCommand bid =
                place(kBuyer, 2, core::OrderAction::BID, 100, 3, 2, 1, t0_ + 2 * kSecond);
            core::OrderCommand cancel;
            cancel.command = OrderCommandType::CANCEL_ORDER;
            cancel.uid = kSeller;
            cancel.symbol = kSymbol;
            cancel.order_id = 1;
            cancel.session_id = 1;
            cancel.client_seq = 2;
            cancel.timestamp = t0_ + 3 * kSecond;
            static_cast<void>(core.submit_client(ask));
            static_cast<void>(core.submit_client(bid));
            const bool cancelled = core.await(core.submit_client(cancel));
            core::OrderCommand hold;
            hold.command = OrderCommandType::WITHDRAW_HOLD;
            hold.uid = kHolder;
            hold.symbol = 15;
            hold.order_id = 50;
            hold.price = 700;
            hold.timestamp = t0_ + kSecond / 2;
            core::set_command_operator(hold, kOperator);
            first_done.store(cancelled && core.await(core.submit_service(hold)));
        };
        {
            test::RunningNode node{c, reference(), folder_->path() / "log1", first};
            ASSERT_TRUE(node.logged("serving"));
            ASSERT_TRUE(first_done.load());
            ASSERT_EQ(node.stop(), app::kExitStopped);
        }

        std::atomic<bool> second_done{false};
        app::NodeHooks second;
        second.serving = [&second_done](core::PipelinedExchangeCore& core, std::uint64_t) {
            const core::OrderCommand bid =
                place(kBuyer, 3, core::OrderAction::BID, 99, 4, 2, 2, t0_ + 60 * kSecond);
            second_done.store(core.await(core.submit_client(bid)));
        };
        {
            test::RunningNode node{c, reference(), folder_->path() / "log2", second};
            ASSERT_TRUE(node.logged("recovered"));
            ASSERT_TRUE(node.logged("serving"));
            ASSERT_TRUE(second_done.load());
            ASSERT_EQ(node.stop(), app::kExitStopped);
        }
    }

    static void TearDownTestSuite() { folder_.reset(); }

    static std::filesystem::path config_file() { return folder_->path() / "node.toml"; }
    static std::filesystem::path run_folder() { return folder_->path() / "journal" / "run-1"; }

    static std::filesystem::path copy_of_run(const test::TempFolder& into) {
        const std::filesystem::path to = into.path() / "run-1";
        std::filesystem::copy(run_folder(), to, std::filesystem::copy_options::recursive);
        return to;
    }

    static std::filesystem::path first_partition(const std::filesystem::path& run) {
        const std::vector<JournalFile> files = journal_files(run);
        EXPECT_FALSE(files.empty());
        return files.empty() ? run : files.front().path;
    }

    static std::vector<std::byte> bytes_of(const std::filesystem::path& file) {
        std::ifstream in{file, std::ios::binary};
        std::vector<char> chars{std::istreambuf_iterator<char>{in}, {}};
        std::vector<std::byte> bytes(chars.size());
        std::ranges::transform(chars, bytes.begin(), [](char c) { return std::byte(c); });
        return bytes;
    }

    static void write_bytes(const std::filesystem::path& file,
                            const std::vector<std::byte>& bytes) {
        std::ofstream out{file, std::ios::binary | std::ios::trunc};
        out.write(reinterpret_cast<const char*>(bytes.data()),
                  static_cast<std::streamsize>(bytes.size()));
    }

    static std::int64_t sequence_of(const std::vector<std::string>& needles) {
        const Outcome dump = tool({"dump", run_folder().string()});
        const std::vector<std::string> found = lines_with(dump.out, needles);
        EXPECT_EQ(found.size(), 1U) << dump.out;
        return found.empty() ? -1 : value_in(found.front(), "seq");
    }

    static std::string at(std::int64_t offset) { return format_time(t0_ + offset); }

    static std::vector<std::string> node_stamped(const std::string& dump) {
        std::vector<std::string> found;
        for (const std::string& line : lines_of(dump)) {
            const std::int64_t time = value_in(line, "time_ns");
            if (time >= node_from_ && time < t0_) {
                found.push_back(line);
            }
        }
        return found;
    }

    static inline std::unique_ptr<test::TempFolder> folder_;
    static inline std::int64_t node_from_ = 0;
    static inline std::int64_t t0_ = 0;
};

TEST(JournalTime, ReadsNanosecondsAndIsoUtcToTheNanosecond) {
    EXPECT_EQ(parse_time("1798192980000000000"), kTenOhThree);
    EXPECT_EQ(parse_time("-5"), -5);
    EXPECT_EQ(parse_time("2026-12-25T10:03:00Z"), kTenOhThree);
    EXPECT_EQ(parse_time("2026-12-25T10:03:00"), kTenOhThree);
    EXPECT_EQ(parse_time("2026-12-25 10:03"), kTenOhThree);
    EXPECT_EQ(parse_time("2026-12-25T10:03:00.5Z"), kTenOhThree + kSecond / 2);
    EXPECT_EQ(parse_time("2026-12-25T10:03:00.000000001Z"), kTenOhThree + 1);
    EXPECT_EQ(parse_time("2026-12-25"), kTenOhThree - (10 * 3'600 + 3 * 60) * kSecond);
    EXPECT_EQ(parse_time("1970-01-01T00:00:01Z"), kSecond);
    EXPECT_EQ(parse_time("2024-02-29T23:59:59Z"), std::int64_t{1'709'251'199} * kSecond);
}

TEST(JournalTime, RefusesWhatIsNotATime) {
    for (const char* text :
         {"", "10:03", "2026-12-25T10", "2026-12-25T10:03:00.Z", "2026-12-25T10:03:00.0000000001Z",
          "2026-13-01", "2026-02-30", "2026-12-25T24:00", "2026-12-25T10:60", "2026-12-25T10:03:60",
          "2026-12-25T10:03:00+01:00", "2026/12/25", "12x", "2263-01-01"}) {
        EXPECT_FALSE(parse_time(text).has_value()) << text;
    }
}

TEST(JournalTime, WritesIsoUtcWithNineDigitsOfFraction) {
    EXPECT_EQ(format_time(kTenOhThree), "2026-12-25T10:03:00.000000000Z");
    EXPECT_EQ(format_time(kTenOhThree + 123'456'789), "2026-12-25T10:03:00.123456789Z");
    EXPECT_EQ(format_time(0), "1970-01-01T00:00:00.000000000Z");
    EXPECT_EQ(format_time(-1), "1969-12-31T23:59:59.999999999Z");
    EXPECT_EQ(parse_time(format_time(kTenOhThree + 987)), kTenOhThree + 987);
}

TEST(JournalFiles, ListsOnlyTheNamesANodeWritesInTheOrderItWroteThem) {
    test::TempFolder folder{"journal_files"};
    for (const char* name :
         {"venue_5_0002.journal", "venue_5_0001.journal", "venue_0_0001.journal",
          "venue_5_0001.journal.discarded-1", "venue_5_00001.journal", "venue_5_0000.journal",
          "venue_x_0001.journal", "venue_5_R0.snapshot", "other_1_000A.journal"}) {
        std::ofstream{folder.path() / name};
    }
    const std::vector<JournalFile> all = journal_files(folder.path());
    ASSERT_EQ(all.size(), 4U);
    EXPECT_EQ(all[0].exchange_id, "other");
    EXPECT_EQ(all[0].partition, 10);
    EXPECT_EQ(all[1].base, 0);
    EXPECT_EQ(all[2].base, 5);
    EXPECT_EQ(all[2].partition, 1);
    EXPECT_EQ(all[3].partition, 2);
    EXPECT_EQ(all[3].path.filename(), "venue_5_0002.journal");
    EXPECT_EQ(journal_files(folder.path(), "venue").size(), 3U);
}

TEST_F(JournalTool, ADumpPrintsEveryJournaledCommandWithItsFields) {
    const Outcome dump = tool({"dump", run_folder().string()});
    ASSERT_EQ(dump.code, kExitOk) << dump.err;
    const std::vector<std::string> ask =
        lines_with(dump.out, {" command=PLACE_ORDER ", " order_id=1 "});
    ASSERT_EQ(ask.size(), 1U) << dump.out;
    EXPECT_TRUE(ask[0].starts_with("base=0 partition=1 seq=")) << ask[0];
    for (const std::string& field :
         {" time=" + at(kSecond) + " ", " time_ns=" + std::to_string(t0_ + kSecond) + " ",
          std::string{" session=1 "}, std::string{" client_seq=1 "}, std::string{" uid=100 "},
          std::string{" symbol=240 "}, std::string{" price=100 "},
          std::string{" reserve_bid_price=0 "}, std::string{" size=5 "},
          std::string{" action=ASK "}, std::string{" order_type=GTC "},
          std::string{" user_cookie=0"}}) {
        EXPECT_NE(ask[0].find(field), std::string::npos) << field << " in " << ask[0];
    }
    const std::vector<std::string> cancel = lines_with(dump.out, {" command=CANCEL_ORDER "});
    ASSERT_EQ(cancel.size(), 1U);
    EXPECT_NE(cancel[0].find(" session=1 client_seq=2 "), std::string::npos) << cancel[0];
    EXPECT_TRUE(cancel[0].ends_with(" uid=100 symbol=240 order_id=1")) << cancel[0];
    EXPECT_EQ(lines_with(dump.out, {" command=ADD_USER ", " uid=103"}).size(), 1U);
    EXPECT_EQ(lines_with(dump.out, {" command=BALANCE_ADJUSTMENT ", " currency=11 ",
                                    " adjustment=ADJUSTMENT"})
                  .size(),
              4U);
    const std::vector<std::string> rest =
        lines_with(dump.out, {" command=PLACE_ORDER ", " order_id=3 "});
    ASSERT_EQ(rest.size(), 1U);
    EXPECT_TRUE(rest[0].starts_with("base=1 partition=1 seq=")) << rest[0];
    EXPECT_LT(value_in(rest[0], "seq"), value_in(ask[0], "seq"));
    EXPECT_EQ(lines_with(dump.out, {" command=PERSIST_STATE_RISK ", " snapshot=1"}).size(), 1U);
}

TEST_F(JournalTool, ADumpAsJsonGivesOneObjectALine) {
    const Outcome dump = tool({"dump", run_folder().string(), "--json", "--order", "1"});
    ASSERT_EQ(dump.code, kExitOk) << dump.err;
    const std::vector<std::string> lines = lines_of(dump.out);
    ASSERT_EQ(lines.size(), 2U) << dump.out;
    EXPECT_TRUE(lines[0].starts_with("{\"base\":0,\"partition\":1,\"seq\":")) << lines[0];
    EXPECT_NE(lines[0].find(",\"time\":\"" + at(kSecond)
                            + "\",\"time_ns\":" + std::to_string(t0_ + kSecond)
                            + ",\"command\":\"PLACE_ORDER\",\"session\":1,"),
              std::string::npos)
        << lines[0];
    EXPECT_TRUE(lines[0].ends_with(",\"action\":\"ASK\",\"order_type\":\"GTC\",\"user_cookie\":0}"))
        << lines[0];
    EXPECT_TRUE(lines[1].ends_with(",\"uid\":100,\"symbol\":240,\"order_id\":1}")) << lines[1];
}

TEST_F(JournalTool, AWithdrawalIsDumpedWithItsFieldsAndReportedAfterAReplay) {
    const Outcome dump = tool({"dump", run_folder().string(), "--uid", std::to_string(kHolder)});
    ASSERT_EQ(dump.code, kExitOk) << dump.err;
    const std::vector<std::string> hold = lines_with(dump.out, {" command=WITHDRAW_HOLD "});
    ASSERT_EQ(hold.size(), 1U) << dump.out;
    EXPECT_TRUE(hold[0].ends_with(" uid=102 currency=15 withdrawal=50 amount=700")) << hold[0];

    const Outcome json =
        tool({"dump", run_folder().string(), "--uid", std::to_string(kHolder), "--json"});
    ASSERT_EQ(json.code, kExitOk) << json.err;
    const std::vector<std::string> object = lines_with(json.out, {"\"WITHDRAW_HOLD\""});
    ASSERT_EQ(object.size(), 1U) << json.out;
    EXPECT_TRUE(
        object[0].ends_with(",\"uid\":102,\"currency\":15,\"withdrawal\":50,\"amount\":700}"))
        << object[0];

    const Outcome replay = tool({"replay", "--config", config_file().string(),
                                 run_folder().string(), "--report", std::to_string(kHolder)});
    ASSERT_EQ(replay.code, kExitOk) << replay.err;
    EXPECT_EQ(lines_with(replay.out, {" command=WITHDRAW_HOLD ", " result=SUCCESS"}).size(), 1U)
        << replay.out;
    EXPECT_EQ(lines_with(replay.out, {"  withdrawal withdrawal=50 currency=15 amount=700"}).size(),
              1U)
        << replay.out;
    EXPECT_EQ(lines_with(replay.out, {"  balance currency=15 amount=999300"}).size(), 1U)
        << replay.out;
    const Outcome report_json =
        tool({"replay", "--config", config_file().string(), run_folder().string(), "--report",
              std::to_string(kHolder), "--json"});
    ASSERT_EQ(report_json.code, kExitOk) << report_json.err;
    const std::vector<std::string> report = lines_with(report_json.out, {"{\"report\":"});
    ASSERT_EQ(report.size(), 1U) << report_json.out;
    EXPECT_NE(
        report[0].find("\"withdrawals\":[{\"withdrawal\":50,\"currency\":15,\"amount\":700}]"),
        std::string::npos)
        << report[0];
}

TEST_F(JournalTool, DumpPrintsTheOperatorAndFiltersByIt) {
    const Outcome dump = tool({"dump", run_folder().string()});
    ASSERT_EQ(dump.code, kExitOk) << dump.err;
    const std::vector<std::string> operated = lines_with(dump.out, {" operator="});
    ASSERT_EQ(operated.size(), 1U) << "a command without one prints none: " << dump.out;
    EXPECT_NE(operated[0].find(" command=WITHDRAW_HOLD "), std::string::npos) << operated[0];
    EXPECT_NE(operated[0].find(" operator=31 uid=102 "), std::string::npos) << operated[0];

    const Outcome json = tool({"dump", run_folder().string(), "--json", "--operator", "31"});
    ASSERT_EQ(json.code, kExitOk) << json.err;
    const std::vector<std::string> object = lines_of(json.out);
    ASSERT_EQ(object.size(), 1U) << json.out;
    EXPECT_NE(object[0].find("\"command\":\"WITHDRAW_HOLD\""), std::string::npos) << object[0];
    EXPECT_NE(object[0].find(",\"operator\":31,\"uid\":102,"), std::string::npos) << object[0];

    const auto count = [](const std::string& id) {
        const Outcome some = tool({"dump", run_folder().string(), "--operator", id});
        EXPECT_EQ(some.code, kExitOk) << some.err;
        return lines_of(some.out).size();
    };
    EXPECT_EQ(count("31"), 1U);
    EXPECT_EQ(count("7"), 0U) << "an operator who sent nothing";
    EXPECT_EQ(count("0"), lines_of(dump.out).size() - 1) << "0: the commands of none";

    const Outcome replay = tool(
        {"replay", "--config", config_file().string(), run_folder().string(), "--operator", "31"});
    ASSERT_EQ(replay.code, kExitOk) << replay.err;
    EXPECT_EQ(lines_with(replay.out, {" command=WITHDRAW_HOLD ", " operator=31 "}).size(), 1U)
        << replay.out;
}

TEST_F(JournalTool, EachFilterKeepsOnlyTheCommandsItNames) {
    const auto count = [](std::vector<std::string> args) {
        args.insert(args.begin(), {"dump", run_folder().string()});
        const Outcome dump = tool(args);
        EXPECT_EQ(dump.code, kExitOk) << dump.err;
        return lines_of(dump.out).size();
    };
    EXPECT_EQ(count({"--uid", "101"}), 5U);
    EXPECT_EQ(count({"--order", "1"}), 2U);
    EXPECT_EQ(count({"--order", "3"}), 1U);
    EXPECT_EQ(count({"--symbol", "240"}), 4U);
    EXPECT_EQ(count({"--session", "2"}), 2U);
    EXPECT_EQ(count({"--session", "2", "--base", "0"}), 1U);
    EXPECT_EQ(count({"--base", "1"}), 2U);
    EXPECT_EQ(count({"--partition", "2"}), 0U);
    EXPECT_EQ(count({"--since", at(2 * kSecond), "--until", at(59 * kSecond)}), 2U);
    const Outcome all = tool({"dump", run_folder().string()});
    const std::size_t node_count = node_stamped(all.out).size();
    EXPECT_EQ(node_count, count({}) - 5) << all.out;
    EXPECT_FALSE(lines_with(all.out, {" command=ADD_USER "}).empty());
    for (const std::string& line : lines_with(all.out, {" command=ADD_USER "})) {
        EXPECT_GE(value_in(line, "time_ns"), node_from_) << line;
    }
    for (const std::string& line : lines_with(all.out, {" command=PERSIST_STATE_"})) {
        EXPECT_GE(value_in(line, "time_ns"), node_from_) << line;
    }
    EXPECT_EQ(count({"--since", at(60 * kSecond)}), 1U);
    EXPECT_EQ(count({"--until", at(0)}), node_count);
    EXPECT_EQ(count({"--until", at(kSecond)}), node_count + 2);
    const std::int64_t bid = sequence_of({" command=PLACE_ORDER ", " order_id=2 "});
    EXPECT_EQ(count({"--from-seq", std::to_string(bid), "--to-seq", std::to_string(bid + 1),
                     "--base", "0"}),
              2U);
    EXPECT_EQ(
        count({"--to-seq", std::to_string(bid), "--from-seq", std::to_string(bid), "--base", "0"}),
        1U);
}

TEST_F(JournalTool, ATornTailIsANoteAndTheExitIsZero) {
    test::TempFolder copy{"journal_torn"};
    const std::filesystem::path run = copy_of_run(copy);
    const std::filesystem::path file = first_partition(run);
    std::vector<std::byte> bytes = bytes_of(file);
    const std::size_t whole = bytes.size();
    bytes.insert(bytes.end(), {std::byte{0x45}, std::byte{0x43}, std::byte{0x4A}, std::byte{9},
                               std::byte{0}, std::byte{0}, std::byte{1}});
    write_bytes(file, bytes);
    const Outcome dump = tool({"dump", run.string()});
    EXPECT_EQ(dump.code, kExitOk);
    EXPECT_NE(dump.err.find("torn tail at byte " + std::to_string(whole) + " of "
                            + std::to_string(whole + 7)),
              std::string::npos)
        << dump.err;
    EXPECT_EQ(dump.out, tool({"dump", run_folder().string()}).out);
    const Outcome replay = tool({"replay", "--config", config_file().string(), run.string()});
    EXPECT_EQ(replay.code, kExitOk) << replay.err;
    EXPECT_NE(replay.err.find("torn tail"), std::string::npos) << replay.err;
}

TEST_F(JournalTool, DamageIsAnErrorAfterWhatPrecedesItIsPrinted) {
    test::TempFolder copy{"journal_damage"};
    const std::filesystem::path run = copy_of_run(copy);
    const std::filesystem::path file = first_partition(run);
    const std::vector<std::byte> clean = bytes_of(file);
    ASSERT_GT(clean.size(), core::kFrameHeaderBytes + 8);
    std::vector<std::byte> damaged = clean;
    damaged[core::kFrameHeaderBytes + 4] ^= std::byte{0x5A};
    std::vector<std::byte> bytes = clean;
    bytes.insert(bytes.end(), damaged.begin(), damaged.end());
    bytes.insert(bytes.end(), clean.begin(), clean.end());
    write_bytes(file, bytes);

    const Outcome dump = tool({"dump", run.string()});
    EXPECT_EQ(dump.code, kExitDamage);
    EXPECT_NE(dump.err.find("damage at byte " + std::to_string(clean.size()) + " of "
                            + std::to_string(bytes.size())),
              std::string::npos)
        << dump.err;
    EXPECT_EQ(lines_with(dump.out, {" command=PLACE_ORDER ", " order_id=1 "}).size(), 1U);
    EXPECT_EQ(lines_with(dump.out, {" command=PLACE_ORDER ", " order_id=3 "}).size(), 1U);

    const Outcome replay = tool({"replay", "--config", config_file().string(), run.string()});
    EXPECT_EQ(replay.code, kExitDamage);
    EXPECT_NE(replay.err.find("damage at byte"), std::string::npos) << replay.err;
    EXPECT_EQ(
        lines_with(replay.out, {" command=PLACE_ORDER ", " order_id=2 ", " result=SUCCESS"}).size(),
        1U)
        << replay.out;
    EXPECT_TRUE(lines_with(replay.out, {" order_id=3 "}).empty()) << replay.out;
}

TEST_F(JournalTool, AFrameOfAnotherVersionIsAnError) {
    test::TempFolder copy{"journal_version"};
    const std::filesystem::path run = copy_of_run(copy);
    const std::filesystem::path file = first_partition(run);
    std::vector<std::byte> bytes = bytes_of(file);
    const std::size_t whole = bytes.size();
    std::vector<std::byte> frame{bytes.begin(), bytes.begin() + core::kFrameHeaderBytes + 8};
    frame[3] = static_cast<std::byte>(core::kJournalVersion + 1);
    const std::uint32_t crc =
        core::crc32(std::span<const std::byte>{frame}.first(core::kFrameHeaderBytes - 4));
    for (std::size_t i = 0; i < 4; ++i) {
        frame[12 + i] = static_cast<std::byte>((crc >> (24 - 8 * i)) & 0xFFU);
    }
    bytes.insert(bytes.end(), frame.begin(), frame.end());
    write_bytes(file, bytes);
    const Outcome dump = tool({"dump", run.string()});
    EXPECT_EQ(dump.code, kExitDamage);
    EXPECT_NE(dump.err.find("another journal version at byte " + std::to_string(whole)),
              std::string::npos)
        << dump.err;
    EXPECT_EQ(lines_with(dump.out, {" command=CANCEL_ORDER "}).size(), 1U);
}

TEST_F(JournalTool, AHoleBetweenPartitionsIsAnErrorAndAReplayNeedsABasesFirstPartition) {
    test::TempFolder copy{"journal_hole"};
    const std::filesystem::path run = copy_of_run(copy);
    const std::filesystem::path first = first_partition(run);
    ASSERT_EQ(first.filename(), "oeme_0_0001.journal");
    const std::filesystem::path third = run / "oeme_0_0003.journal";
    std::filesystem::copy_file(first, third);
    const Outcome holed = tool({"dump", run.string()});
    EXPECT_EQ(holed.code, kExitDamage);
    EXPECT_NE(holed.err.find("journal oeme base 0 lacks partition 2 before 3"), std::string::npos)
        << holed.err;

    std::filesystem::remove(third);
    std::filesystem::rename(first, run / "oeme_0_0002.journal");
    const Outcome trimmed = tool({"dump", run.string()});
    EXPECT_EQ(trimmed.code, kExitOk) << trimmed.err;
    EXPECT_EQ(
        lines_with(trimmed.out, {"base=0 partition=2 ", " command=PLACE_ORDER ", " order_id=1 "})
            .size(),
        1U)
        << trimmed.out;
    const Outcome replay = tool({"replay", "--config", config_file().string(), run.string()});
    EXPECT_EQ(replay.code, kExitDamage);
    EXPECT_NE(replay.err.find("lacks partition 1 before 2"), std::string::npos) << replay.err;
}

TEST_F(JournalTool, AReplayShowsTheTradeWithBothSidesAndTheCancelOfWhatRested) {
    const Outcome replay =
        tool({"replay", "--config", config_file().string(), run_folder().string()});
    ASSERT_EQ(replay.code, kExitOk) << replay.err;
    EXPECT_NE(replay.err.find("replaying from snapshot 0\n"), std::string::npos) << replay.err;
    const std::vector<std::string> lines = lines_of(replay.out);
    const auto bid = std::ranges::find_if(lines, [](const std::string& line) {
        return line.find(" command=PLACE_ORDER ") != std::string::npos
               && line.find(" order_id=2 ") != std::string::npos;
    });
    ASSERT_NE(bid, lines.end()) << replay.out;
    EXPECT_NE(bid->find(" result=SUCCESS shard=0 shard_seq="), std::string::npos) << *bid;
    ASSERT_NE(std::next(bid), lines.end());
    EXPECT_EQ(*std::next(bid),
              "  event=TRADE symbol=240 trade_id=1 price=100 size=3 taker_order_id=2 taker_uid=101 "
              "taker_side=BID taker_done=1 maker_order_id=1 maker_uid=100 maker_side=ASK "
              "maker_done=0 maker_state=resting");
    const auto cancel = std::ranges::find_if(lines, [](const std::string& line) {
        return line.find(" command=CANCEL_ORDER ") != std::string::npos;
    });
    ASSERT_NE(cancel, lines.end());
    EXPECT_NE(cancel->find(" result=SUCCESS"), std::string::npos) << *cancel;
    ASSERT_NE(std::next(cancel), lines.end());
    EXPECT_EQ(*std::next(cancel), "  event=REDUCE symbol=240 order_id=1 uid=100 side=ASK price=100 "
                                  "size=2 done=1 state=removed");
    EXPECT_EQ(lines_with(replay.out, {"base=1 ", " order_id=3 ", " result=SUCCESS"}).size(), 1U);
    EXPECT_NE(replay.err.find("replayed "), std::string::npos);
}

TEST_F(JournalTool, AReplayAsJsonCarriesTheEventsInAnArray) {
    const Outcome replay = tool({"replay", "--config", config_file().string(),
                                 run_folder().string(), "--json", "--order", "2"});
    ASSERT_EQ(replay.code, kExitOk) << replay.err;
    const std::vector<std::string> lines = lines_of(replay.out);
    ASSERT_EQ(lines.size(), 1U) << replay.out;
    EXPECT_NE(lines[0].find("\"result\":\"SUCCESS\",\"shard\":0,"), std::string::npos) << lines[0];
    EXPECT_TRUE(lines[0].ends_with(
        ",\"events\":[{\"event\":\"TRADE\",\"symbol\":240,\"trade_id\":1,\"price\":100,\"size\":3,"
        "\"taker_order_id\":2,\"taker_uid\":101,\"taker_side\":\"BID\",\"taker_done\":1,"
        "\"maker_order_id\":1,\"maker_uid\":100,\"maker_side\":\"ASK\",\"maker_done\":0,"
        "\"maker_state\":\"resting\"}]}"))
        << lines[0];
}

TEST_F(JournalTool, AReplayFilterNamesTheOrdersAndAccountsTheEventsTouch) {
    const auto replayed = [](const std::string& flag, const std::string& value) {
        const Outcome replay = tool(
            {"replay", "--config", config_file().string(), run_folder().string(), flag, value});
        EXPECT_EQ(replay.code, kExitOk) << replay.err;
        return replay.out;
    };
    const std::string order = replayed("--order", "1");
    EXPECT_EQ(lines_with(order, {" result="}).size(), 3U) << order;
    EXPECT_EQ(lines_with(order, {" command=PLACE_ORDER ", " order_id=2 "}).size(), 1U);
    const std::string seller = replayed("--uid", "100");
    EXPECT_EQ(lines_with(seller, {" command=PLACE_ORDER ", " uid=101 "}).size(), 1U) << seller;
    EXPECT_TRUE(lines_with(seller, {" order_id=3 "}).empty()) << seller;
}

TEST_F(JournalTool, AReplayStopsAfterTheSequenceItIsGiven) {
    const std::int64_t bid = sequence_of({" command=PLACE_ORDER ", " order_id=2 "});
    const Outcome replay =
        tool({"replay", "--config", config_file().string(), run_folder().string(), "--until-seq",
              std::to_string(bid), "--base", "0", "--report", "100"});
    ASSERT_EQ(replay.code, kExitOk) << replay.err;
    EXPECT_NE(replay.err.find(", then stopped"), std::string::npos) << replay.err;
    EXPECT_EQ(lines_with(replay.out, {" order_id=2 ", " result=SUCCESS"}).size(), 1U);
    EXPECT_TRUE(lines_with(replay.out, {" command=CANCEL_ORDER "}).empty()) << replay.out;
    EXPECT_EQ(lines_with(replay.out, {"report uid=100 found=1 status=ACTIVE"}).size(), 1U)
        << replay.out;
    EXPECT_EQ(lines_with(replay.out, {"  order symbol=240 order_id=1 side=ASK price=100 size=5 "
                                      "filled=3 remaining=2 "})
                  .size(),
              1U)
        << replay.out;
    EXPECT_EQ(lines_with(replay.out, {"  balance currency=11 amount=999995"}).size(), 1U)
        << replay.out;

    const std::int64_t rest = sequence_of({" command=PLACE_ORDER ", " order_id=3 "});
    const Outcome later =
        tool({"replay", "--config", config_file().string(), run_folder().string(), "--until-seq",
              std::to_string(rest), "--base", "1", "--report", "100"});
    ASSERT_EQ(later.code, kExitOk) << later.err;
    EXPECT_NE(later.err.find("replaying from snapshot 0\n"), std::string::npos) << later.err;
    EXPECT_NE(later.err.find(", then stopped"), std::string::npos) << later.err;
    const std::vector<std::string> printed = lines_with(later.out, {" result="});
    ASSERT_EQ(printed.size(), 1U) << later.out;
    EXPECT_NE(printed[0].find(" order_id=3 "), std::string::npos) << printed[0];
    EXPECT_EQ(lines_with(later.out, {"report uid=100 found=1"}).size(), 1U) << later.out;
    EXPECT_TRUE(lines_with(later.out, {"  order "}).empty()) << later.out;
}

TEST_F(JournalTool, AReplayUntilATimeStopsBeforeTheFirstCommandStampedAfterIt) {
    const Outcome replay =
        tool({"replay", "--config", config_file().string(), run_folder().string(), "--until",
              at(2 * kSecond + kSecond / 2), "--report", "101"});
    ASSERT_EQ(replay.code, kExitOk) << replay.err;
    EXPECT_EQ(lines_with(replay.out, {" order_id=2 ", " result=SUCCESS"}).size(), 1U);
    EXPECT_TRUE(lines_with(replay.out, {" command=CANCEL_ORDER "}).empty()) << replay.out;
    EXPECT_EQ(lines_with(replay.out, {"report uid=101 found=1"}).size(), 1U) << replay.out;
    EXPECT_TRUE(lines_with(replay.out, {"  order "}).empty()) << replay.out;

    const Outcome all = tool({"replay", "--config", config_file().string(), run_folder().string(),
                              "--report", "101", "--json"});
    ASSERT_EQ(all.code, kExitOk) << all.err;
    const std::vector<std::string> report = lines_with(all.out, {"{\"report\":"});
    ASSERT_EQ(report.size(), 1U) << all.out;
    EXPECT_NE(report[0].find("\"orders\":[{\"symbol\":240,\"order_id\":3,\"side\":\"BID\","
                             "\"price\":99,\"size\":4,\"filled\":0,\"remaining\":4,"),
              std::string::npos)
        << report[0];
}

TEST_F(JournalTool, AReplayBeginsAtTheNewestSnapshotBeforeTheFirstCommandAskedFor) {
    const std::int64_t rest = sequence_of({" command=PLACE_ORDER ", " order_id=3 "});
    const Outcome replay =
        tool({"replay", "--config", config_file().string(), run_folder().string(), "--from-seq",
              std::to_string(rest), "--base", "1"});
    ASSERT_EQ(replay.code, kExitOk) << replay.err;
    EXPECT_NE(replay.err.find("replaying from snapshot 1\n"), std::string::npos) << replay.err;
    EXPECT_NE(replay.err.find("replayed 2 records"), std::string::npos) << replay.err;
    const std::vector<std::string> lines = lines_of(replay.out);
    ASSERT_EQ(lines.size(), 1U) << replay.out;
    EXPECT_NE(lines[0].find(" order_id=3 "), std::string::npos);

    const Outcome since = tool({"replay", "--config", config_file().string(), run_folder().string(),
                                "--since", at(2 * kSecond)});
    ASSERT_EQ(since.code, kExitOk) << since.err;
    EXPECT_NE(since.err.find("replaying from snapshot 0\n"), std::string::npos) << since.err;
    EXPECT_EQ(lines_with(since.out, {" result="}).size(), 3U) << since.out;
}

TEST_F(JournalTool, AReplayRefusesASnapshotTakenUnderOtherRules) {
    const Outcome replay = tool(
        {"replay", "--config", (folder_->path() / "other.toml").string(), run_folder().string()});
    EXPECT_EQ(replay.code, kExitUsage);
    EXPECT_NE(replay.err.find("other rules"), std::string::npos) << replay.err;
    EXPECT_TRUE(replay.out.empty());
}

TEST_F(JournalTool, NothingInTheRunFolderIsWritten) {
    const auto listing = [] {
        std::map<std::string, std::pair<std::uintmax_t, std::filesystem::file_time_type>> files;
        for (const auto& entry : std::filesystem::directory_iterator{run_folder()}) {
            files[entry.path().filename().string()] = {entry.file_size(), entry.last_write_time()};
        }
        return files;
    };
    const auto before = listing();
    ASSERT_FALSE(before.empty());
    EXPECT_EQ(tool({"dump", run_folder().string()}).code, kExitOk);
    EXPECT_EQ(tool({"replay", "--config", config_file().string(), run_folder().string(), "--report",
                    "100"})
                  .code,
              kExitOk);
    EXPECT_EQ(listing(), before);

    const std::filesystem::path missing = folder_->path() / "journal" / "run-9";
    const Outcome none = tool({"replay", "--config", config_file().string(), missing.string()});
    EXPECT_EQ(none.code, kExitUsage);
    EXPECT_NE(none.err.find("no folder"), std::string::npos) << none.err;
    EXPECT_FALSE(std::filesystem::exists(missing));
    const Outcome empty = tool({"dump", folder_->path().string()});
    EXPECT_EQ(empty.code, kExitUsage);
    EXPECT_NE(empty.err.find("no journal partitions"), std::string::npos) << empty.err;
}

TEST_F(JournalTool, ACommandLineItCannotFollowIsRefusedWithTheUsage) {
    const std::string run = run_folder().string();
    const std::string config = config_file().string();
    for (const std::vector<std::string>& args : std::vector<std::vector<std::string>>{
             {},
             {"show", run},
             {"dump"},
             {"dump", run, run},
             {"dump", run, "--uid"},
             {"dump", run, "--uid", "x"},
             {"dump", run, "--operator"},
             {"dump", run, "--operator", "x"},
             {"dump", run, "--since", "yesterday"},
             {"dump", run, "--until-seq", "5"},
             {"dump", run, "--config", config},
             {"dump", run, "--verbose", "1"},
             {"replay", run},
             {"replay", "--config", config, run, "--until-seq", "5", "--until", "5"},
         }) {
        const Outcome outcome = tool(args);
        EXPECT_EQ(outcome.code, kExitUsage) << ::testing::PrintToString(args);
        EXPECT_NE(outcome.err.find("usage: oeme-journal dump"), std::string::npos) << outcome.err;
    }
    const Outcome help = tool({"--help"});
    EXPECT_EQ(help.code, kExitOk);
    EXPECT_NE(help.out.find("oeme-journal replay --config"), std::string::npos);
}

TEST(JournalToolWithdrawals, AReplayPairsASettledOrCancelledWithdrawalAndWhatFollowsIt) {
    constexpr std::int64_t kAccount = 103;
    constexpr std::int64_t kTrader = 100;
    test::TempFolder folder{"journal_tool_withdrawals"};
    config::NodeConfig c;
    c.pipeline.journaling_enabled = true;
    c.pipeline.group_commit = true;
    c.pipeline.ring_buffer_size = 1'024;
    c.pipeline.msgs_in_group_limit = 64;
    c.journal_dir = (folder.path() / "journal").string();
    c.snapshot_interval_s = 0;
    c.snapshot_keep = 0;
    const std::filesystem::path config_file = folder.path() / "node.toml";
    {
        std::ofstream out{config_file};
        out << config::print_config(c);
    }

    const std::int64_t t0 = core::wall_clock_ns() + 60 * kSecond;
    std::atomic<bool> done{false};
    app::NodeHooks hooks;
    hooks.serving = [&done, t0](core::PipelinedExchangeCore& core, std::uint64_t) {
        const auto funds = [&core](OrderCommandType type, std::int64_t withdrawal,
                                   std::int64_t amount, std::int64_t time) {
            core::OrderCommand cmd;
            cmd.command = type;
            cmd.uid = kAccount;
            cmd.order_id = withdrawal;
            if (type == OrderCommandType::WITHDRAW_HOLD) {
                cmd.symbol = 15;
                cmd.price = amount;
            }
            cmd.timestamp = time;
            return core.await(core.submit_service(cmd));
        };
        bool all = funds(OrderCommandType::WITHDRAW_HOLD, 60, 500, t0);
        all = funds(OrderCommandType::WITHDRAW_SETTLE, 60, 0, t0 + kSecond) && all;
        all = funds(OrderCommandType::WITHDRAW_HOLD, 61, 300, t0 + 2 * kSecond) && all;
        all = funds(OrderCommandType::WITHDRAW_CANCEL, 61, 0, t0 + 3 * kSecond) && all;
        all = funds(OrderCommandType::WITHDRAW_CANCEL, 62, 0, t0 + 4 * kSecond) && all;
        const core::OrderCommand ask =
            place(kTrader, 7, core::OrderAction::ASK, 120, 1, 1, 1, t0 + 5 * kSecond);
        done.store(core.await(core.submit_client(ask)) && all);
    };
    {
        test::RunningNode node{c, reference(), folder.path() / "log", hooks};
        ASSERT_TRUE(node.logged("serving"));
        ASSERT_TRUE(done.load());
        ASSERT_EQ(node.stop(), app::kExitStopped);
    }

    const std::filesystem::path run_path = folder.path() / "journal" / "run-1";
    const Outcome replay = tool({"replay", "--config", config_file.string(), run_path.string()});
    ASSERT_EQ(replay.code, kExitOk) << replay.err;
    EXPECT_EQ(
        lines_with(replay.out, {" command=WITHDRAW_SETTLE ", " withdrawal=60", " result=SUCCESS"})
            .size(),
        1U)
        << replay.out;
    EXPECT_EQ(
        lines_with(replay.out, {" command=WITHDRAW_CANCEL ", " withdrawal=61", " result=SUCCESS"})
            .size(),
        1U)
        << replay.out;
    const std::vector<std::string> refused =
        lines_with(replay.out, {" command=WITHDRAW_CANCEL ", " withdrawal=62"});
    ASSERT_EQ(refused.size(), 1U) << replay.out;
    EXPECT_NE(refused[0].find(" result="), std::string::npos) << refused[0];
    EXPECT_EQ(refused[0].find(" result=SUCCESS"), std::string::npos)
        << "the cancel of a withdrawal never held is printed with its refusal: " << refused[0];
    EXPECT_EQ(
        lines_with(replay.out, {" command=PLACE_ORDER ", " order_id=7 ", " result=SUCCESS"}).size(),
        1U)
        << "what follows a settle and a cancel is printed with its events: " << replay.out;
    EXPECT_TRUE(lines_with(replay.out, {"result=DUPLICATE"}).empty()) << replay.out;
}

} // namespace
} // namespace oeme::journal
