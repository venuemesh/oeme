// SPDX-License-Identifier: Apache-2.0

#include "options.hpp"

#include "oeme/config/settings.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <limits>
#include <map>
#include <sstream>
#include <string>
#include <string_view>
#include <unistd.h>
#include <vector>

namespace {

using oeme::bench::bench_flags;
using oeme::bench::bench_sections;
using oeme::bench::bench_settings;
using oeme::bench::Layer;
using oeme::bench::Options;
using oeme::bench::parse_options;
using oeme::bench::ParsedOptions;
using oeme::bench::Criterion;
using oeme::bench::print_options;
using oeme::bench::TimelineStep;
using oeme::core::CoreWaitStrategy;

ParsedOptions parse(std::initializer_list<std::string_view> args) {
    return parse_options(std::vector<std::string_view>(args));
}

std::string errors_of(const ParsedOptions& parsed) {
    std::string all;
    for (const std::string& e : parsed.errors) {
        all.append(e).append("\n");
    }
    return all;
}

bool has(const ParsedOptions& parsed, std::string_view text) {
    return std::ranges::any_of(
        parsed.errors, [&](const std::string& e) { return e.find(text) != std::string::npos; });
}

class ScenarioFile {
public:
    explicit ScenarioFile(std::string_view text)
        : path_{std::filesystem::temp_directory_path()
                / ("oeme-bench-scenario-test-" + std::to_string(::getpid()) + "-"
                   + std::to_string(++made_) + ".toml")} {
        std::ofstream out{path_, std::ios::binary};
        out << text;
    }
    ~ScenarioFile() { std::filesystem::remove(path_); }
    ScenarioFile(const ScenarioFile&) = delete;
    ScenarioFile& operator=(const ScenarioFile&) = delete;
    [[nodiscard]] std::string path() const { return path_.string(); }

private:
    static inline int made_ = 0;
    std::filesystem::path path_;
};

std::vector<std::string> values_of(const Options& options) {
    std::vector<std::string> out;
    for (const auto& row : oeme::config::settings()) {
        out.push_back(std::string{row.path} + "="
                      + oeme::config::written(row, row.get(options.node)));
    }
    for (const auto& row : bench_settings()) {
        out.push_back(std::string{row.path} + "=" + oeme::config::written(row, row.get(options)));
    }
    return out;
}

TEST(BenchOptions, NoArgumentsAreTheDefaults) {
    const ParsedOptions parsed = parse({});
    ASSERT_TRUE(parsed.errors.empty()) << errors_of(parsed);
    const Options& o = parsed.options;
    EXPECT_EQ(o.node.pipeline.wait_strategy, CoreWaitStrategy::BUSY_SPIN);
    EXPECT_EQ(o.node.core.matching.order_id_hash_key, oeme::bench::kBenchIdHashKey);
    EXPECT_EQ(o.node.pipeline.ring_buffer_size,
              oeme::core::PipelineConfig::default_ring_size(false));
    EXPECT_EQ(parse({"--journal"}).options.node.pipeline.ring_buffer_size,
              oeme::core::PipelineConfig::default_ring_size(true));
    EXPECT_EQ(o.messages, 1'000'000U);
    EXPECT_EQ(o.rate, 1'000'000);
    EXPECT_EQ(o.layer, Layer::None);
    EXPECT_FALSE(o.has_profile());
}

TEST(BenchOptions, EveryFlagNamesASetting) {
    for (const auto& flag : bench_flags()) {
        const bool node = oeme::config::find_setting(flag.path) != nullptr;
        const bool own = std::ranges::any_of(
            bench_settings(), [&](const auto& row) { return row.path == flag.path; });
        EXPECT_TRUE(node || own) << flag.flag << " names " << flag.path;
    }
    for (const auto& row : bench_settings()) {
        const bool flagged =
            std::ranges::any_of(bench_flags(), [&](const auto& f) { return f.path == row.path; });
        EXPECT_TRUE(flagged || row.path == "workload.hold_depth" || row.path == "workload.balance"
                    || row.section() == "scenario")
            << row.path;
    }
}

TEST(BenchOptions, AFlagIsTheSettingItNames) {
    struct Case {
        std::vector<std::string_view> flags;
        std::vector<std::string_view> sets;
    };
    const std::vector<Case> cases{
        {{"--matching", "4"}, {"pipeline.matching_shards=4"}},
        {{"--wait", "block"}, {"pipeline.wait_strategy=BLOCKING"}},
        {{"--wait", "YIELDING"}, {"pipeline.wait_strategy=YIELDING"}},
        {{"--pin", "8-15,7"}, {"cpu.stages=8-15,7"}},
        {{"--journal-dir", "/tmp/j"}, {"journal.dir=/tmp/j", "journal.enabled=true"}},
        {{"--replicate", "9100"},
         {"replication.port=9100", "replication.enabled=true", "journal.enabled=true"}},
        {{"--standby-loss", "wait"}, {"replication.on_loss=WAIT"}},
        {{"--standby-ack", "durable", "--standby", "h:1"},
         {"standby.ack=DURABLE", "standby.of=h:1"}},
        {{"--no-risk-ahead"}, {"pipeline.risk_ahead=false"}},
        {{"--layers"}, {"run.layer=ALL"}},
        {{"--venue", "--cancel-share", "0.5"},
         {"workload.venue=true", "workload.cancel_share=0.5"}},
        {{"--id-hash-key", "0x5EED"}, {"core.order_id_hash_key=0x5EED"}},
    };
    for (const Case& c : cases) {
        const ParsedOptions by_flags = parse_options(c.flags);
        std::vector<std::string_view> sets;
        for (const std::string_view s : c.sets) {
            sets.insert(sets.end(), {"--set", s});
        }
        const ParsedOptions by_sets = parse_options(sets);
        ASSERT_TRUE(by_flags.errors.empty()) << c.flags.front() << ": " << errors_of(by_flags);
        ASSERT_TRUE(by_sets.errors.empty()) << c.flags.front() << ": " << errors_of(by_sets);
        EXPECT_EQ(values_of(by_flags.options), values_of(by_sets.options)) << c.flags.front();
        EXPECT_NE(values_of(by_flags.options), values_of(Options{})) << c.flags.front();
    }
    EXPECT_EQ(parse({"--standby-ack", "durable"}).options.standby_ack,
              oeme::core::StandbyReplica::Ack::DURABLE);
    EXPECT_EQ(parse({"--book"}).options.layer, Layer::Book);
}

TEST(BenchOptions, TheCommandLineAppliesInItsOrder) {
    EXPECT_EQ(parse({"--matching", "4", "--set", "pipeline.matching_shards=8"})
                  .options.node.pipeline.matching_shards,
              8);
    EXPECT_EQ(parse({"--set", "pipeline.matching_shards=8", "--matching", "4"})
                  .options.node.pipeline.matching_shards,
              4);
}

TEST(BenchOptions, AProfileLiesUnderEverythingGiven) {
    for (const auto& args : {std::vector<std::string_view>{"--profile", "W5", "--sweep", "3"},
                             std::vector<std::string_view>{"--sweep", "3", "--profile", "W5"}}) {
        const ParsedOptions parsed = parse_options(args);
        ASSERT_TRUE(parsed.errors.empty()) << errors_of(parsed);
        EXPECT_TRUE(parsed.options.venue);
        EXPECT_EQ(parsed.options.sweep, 3);
        EXPECT_EQ(parsed.options.aggressive, 0.1);
        EXPECT_EQ(parsed.options.trade_decay, 0.0);
    }
    const Options w9 = parse({"--profile", "W9"}).options;
    EXPECT_EQ(w9.burst, 1'000U);
    EXPECT_EQ(parse({"--profile", "W9", "--burst", "10"}).options.burst, 10U);
    EXPECT_EQ(parse({"--profile", "W10"}).options.duration, 3'600);
    const Options w1 = parse({"--profile", "W1"}).options;
    EXPECT_EQ(w1.place_share, 1.0);
    EXPECT_FALSE(w1.hold_depth);
    EXPECT_TRUE(has(parse({"--profile", "W11"}), "\"W11\" is not one of NONE, W1,"));
}

TEST(BenchOptions, AVenueIsManySymbolsAndAccountsUnlessGiven) {
    const Options venue = parse({"--venue"}).options;
    EXPECT_EQ(venue.symbols, 1'000);
    EXPECT_EQ(venue.users, 100'000);
    const Options given = parse({"--venue", "--symbols", "50", "--users", "300"}).options;
    EXPECT_EQ(given.symbols, 50);
    EXPECT_EQ(given.users, 300);
    const Options defaults =
        parse({"--venue", "--symbols", "1", "--set", "workload.users=1000"}).options;
    EXPECT_EQ(defaults.symbols, 1);
    EXPECT_EQ(defaults.users, 1'000);
    EXPECT_EQ(parse({}).options.symbols, 1);
}

TEST(BenchOptions, ATapesRunIsHeldToWhatATapeCanBe) {
    EXPECT_TRUE(parse({"--venue", "--tape-commands", "1000", "--duration", "60", "--rate", "0"})
                    .errors.empty());
    EXPECT_TRUE(parse({"--venue", "--tape", "--duration", "60", "--rate", "1000"}).errors.empty());
    EXPECT_FALSE(parse({"--venue", "--tape", "--duration", "60", "--rate", "0"}).errors.empty());
    EXPECT_FALSE(parse({"--venue", "--duration", "60", "--rate", "0"}).errors.empty());
    EXPECT_FALSE(
        parse({"--tape-commands", "1000", "--duration", "60", "--rate", "0"}).errors.empty());
    EXPECT_FALSE(parse({"--venue", "--tape-commands", "1000", "--rate", "0"}).errors.empty());
    EXPECT_FALSE(parse({"--venue", "--tape-commands", "1000", "--duration", "60", "--rate", "0",
                        "--set", "core.self_trade_prevention=CANCEL_RESTING"})
                     .errors.empty());
    EXPECT_FALSE(
        parse({"--venue", "--snapshot-every-s", "60", "--duration", "60", "--rate", "1000"})
            .errors.empty());
    EXPECT_TRUE(parse({"--venue", "--snapshot-every-s", "60", "--duration", "60", "--rate", "1000",
                       "--journal-dir", "/var/j"})
                    .errors.empty());
    EXPECT_FALSE(parse({"--venue", "--balances-every-s", "60"}).errors.empty());
    EXPECT_EQ(workload_of(parse({"--venue", "--funding", "500"}).options).funding_scale, 500);
    EXPECT_EQ(workload_of(parse({"--profile", "W8"}).options).funding_scale, 1'000);
    EXPECT_EQ(workload_of(parse({"--venue"}).options).funding_scale, 1);
}

TEST(BenchOptions, ARunThatCannotBeIsRefused) {
    for (const auto& knob : {std::vector<std::string_view>{"--place-share", "0.5"},
                             {"--cancel-share", "0.5"},
                             {"--aggressive", "0.5"},
                             {"--trade-decay", "0.5"},
                             {"--skew", "0.5"},
                             {"--at-best", "0.5"},
                             {"--hot-share", "0.5"},
                             {"--depth-scale", "2"},
                             {"--own-stp", "0.5"},
                             {"--size-max", "2"},
                             {"--sweep", "2"}}) {
        EXPECT_TRUE(has(parse_options(knob), "workload: the knobs shape the venue stream"))
            << knob.front();
        std::vector<std::string_view> with_venue = knob;
        with_venue.push_back("--venue");
        EXPECT_TRUE(parse_options(with_venue).errors.empty()) << knob.front();
    }
    EXPECT_TRUE(has(parse({"--producers", "2"}), "run.producers: above 1 is for throughput"));
    EXPECT_TRUE(parse({"--producers", "2", "--rate", "0"}).errors.empty());
    EXPECT_TRUE(has(parse({"--recovery"}), "run.recovery: needs journal.dir"));
    EXPECT_TRUE(has(parse({"--reference"}), "run.reference: is for run.layer"));
    EXPECT_TRUE(has(parse({"--core-latency"}), "report.core_latency: is for run.matching_only"));
    EXPECT_TRUE(has(parse({"--stages", "--rate", "0"}), "report.stages: is for a paced run"));
    EXPECT_TRUE(has(parse({"--market-data"}), "run.market_data: is for a throughput run"));
    EXPECT_TRUE(has(parse({"--venue", "--book"}), "workload.venue: spans a thousand symbols"));
}

TEST(BenchOptions, TheNodesRulesHoldWhereAPipelineIsBuilt) {
    EXPECT_EQ(parse({"--set", "replication.enabled=true"}).errors,
              (std::vector<std::string>{"replication.enabled: needs journal.enabled",
                                        "replication.enabled: needs replication.port"}));
    EXPECT_TRUE(has(parse({"--matching", "4", "--pin", "11,12,13,14"}), "cpu.stages: 4 CPUs for"));
    EXPECT_TRUE(
        parse({"--matching-only", "--matching", "4", "--pin", "11,12,13,14"}).errors.empty());
    EXPECT_TRUE(parse({"--layers", "--pin", "4"}).errors.empty());
}

TEST(BenchOptions, AWrongFlagOrValueSaysWhichAndWhy) {
    const ParsedOptions parsed = parse({"--matching", "3", "--bogus", "--wait", "spin", "--rate"});
    EXPECT_EQ(parsed.errors,
              (std::vector<std::string>{
                  "--matching: pipeline.matching_shards: 3 is not a power of two",
                  "--bogus: no such option",
                  "--wait: pipeline.wait_strategy: \"spin\" is not one of BUSY_SPIN, YIELDING, "
                  "BLOCKING, SECOND_STEP_NO_WAIT",
                  "--rate: wants a value",
              }));
    EXPECT_TRUE(parsed.usage);
    EXPECT_TRUE(has(parse({"--messages", "lots"}), "--messages: run.messages: wants an integer"));
    EXPECT_TRUE(has(parse({"--set", "run.speed=1"}), "--set: run.speed: no such setting"));
    EXPECT_TRUE(has(parse({"--set", "speed.x=1"}), "--set: speed: no such section"));
    EXPECT_TRUE(parse({"--help"}).usage);
    EXPECT_TRUE(parse({"--print-config"}).print);
}

TEST(BenchOptions, AScenarioFileLiesUnderTheCommandLine) {
    const ScenarioFile file{
        "[pipeline]\nmatching_shards = 4\nrisk_shards = 2\n\n[workload]\nprofile = \"W6\"\n"
        "symbols = 20\n\n[run]\nrate = 0\nbatch = 64\n"};
    const ParsedOptions parsed =
        parse({"--scenario", file.path(), "--risk", "1", "--hot-share", "0.25"});
    ASSERT_TRUE(parsed.errors.empty()) << errors_of(parsed);
    const Options& o = parsed.options;
    EXPECT_EQ(o.node.pipeline.matching_shards, 4);
    EXPECT_EQ(o.node.pipeline.risk_shards, 1);
    EXPECT_EQ(o.profile, "W6");
    EXPECT_TRUE(o.venue);
    EXPECT_EQ(o.symbols, 20);
    EXPECT_EQ(o.hot_share, 0.25);
    EXPECT_EQ(o.rate, 0);
    EXPECT_EQ(o.batch, 64U);
}

TEST(BenchOptions, AScenarioFilesErrorsSayWhere) {
    const ScenarioFile file{"[run]\nrate = -1\n[engine]\nx = 1\n"};
    EXPECT_EQ(
        parse({"--scenario", file.path()}).errors,
        (std::vector<std::string>{file.path() + ":2:8: run.rate: -1 is outside [0, 1000000000]",
                                  file.path() + ":4:1: engine: no such section"}));
    EXPECT_EQ(parse({"--scenario", "/nonexistent/s.toml"}).errors,
              std::vector<std::string>{"/nonexistent/s.toml: cannot be read"});
    EXPECT_TRUE(has(parse({"--scenario", "a", "--scenario", "b"}), "--scenario: given twice"));
}

TEST(BenchOptions, PrintedIsAScenarioOfTheSameRun) {
    const ParsedOptions first =
        parse({"--profile", "W2", "--matching", "4", "--risk", "2", "--pin", "8-15,7", "--rate",
               "0", "--batch", "64", "--journal-dir", "/var/j", "--out", "r.json"});
    ASSERT_TRUE(first.errors.empty()) << errors_of(first);
    const ScenarioFile file{print_options(first.options)};
    const ParsedOptions again = parse({"--scenario", file.path()});
    ASSERT_TRUE(again.errors.empty()) << errors_of(again);
    EXPECT_EQ(values_of(again.options), values_of(first.options));
}

TEST(BenchOptions, TheCheckedInTableIsGenerated) {
    std::ifstream in{OEME_BENCH_SETTINGS_TABLE, std::ios::binary};
    ASSERT_TRUE(in) << OEME_BENCH_SETTINGS_TABLE;
    std::ostringstream text;
    text << in.rdbuf();
    EXPECT_EQ(text.str(), oeme::bench::bench_settings_markdown())
        << "regenerate it: oeme_bench --settings-table > bench/settings.md";
    EXPECT_EQ(bench_sections().size(), 7U);
}

TEST(BenchOptions, TheJsonTableNamesEverySettingAndMeasure) {
    const std::string json = oeme::bench::bench_settings_json();
    const auto named = [&](std::string_view path) {
        return json.find("{\"path\": \"" + std::string{path} + "\"") != std::string::npos;
    };
    for (const auto& row : oeme::config::core_settings()) {
        EXPECT_TRUE(named(row.path)) << row.path;
    }
    for (const auto& row : bench_settings()) {
        EXPECT_TRUE(named(row.path)) << row.path;
    }
    EXPECT_TRUE(named("timeline.at_s"));
    EXPECT_TRUE(named("criteria.at_most"));
    for (const oeme::bench::Measure& m : oeme::bench::measures()) {
        EXPECT_NE(json.find("{\"name\": \"" + std::string{m.name} + "\""), std::string::npos)
            << m.name;
    }
    EXPECT_NE(json.find(R"("path": "pipeline.matching_shards", "table": "node")"),
              std::string::npos);
    EXPECT_NE(json.find(R"("path": "run.rate", "table": "bench")"), std::string::npos);
    EXPECT_NE(json.find(R"("default": "1000000")"), std::string::npos);
    EXPECT_NE(json.find(R"("choices": ["NONE", "W1",)"), std::string::npos);
    EXPECT_TRUE(json.starts_with("{\"settings\": ["));
    EXPECT_TRUE(json.ends_with("]\n}\n"));
}

constexpr std::string_view kScenario = R"([scenario]
name = "S-test"
about = "a test"

[run]
duration = 60
rate = 1000

[workload]
venue = true

[[timeline]]
at_s = 30
action = "resume"
symbol = 3

[[timeline]]
at_s = 10.5
action = "halt"
symbol = 3

[[timeline]]
at_s = 40
action = "move_symbol"
symbol = 0
shard = 1

[[criteria]]
measure = "latency_p999_us"
at_most = 50.0

[[criteria]]
measure = "answers.SET_SYMBOL_STATUS.SUCCESS"
at_least = 2
)";

TEST(Scenario, ATimelineAndCriteriaAreReadInTime) {
    const ScenarioFile file{kScenario};
    const ParsedOptions parsed = parse({"--scenario", file.path(), "--matching", "2"});
    ASSERT_TRUE(parsed.errors.empty()) << errors_of(parsed);
    const Options& o = parsed.options;
    EXPECT_EQ(o.scenario_name, "S-test");
    EXPECT_EQ(o.scenario_about, "a test");
    EXPECT_EQ(o.scenario_file, file.path());
    ASSERT_EQ(o.timeline.size(), 3U);
    EXPECT_EQ(o.timeline[0].action, "halt");
    EXPECT_DOUBLE_EQ(o.timeline[0].at_s, 10.5);
    EXPECT_EQ(o.timeline[0].symbol, 3);
    EXPECT_EQ(o.timeline[1].action, "resume");
    EXPECT_EQ(o.timeline[2].action, "move_symbol");
    EXPECT_EQ(o.timeline[2].shard, 1);
    ASSERT_EQ(o.criteria.size(), 2U);
    EXPECT_EQ(o.criteria[0].measure, "latency_p999_us");
    EXPECT_FALSE(o.criteria[0].at_least.has_value());
    EXPECT_EQ(o.criteria[0].at_most, 50.0);
    EXPECT_EQ(o.criteria[1].at_least, 2.0);
}

TEST(Scenario, ASetChangesOneStep) {
    const ScenarioFile file{kScenario};
    const ParsedOptions parsed =
        parse({"--scenario", file.path(), "--matching", "2", "--set", "timeline.0.at_s=5", "--set",
               "criteria.2.measure=pauses", "--set", "criteria.2.at_most=3"});
    ASSERT_TRUE(parsed.errors.empty()) << errors_of(parsed);
    ASSERT_EQ(parsed.options.timeline.size(), 3U);
    EXPECT_EQ(parsed.options.timeline[0].action, "resume") << "the file's first step, now at 5 s";
    EXPECT_DOUBLE_EQ(parsed.options.timeline[0].at_s, 5.0);
    ASSERT_EQ(parsed.options.criteria.size(), 3U);
    EXPECT_EQ(parsed.options.criteria[2].measure, "pauses");
}

TEST(Scenario, ATimelineIsCheckedAgainstTheRun) {
    const auto errors = [](std::string_view steps,
                           std::initializer_list<std::string_view> more = {}) {
        const ScenarioFile file{
            std::string{"[run]\nduration = 60\nrate = 1000\n[workload]\nvenue = true\n"}
            + std::string{steps}};
        const std::string path = file.path();
        std::vector<std::string_view> args{"--scenario", path, "--matching", "2"};
        args.insert(args.end(), more.begin(), more.end());
        return parse_options(args);
    };
    EXPECT_TRUE(
        has(errors("[[timeline]]\nat_s = 1\naction = \"check_balances\"\n", {"--duration", "0"}),
            "timeline: is for a long run: give run.duration"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 60\naction = \"check_balances\"\n"),
                    "at_s is past the run's 60 s"));
    EXPECT_TRUE(has(errors("[[timeline]]\naction = \"check_balances\"\n"), "wants at_s"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\n"), "timeline step 0: wants an action"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"halt\"\nsymbol = 1000\n"),
                    "wants a symbol from 0 to 999"));
    EXPECT_TRUE(
        has(errors("[[timeline]]\nat_s = 1\naction = \"halt\"\n"), "wants a symbol from 0 to 999"));
    EXPECT_TRUE(
        has(errors("[[timeline]]\nat_s = 1\naction = \"move_symbol\"\nsymbol = 1\nshard = 2\n"),
            "wants a shard from 0 to 1"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"cancel_account\"\nuser = 100000\n"),
                    "wants a user from 0 to 99999"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"set_mark_price\"\nsymbol = 1\n"),
                    "is for futures: give workload.margin"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"set_mark_price\"\nsymbol = 1\n"),
                    "wants a price"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"rate\"\n"), "wants a rate"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"burst\"\n"), "wants a count"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"probe\"\n"), "needs a standby"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"snapshot\"\n"),
                    "needs a store: give journal.dir"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"explode\"\n"), "timeline.action"));
    EXPECT_TRUE(has(errors("[[timeline]]\nat_s = 1\naction = \"check_balances\"\nwhen = 3\n"),
                    "timeline.when: no such setting"));
    EXPECT_TRUE(has(errors("[timeline]\nat_s = 1\n"), "wants an array of tables, [[timeline]]"));
    EXPECT_TRUE(
        has(errors("[[timeline]]\nat_s = 1\naction = \"check_balances\"\n", {"--matching-only"}),
            "timeline: is for a long run of the pipeline"));
    const ParsedOptions fine =
        errors("[journal]\ndir = \"/tmp/j\"\n[[timeline]]\nat_s = 1\naction = \"snapshot\"\n"
               "[[timeline]]\nat_s = 2\naction = \"cancel_symbol\"\nsymbol = 999\n"
               "[[timeline]]\nat_s = 3\naction = \"cancel_account\"\nuser = 0\n"
               "[[timeline]]\nat_s = 4\naction = \"rate\"\nrate = 2000\n"
               "[[timeline]]\nat_s = 5\naction = \"burst\"\ncount = 100\n"
               "[[timeline]]\nat_s = 6\naction = \"check_balances\"\n");
    EXPECT_TRUE(fine.errors.empty()) << errors_of(fine);
}

TEST(Scenario, CriteriaAreChecked) {
    const auto parsed = [](std::string_view criteria) {
        const ScenarioFile file{criteria};
        return parse({"--scenario", file.path()});
    };
    EXPECT_TRUE(has(parsed("[[criteria]]\nmeasure = \"speed\"\nat_least = 1\n"),
                    "criteria: speed: no such measure"));
    EXPECT_TRUE(has(parsed("[[criteria]]\nmeasure = \"pauses\"\n"),
                    "criteria: pauses: wants at_least, at_most or both"));
    EXPECT_TRUE(has(parsed("[[criteria]]\nat_most = 1\n"), "a criterion wants a measure"));
    EXPECT_TRUE(
        has(parsed("[[criteria]]\nmeasure = \"answers.place\"\nat_most = 1\n"), "no such measure"));
    const ParsedOptions fine =
        parsed("[[criteria]]\nmeasure = \"answers.PLACE_ORDER.SUCCESS\"\nat_least = 1\n"
               "[[criteria]]\nmeasure = \"throughput_mps\"\nat_least = 1\nat_most = 100\n");
    EXPECT_TRUE(fine.errors.empty()) << errors_of(fine);
}

TEST(Scenario, CriteriaAreJudgedAgainstTheMeasures) {
    const std::vector<Criterion> criteria{
        {.measure = "throughput_mps", .at_least = 5.0, .at_most = std::nullopt},
        {.measure = "latency_p999_us", .at_least = std::nullopt, .at_most = 50.0},
        {.measure = "pauses", .at_least = 1.0, .at_most = 10.0},
        {.measure = "invalid", .at_least = std::nullopt, .at_most = 0.0},
        {.measure = "answers.SET_SYMBOL_STATUS.SUCCESS", .at_least = 1.0, .at_most = std::nullopt},
        {.measure = "answers.CANCEL_ORDER.UNKNOWN_ORDER_ID",
         .at_least = std::nullopt,
         .at_most = 0.0},
    };
    const std::map<std::string, double> measured{
        {"throughput_mps", 5.0}, {"latency_p999_us", 50.5}, {"pauses", 11.0}};
    const auto verdicts = oeme::bench::judge(criteria, measured);
    ASSERT_EQ(verdicts.size(), criteria.size());
    EXPECT_TRUE(verdicts[0].passed) << "at least is inclusive";
    EXPECT_FALSE(verdicts[1].passed);
    EXPECT_FALSE(verdicts[2].passed) << "both bounds hold, or it fails";
    EXPECT_FALSE(verdicts[3].passed) << "not measured fails";
    EXPECT_FALSE(verdicts[3].value.has_value());
    EXPECT_FALSE(verdicts[4].passed) << "an answer that never came counts none";
    EXPECT_EQ(verdicts[4].value, 0.0);
    EXPECT_TRUE(verdicts[5].passed);
    EXPECT_EQ(oeme::bench::describe(verdicts[0]), "throughput_mps 5 at least 5: pass");
    EXPECT_EQ(oeme::bench::describe(verdicts[2]), "pauses 11 at least 1 and at most 10: FAIL");
    EXPECT_EQ(oeme::bench::describe(verdicts[3]), "invalid not measured at most 0: FAIL");
}

TEST(Scenario, PrintedWithItsTablesIsTheSameScenario) {
    const ScenarioFile file{kScenario};
    const ParsedOptions first = parse({"--scenario", file.path(), "--matching", "2"});
    ASSERT_TRUE(first.errors.empty()) << errors_of(first);
    const std::string printed = print_options(first.options);
    EXPECT_NE(printed.find("[[timeline]]\nat_s = 10.5\naction = \"halt\"\nsymbol = 3\n"),
              std::string::npos)
        << printed;
    const ScenarioFile again_file{printed};
    const ParsedOptions again = parse({"--scenario", again_file.path()});
    ASSERT_TRUE(again.errors.empty()) << errors_of(again);
    EXPECT_EQ(values_of(again.options), values_of(first.options));
    ASSERT_EQ(again.options.timeline.size(), 3U);
    for (std::size_t i = 0; i < 3; ++i) {
        const TimelineStep& a = again.options.timeline[i];
        const TimelineStep& b = first.options.timeline[i];
        EXPECT_EQ(a.action, b.action);
        EXPECT_EQ(a.at_s, b.at_s);
        EXPECT_EQ(a.symbol, b.symbol);
        EXPECT_EQ(a.shard, b.shard);
    }
    ASSERT_EQ(again.options.criteria.size(), 2U);
    EXPECT_EQ(again.options.criteria[1].measure, first.options.criteria[1].measure);
    EXPECT_EQ(again.options.criteria[1].at_least, first.options.criteria[1].at_least);
}

TEST(Scenario, EveryScenarioOfTheLibraryIsRead) {
    std::size_t read = 0;
    for (const auto& entry : std::filesystem::directory_iterator{OEME_BENCH_SCENARIOS}) {
        if (entry.path().extension() != ".toml") {
            continue;
        }
        const std::string path = entry.path().string();
        const ParsedOptions parsed = parse({"--scenario", path});
        EXPECT_TRUE(parsed.errors.empty()) << path << ":\n" << errors_of(parsed);
        EXPECT_FALSE(parsed.options.scenario_name.empty()) << path;
        EXPECT_FALSE(parsed.options.criteria.empty())
            << path << ": a scenario says what it must show";
        ++read;
    }
    EXPECT_GE(read, 16U);
}

TEST(Scenario, NamesItsRunnerAndTheFailoverIsTheBeds) {
    EXPECT_EQ(parse({}).options.scenario_runner, "oeme_bench");
    const ParsedOptions failover = parse({"--scenario", OEME_BENCH_SCENARIOS "/failover.toml"});
    ASSERT_TRUE(failover.errors.empty()) << errors_of(failover);
    EXPECT_EQ(failover.options.scenario_runner, "oeme_failover");
    EXPECT_EQ(failover.options.scenario_name, "S-failover");
    for (const std::string_view measure :
         {"lost", "ran_twice", "never_answered", "unanswered", "outage_ms"}) {
        EXPECT_TRUE(oeme::bench::is_measure(measure)) << measure;
    }
    EXPECT_FALSE(parse({"--set", "scenario.runner=oeme_node"}).errors.empty());
}

TEST(Scenario, JsonTextIsEscaped) {
    EXPECT_EQ(oeme::bench::json_string("a\"b\\c\nd\te\x01"), "\"a\\\"b\\\\c\\nd\\te\\u0001\"");
    EXPECT_EQ(oeme::bench::json_number(1.5), "1.5");
    EXPECT_EQ(oeme::bench::json_number(std::numeric_limits<double>::infinity()), "null");
}

} // namespace
