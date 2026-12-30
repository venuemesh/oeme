// SPDX-License-Identifier: Apache-2.0

#include "oeme/config/config_file.hpp"
#include "oeme/config/document.hpp"
#include "oeme/config/row_builders.hpp"
#include "oeme/config/settings.hpp"

#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <map>
#include <ranges>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unistd.h>

namespace {

std::filesystem::path test_file_path() {
    return std::filesystem::temp_directory_path()
           / ("oeme-config-test-" + std::to_string(::getpid()) + ".toml");
}

using oeme::config::check_value;
using oeme::config::ConfigSources;
using oeme::config::find_setting;
using oeme::config::LoadedConfig;
using oeme::config::NodeConfig;
using oeme::config::parse_config;
using oeme::config::print_config;
using oeme::config::Setting;
using oeme::config::SettingClass;
using oeme::config::SettingKind;
using oeme::config::settings;
using oeme::config::SettingValue;
using oeme::config::validate;
using oeme::core::config_fingerprint;
using oeme::core::PipelinedExchangeCore;

SettingValue other(const Setting& setting, const SettingValue& now) {
    switch (setting.kind) {
    case SettingKind::BOOL:
        return !std::get<bool>(now);
    case SettingKind::INTEGER:
        return std::get<std::int64_t>(now) != setting.max ? setting.max : setting.min;
    case SettingKind::UNSIGNED64:
        return std::get<std::uint64_t>(now) + 0x9E3779B97F4A7C15ULL;
    case SettingKind::REAL:
        return std::get<double>(now) < setting.real_max ? setting.real_max : setting.real_min;
    case SettingKind::CHOICE:
        for (const std::string_view c : setting.choices) {
            if (c != std::get<std::string>(now)) {
                return std::string{c};
            }
        }
        break;
    case SettingKind::TEXT:
        return std::get<std::string>(now) + "/elsewhere";
    case SettingKind::CPUS:
        return std::get<std::vector<std::int64_t>>(now).empty() ? std::vector<std::int64_t>{3}
                                                                : std::vector<std::int64_t>{};
    }
    ADD_FAILURE() << setting.path << ": no other value";
    return now;
}

bool has(const LoadedConfig& loaded, std::string_view text) {
    return std::ranges::any_of(
        loaded.errors, [&](const std::string& e) { return e.find(text) != std::string::npos; });
}

std::string errors_of(const LoadedConfig& loaded) {
    std::string all;
    for (const std::string& e : loaded.errors) {
        all.append(e).append("\n");
    }
    return all;
}

LoadedConfig load_with(const std::map<std::string, std::string>& variables,
                       std::vector<std::string> sets,
                       std::string_view file_text = {}) {
    ConfigSources sources;
    sources.environment = [&variables](const char* name) -> const char* {
        const auto found = variables.find(name);
        return found == variables.end() ? nullptr : found->second.c_str();
    };
    sources.sets = std::move(sets);
    if (file_text.empty()) {
        return oeme::config::load_config(sources);
    }
    const std::filesystem::path file = test_file_path();
    {
        std::ofstream out{file, std::ios::binary};
        out << file_text;
    }
    sources.file = file;
    LoadedConfig loaded = oeme::config::load_config(sources);
    std::filesystem::remove(file);
    return loaded;
}

bool core_refuses(const NodeConfig& config) {
    try {
        const PipelinedExchangeCore core{config.core, config.pipeline};
        return false;
    } catch (const std::invalid_argument&) {
        return true;
    }
}

TEST(SettingsTable, EveryPathIsUniqueAndInASection) {
    std::set<std::string_view> seen;
    for (const Setting& setting : settings()) {
        EXPECT_TRUE(seen.insert(setting.path).second) << setting.path;
        EXPECT_NE(std::ranges::find(oeme::config::sections(), setting.section()),
                  oeme::config::sections().end())
            << setting.path;
        EXPECT_FALSE(setting.key().empty()) << setting.path;
        EXPECT_FALSE(setting.description.empty()) << setting.path;
        EXPECT_EQ(find_setting(setting.path), &setting);
    }
    EXPECT_EQ(find_setting("pipeline.matching_shard"), nullptr);
}

TEST(SettingsTable, TheDefaultsAreValid) {
    EXPECT_EQ(validate(NodeConfig{}), std::vector<std::string>{});
}

TEST(SettingsTable, EachRowReadsBackWhatItSetsAndTouchesNoOtherRow) {
    for (const Setting& setting : settings()) {
        NodeConfig config;
        const SettingValue value = other(setting, setting.get(config));
        ASSERT_EQ(check_value(setting, value), "") << setting.path;
        setting.set(config, value);
        EXPECT_EQ(setting.get(config), value) << setting.path;
        const NodeConfig defaults;
        for (const Setting& rest : settings()) {
            if (&rest != &setting) {
                EXPECT_EQ(rest.get(config), rest.get(defaults))
                    << setting.path << " moved " << rest.path;
            }
        }
    }
}

TEST(SettingsTable, TheStateRowsAreWhatTheFingerprintCovers) {
    const std::uint64_t base = config_fingerprint(NodeConfig{}.core);
    std::size_t state = 0;
    for (const Setting& setting : settings()) {
        NodeConfig config;
        setting.set(config, other(setting, setting.get(config)));
        const bool moved = config_fingerprint(config.core) != base;
        EXPECT_EQ(moved, setting.klass == SettingClass::STATE) << setting.path;
        state += setting.klass == SettingClass::STATE ? 1 : 0;
    }
    EXPECT_EQ(state, 6U);
}

TEST(SettingsTable, ValuesAreCheckedAgainstTheirRow) {
    const Setting& shards = *find_setting("pipeline.matching_shards");
    EXPECT_EQ(check_value(shards, std::int64_t{4}), "");
    EXPECT_EQ(check_value(shards, std::int64_t{3}), "3 is not a power of two");
    EXPECT_EQ(check_value(shards, std::int64_t{256}), "256 is outside [1, 128]");
    EXPECT_EQ(check_value(shards, std::int64_t{0}), "0 is outside [1, 128]");
    const Setting& ring = *find_setting("pipeline.ring_size");
    EXPECT_EQ(check_value(ring, std::int64_t{0}), "");
    EXPECT_EQ(check_value(ring, std::int64_t{1000}), "1000 is neither 0 nor a power of two");
    const Setting& stp = *find_setting("core.self_trade_prevention");
    EXPECT_EQ(check_value(stp, std::string{"CANCEL_BOTH"}), "");
    EXPECT_EQ(check_value(stp, std::string{"VENUE"}),
              "\"VENUE\" is not one of OFF, CANCEL_RESTING, CANCEL_INCOMING, CANCEL_BOTH");
    const Setting& stages = *find_setting("cpu.stages");
    EXPECT_EQ(check_value(stages, std::vector<std::int64_t>{0, 4095}), "");
    EXPECT_EQ(check_value(stages, std::vector<std::int64_t>{8, -1}), "CPU -1 is outside [0, 4095]");
    const Setting& flush = *find_setting("cpu.flush");
    EXPECT_EQ(check_value(flush, std::int64_t{-1}), "");
    EXPECT_EQ(check_value(flush, std::int64_t{-2}), "-2 is outside [-1, 4095]");
}

TEST(ConfigFile, AnEmptyFileIsTheDefaults) {
    const LoadedConfig loaded = parse_config("");
    ASSERT_TRUE(loaded.ok()) << errors_of(loaded);
    EXPECT_EQ(print_config(loaded.config), print_config(NodeConfig{}));
}

TEST(ConfigFile, ReadsEachKindIntoItsMember) {
    const LoadedConfig loaded = parse_config(R"(
[core]
risk_processing = false
self_trade_prevention = "CANCEL_RESTING"
l2_depth = 10
order_id_hash_key = "0x5EED0F1DC0FFEE"

[pipeline]
matching_shards = 4
risk_shards = 2
wait_strategy = "BUSY_SPIN"
group_idle_ns = 2500
l2_refresh_ms = 20

[journal]
enabled = true
dir = "/var/lib/oeme"
linger_us = 0

[replication]
enabled = true
port = 9100
on_loss = "WAIT"
loss_timeout_ms = 250

[metrics]
port = 9464
latency_sample_shift = -1

[cpu]
stages = [8, 9, 10, 11, 12, 13, 14, 15, 7]
compress = [4, 5]
flush = 6
)");
    ASSERT_TRUE(loaded.ok()) << errors_of(loaded);
    const NodeConfig& c = loaded.config;
    EXPECT_FALSE(c.core.risk.risk_processing_enabled);
    EXPECT_FALSE(c.core.matching.risk_processing_enabled);
    EXPECT_EQ(c.core.matching.self_trade_prevention,
              oeme::core::SelfTradePrevention::CANCEL_RESTING);
    EXPECT_EQ(c.core.matching.l2_refresh_depth, 10);
    EXPECT_EQ(c.core.matching.order_id_hash_key, 0x5EED0F1DC0FFEEULL);
    EXPECT_EQ(c.pipeline.matching_shards, 4);
    EXPECT_EQ(c.pipeline.risk_shards, 2);
    EXPECT_EQ(c.pipeline.wait_strategy, oeme::core::CoreWaitStrategy::BUSY_SPIN);
    EXPECT_EQ(c.pipeline.max_group_duration, std::chrono::nanoseconds{2500});
    EXPECT_EQ(c.pipeline.l2_refresh_interval, std::chrono::milliseconds{20});
    EXPECT_TRUE(c.pipeline.journaling_enabled);
    EXPECT_EQ(c.journal_dir, "/var/lib/oeme");
    EXPECT_EQ(c.pipeline.journal_linger, std::chrono::nanoseconds{0});
    EXPECT_TRUE(c.pipeline.replication);
    EXPECT_EQ(c.replication_port, 9100);
    EXPECT_EQ(c.pipeline.replica_on_loss, oeme::core::Replicator::Config::OnLoss::WAIT);
    EXPECT_EQ(c.pipeline.replica_loss_timeout, std::chrono::milliseconds{250});
    EXPECT_EQ(c.metrics_port, 9464);
    EXPECT_EQ(c.pipeline.latency_sample_shift, -1);
    EXPECT_EQ(c.pipeline.pinned_cpus, (std::vector<int>{8, 9, 10, 11, 12, 13, 14, 15, 7}));
    EXPECT_EQ(c.pipeline.compress_cpus, (std::vector<int>{4, 5}));
    EXPECT_EQ(c.pipeline.flush_cpu, 6);
    EXPECT_EQ(c.pipeline.ring_buffer_size, 0U);
    EXPECT_TRUE(c.pipeline.group_commit);
    EXPECT_FALSE(core_refuses(c));
}

TEST(ConfigFile, TheHashKeyIsHexadecimalOrDecimal) {
    EXPECT_EQ(
        parse_config("[core]\norder_id_hash_key = \"255\"").config.core.matching.order_id_hash_key,
        255U);
    EXPECT_EQ(
        parse_config("[core]\norder_id_hash_key = 255").config.core.matching.order_id_hash_key,
        255U);
    EXPECT_EQ(parse_config("[core]\norder_id_hash_key = \"0xFFFFFFFFFFFFFFFF\"")
                  .config.core.matching.order_id_hash_key,
              ~0ULL);
    for (const char* bad : {"\"0x\"", "\"12z\"", "\"\"", "-1", "\"0x1FFFFFFFFFFFFFFFF\""}) {
        const LoadedConfig loaded = parse_config(std::string{"[core]\norder_id_hash_key = "} + bad);
        EXPECT_TRUE(
            has(loaded,
                "config:2:21: core.order_id_hash_key: wants a string of a 64-bit unsigned number"))
            << bad << ": " << errors_of(loaded);
    }
}

TEST(ConfigFile, PrintedIsReadBackTheSame) {
    NodeConfig changed;
    for (const Setting& setting : settings()) {
        setting.set(changed, other(setting, setting.get(changed)));
    }
    changed.journal_dir = "C:\\path with \"quotes\"\tand a tab";
    for (const NodeConfig& config : {NodeConfig{}, changed}) {
        const std::string printed = print_config(config);
        const LoadedConfig loaded = parse_config(printed);
        for (const Setting& setting : settings()) {
            EXPECT_EQ(setting.get(loaded.config), setting.get(config)) << setting.path << "\n"
                                                                       << printed;
        }
    }
}

TEST(ConfigFile, ThePrintedFileSaysWhatEachSettingTakes) {
    const std::string printed = print_config(NodeConfig{});
    EXPECT_NE(printed.find("\n[pipeline]\n"), std::string::npos);
    EXPECT_NE(printed.find("# Matching shards, a symbol in each one of them.\n"
                           "# restart; 1 to 128 shards, a power of two\n"
                           "matching_shards = 1\n"),
              std::string::npos)
        << printed;
    EXPECT_NE(printed.find("# state; one of OFF, CANCEL_RESTING, CANCEL_INCOMING, CANCEL_BOTH\n"
                           "self_trade_prevention = \"OFF\"\n"),
              std::string::npos)
        << printed;
    EXPECT_NE(printed.find("# live; 1 to 3600 s\nstall_s = 20\n"), std::string::npos) << printed;
    EXPECT_NE(printed.find("group_idle_ns = 10000\n"), std::string::npos) << printed;
    EXPECT_NE(printed.find("order_id_hash_key = \"0x0\"\n"), std::string::npos) << printed;
    EXPECT_NE(printed.find("stages = []\n"), std::string::npos) << printed;
    for (const std::string_view line :
         std::views::split(std::string_view{printed}, '\n')
             | std::views::transform([](auto r) { return std::string_view{r}; })) {
        EXPECT_LE(line.size(), 100U) << line;
    }
}

TEST(ConfigFile, AnUnknownSectionOrKeyIsAnErrorThatSaysWhere) {
    const LoadedConfig loaded = parse_config(
        "[pipeline]\nmatching_shard = 2\n\n[pipe]\nring_size = 4\nshards = 2\n", "node.toml");
    EXPECT_EQ(loaded.errors,
              (std::vector<std::string>{"node.toml:2:1: pipeline.matching_shard: no such setting",
                                        "node.toml:5:1: pipe: no such section"}));
}

TEST(ConfigFile, AValueOfTheWrongTypeIsAnError) {
    const LoadedConfig loaded = parse_config(R"(pipeline = 3
[core]
risk_processing = "yes"
[journal]
compressors = 2.5
[cpu]
stages = [1, "2"]
)");
    EXPECT_EQ(loaded.errors,
              (std::vector<std::string>{
                  "config:1:12: pipeline: wants a table, not an integer",
                  "config:3:19: core.risk_processing: wants true or false, not a string",
                  "config:5:15: journal.compressors: wants an integer, not a floating-point number",
                  "config:7:10: cpu.stages: wants an array of integers, not an array",
              }));
}

TEST(ConfigFile, EveryErrorIsReportedAndABadValueLeavesTheDefault) {
    const LoadedConfig loaded = parse_config(R"(
[pipeline]
matching_shards = 3
ring_size = 1000
wait_strategy = "SPIN"
[metrics]
latency_sample_shift = -2
)");
    EXPECT_EQ(loaded.errors,
              (std::vector<std::string>{
                  "config:3:19: pipeline.matching_shards: 3 is not a power of two",
                  "config:4:13: pipeline.ring_size: 1000 is neither 0 nor a power of two",
                  "config:5:17: pipeline.wait_strategy: \"SPIN\" is not one of BUSY_SPIN, "
                  "YIELDING, BLOCKING, "
                  "SECOND_STEP_NO_WAIT",
                  "config:7:24: metrics.latency_sample_shift: -2 is outside [-1, 62]",
              }));
    EXPECT_EQ(loaded.config.pipeline.matching_shards, 1);
    EXPECT_EQ(loaded.config.pipeline.ring_buffer_size, 0U);
}

TEST(ConfigFile, ASyntaxErrorSaysWhere) {
    const LoadedConfig loaded = parse_config("[core]\nl2_depth = = 3\n", "node.toml");
    ASSERT_EQ(loaded.errors.size(), 1U);
    EXPECT_TRUE(loaded.errors[0].starts_with("node.toml:2:")) << loaded.errors[0];
}

TEST(ConfigFile, AFileThatCannotBeReadIsAnError) {
    const LoadedConfig loaded = oeme::config::load_config("/nonexistent/oeme-node.toml");
    EXPECT_EQ(loaded.errors,
              std::vector<std::string>{"/nonexistent/oeme-node.toml: cannot be read"});
}

TEST(ConfigFile, TheExampleIsTheDefaultsPrinted) {
    std::ifstream in{OEME_EXAMPLE_CONFIG, std::ios::binary};
    ASSERT_TRUE(in) << OEME_EXAMPLE_CONFIG;
    std::ostringstream text;
    text << in.rdbuf();
    EXPECT_EQ(text.str(), print_config(NodeConfig{}))
        << "regenerate it: oeme-config print > deploy/config/oeme-node.toml";
    const LoadedConfig loaded = oeme::config::load_config(OEME_EXAMPLE_CONFIG);
    EXPECT_TRUE(loaded.ok()) << errors_of(loaded);
}

TEST(ConfigOverrides, EachRowHasItsVariable) {
    EXPECT_EQ(oeme::config::environment_name(*find_setting("pipeline.matching_shards")),
              "OEME_PIPELINE_MATCHING_SHARDS");
    EXPECT_EQ(oeme::config::environment_name(*find_setting("cpu.stages")), "OEME_CPU_STAGES");
}

TEST(ConfigOverrides, TheEnvironmentOverTheFileAndTheCommandLineOverBoth) {
    const LoadedConfig loaded =
        load_with({{"OEME_PIPELINE_MATCHING_SHARDS", "4"},
                   {"OEME_PIPELINE_RISK_SHARDS", "2"},
                   {"OEME_UNRELATED", "7"}},
                  {"pipeline.matching_shards=8"},
                  "[pipeline]\nmatching_shards = 2\nrisk_shards = 4\nl2_refresh_ms = 30\n");
    ASSERT_TRUE(loaded.ok()) << errors_of(loaded);
    EXPECT_EQ(loaded.config.pipeline.matching_shards, 8);
    EXPECT_EQ(loaded.config.pipeline.risk_shards, 2);
    EXPECT_EQ(loaded.config.pipeline.l2_refresh_interval, std::chrono::milliseconds{30});
}

TEST(ConfigOverrides, TextIsReadByTheRowsKind) {
    const LoadedConfig loaded =
        load_with({{"OEME_CPU_STAGES", "8-15,7"},
                   {"OEME_CORE_RISK_PROCESSING", "false"},
                   {"OEME_CORE_ORDER_ID_HASH_KEY", "0x5EED"},
                   {"OEME_PIPELINE_WAIT_STRATEGY", "BUSY_SPIN"},
                   {"OEME_JOURNAL_DIR", "/var/lib/oeme"}},
                  {"cpu.flush=-1", "pipeline.group_idle_ns=2500", "cpu.compress="});
    ASSERT_TRUE(loaded.ok()) << errors_of(loaded);
    const NodeConfig& c = loaded.config;
    EXPECT_EQ(c.pipeline.pinned_cpus, (std::vector<int>{8, 9, 10, 11, 12, 13, 14, 15, 7}));
    EXPECT_FALSE(c.core.risk.risk_processing_enabled);
    EXPECT_FALSE(c.core.matching.risk_processing_enabled);
    EXPECT_EQ(c.core.matching.order_id_hash_key, 0x5EEDULL);
    EXPECT_EQ(c.pipeline.wait_strategy, oeme::core::CoreWaitStrategy::BUSY_SPIN);
    EXPECT_EQ(c.journal_dir, "/var/lib/oeme");
    EXPECT_EQ(c.pipeline.flush_cpu, -1);
    EXPECT_EQ(c.pipeline.max_group_duration, std::chrono::nanoseconds{2500});
    EXPECT_TRUE(c.pipeline.compress_cpus.empty());
}

TEST(ConfigOverrides, AnErrorSaysWhichVariableOrSetGaveIt) {
    const LoadedConfig loaded = load_with({{"OEME_PIPELINE_MATCHING_SHARDS", "3"},
                                           {"OEME_CPU_STAGES", "8-x"},
                                           {"OEME_CORE_MARGIN_TRADING", "yes"}},
                                          {"pipeline.ring_size=64k", "pipe.ring_size=4",
                                           "pipeline.ring", "l2=1", "core.order_id_hash_key=-1"},
                                          "[core]\nl2_depth = -5\n");
    const std::string file = test_file_path().string();
    EXPECT_EQ(
        loaded.errors,
        (std::vector<std::string>{
            file + ":2:12: core.l2_depth: -5 is outside [1, 10000]",
            "environment OEME_CORE_MARGIN_TRADING: core.margin_trading: wants true or false",
            "environment OEME_PIPELINE_MATCHING_SHARDS: pipeline.matching_shards: 3 is not a "
            "power of two",
            "environment OEME_CPU_STAGES: cpu.stages: wants a CPU list like 8-15,7",
            "--set: pipeline.ring_size: wants an integer",
            "--set: pipe: no such section",
            "--set pipeline.ring: wants path=value",
            "--set: l2: no such section",
            "--set: core.order_id_hash_key: wants a 64-bit unsigned number, decimal or 0x and "
            "hexadecimal "
            "digits",
        }));
    EXPECT_EQ(loaded.config.pipeline.matching_shards, 1);
}

TEST(ConfigOverrides, ACpuRangePastTheLimitIsRefusedWithoutExpandingIt) {
    const LoadedConfig huge = load_with({{"OEME_CPU_STAGES", "0-4000000000"}}, {});
    EXPECT_FALSE(huge.ok());
    EXPECT_TRUE(has(huge, "cpu.stages: CPU 4000000000 is outside [0, 4095]")) << errors_of(huge);

    const LoadedConfig past = load_with({}, {"cpu.compress=4096-5000"});
    EXPECT_FALSE(past.ok());
    EXPECT_TRUE(has(past, "cpu.compress: CPU 5000 is outside [0, 4095]")) << errors_of(past);

    const LoadedConfig fine = load_with({{"OEME_CPU_STAGES", "8-15,7"}}, {});
    ASSERT_TRUE(fine.ok()) << errors_of(fine);
    EXPECT_EQ(fine.config.pipeline.pinned_cpus,
              (std::vector<int>{8, 9, 10, 11, 12, 13, 14, 15, 7}));
    const LoadedConfig edge = load_with({}, {"cpu.compress=4094-4095"});
    ASSERT_TRUE(edge.ok()) << errors_of(edge);
    EXPECT_EQ(edge.config.pipeline.compress_cpus, (std::vector<int>{4094, 4095}));
}

TEST(ConfigOverrides, TheRulesHoldOverTheResult) {
    const LoadedConfig loaded = load_with({}, {"replication.enabled=true"});
    EXPECT_EQ(loaded.errors,
              (std::vector<std::string>{"config: replication.enabled: needs journal.enabled",
                                        "config: replication.enabled: needs replication.port"}));
    const LoadedConfig fixed =
        load_with({{"OEME_JOURNAL_ENABLED", "true"}},
                  {"replication.enabled=true", "replication.port=9100", "journal.dir=/data"});
    EXPECT_TRUE(fixed.ok()) << errors_of(fixed);
}

TEST(SettingsMarkdown, ARowForEachSetting) {
    const std::string table = oeme::config::settings_markdown();
    EXPECT_TRUE(table.starts_with(
        "| Setting | Class | Default | Takes | Environment | Description |\n|---|"));
    EXPECT_EQ(static_cast<std::size_t>(std::ranges::count(table, '\n')), settings().size() + 2);
    EXPECT_NE(
        table.find(
            "| `pipeline.matching_shards` | restart | `1` | 1 to 128 shards, a power of two | "
            "`OEME_PIPELINE_MATCHING_SHARDS` | Matching shards, a symbol in each one of them. "
            "|\n"),
        std::string::npos)
        << table;
}

TEST(SettingsMarkdown, ABarInACellIsEscaped) {
    oeme::config::RowShape row = *find_setting("journal.dir");
    row.description = "a | b";
    EXPECT_TRUE(
        oeme::config::detail::markdown_row(row, std::string{"x|y"}).ends_with("` | a \\| b |\n"))
        << oeme::config::detail::markdown_row(row, std::string{"x|y"});
    EXPECT_NE(oeme::config::detail::markdown_row(row, std::string{"x|y"}).find("`\"x\\|y\"`"),
              std::string::npos);
}

TEST(SettingsMarkdown, TheCheckedInTableIsGenerated) {
    std::ifstream in{OEME_SETTINGS_TABLE, std::ios::binary};
    ASSERT_TRUE(in) << OEME_SETTINGS_TABLE;
    std::ostringstream text;
    text << in.rdbuf();
    EXPECT_EQ(text.str(), oeme::config::settings_markdown())
        << "regenerate it: oeme-config table > deploy/config/settings.md";
}

struct Workload {
    double cancel_share = 0.25;
    std::int64_t symbols = 100;
};

using WorkRow = oeme::config::Row<Workload>;
namespace rows = oeme::config::rows;

const std::array<WorkRow, 2> kWorkRows{
    rows::real<Workload, &Workload::cancel_share>("workload.cancel_share",
                                                  SettingClass::RESTART,
                                                  {},
                                                  0.0,
                                                  1.0,
                                                  "The share of commands that cancel."),
    rows::integer<Workload, &Workload::symbols>("workload.symbols",
                                                SettingClass::RESTART,
                                                "symbols",
                                                1,
                                                1'000'000,
                                                oeme::config::Constraint::NONE,
                                                "Symbols traded."),
};
const std::array<std::string_view, 1> kWorkSections{"workload"};

std::vector<std::string> apply_text(Workload& work, std::string_view text) {
    const oeme::config::Document document = oeme::config::parse_document(text, "s.toml");
    oeme::config::ErrorList errors;
    std::vector<std::string> out = document.errors;
    for (const oeme::config::Entry& entry : document.entries) {
        if (!oeme::config::apply_entry<Workload>(kWorkRows, kWorkSections, work, entry, errors)) {
            out.push_back("other: " + entry.path);
        }
    }
    errors.move_to(out);
    return out;
}

TEST(GenericTable, ARealRowReadsIntegersAndFractionsInItsRange) {
    Workload work;
    EXPECT_EQ(apply_text(work, "[workload]\ncancel_share = 0.5\n"), std::vector<std::string>{});
    EXPECT_EQ(work.cancel_share, 0.5);
    EXPECT_EQ(apply_text(work, "[workload]\ncancel_share = 1\n"), std::vector<std::string>{});
    EXPECT_EQ(work.cancel_share, 1.0);
    EXPECT_EQ(apply_text(work, "[workload]\ncancel_share = 1.5\nsymbols = 0.5\n"),
              (std::vector<std::string>{
                  "s.toml:2:16: workload.cancel_share: 1.5 is outside [0.0, 1.0]",
                  "s.toml:3:11: workload.symbols: wants an integer, not a floating-point "
                  "number"}));
    EXPECT_EQ(work.cancel_share, 1.0);
}

TEST(GenericTable, ARealRowIsPrintedSoItReadsBackAsReal) {
    Workload work;
    work.cancel_share = 3.0 / 8;
    const std::string printed =
        oeme::config::print_rows<Workload>(kWorkRows, kWorkSections, work, "Heading.");
    EXPECT_NE(printed.find("cancel_share = 0.375\n"), std::string::npos) << printed;
    work.cancel_share = 1.0;
    const std::string whole =
        oeme::config::print_rows<Workload>(kWorkRows, kWorkSections, work, "Heading.");
    EXPECT_NE(whole.find("cancel_share = 1.0\n"), std::string::npos) << whole;
    Workload back;
    back.cancel_share = 0.0;
    EXPECT_EQ(apply_text(back, whole), std::vector<std::string>{});
    EXPECT_EQ(back.cancel_share, 1.0);
}

TEST(GenericTable, AnotherTablesEntriesAreLeftToItsCaller) {
    Workload work;
    EXPECT_EQ(
        apply_text(work,
                   "[workload]\nsymbols = 7\n[[timeline]]\nat_s = 60\n[[timeline]]\nat_s = 120\n"),
        (std::vector<std::string>{"other: timeline.0.at_s", "other: timeline.1.at_s"}));
    EXPECT_EQ(work.symbols, 7);
}

TEST(GenericTable, TheDocumentKeepsTheFilesOrderAndPlaces) {
    const oeme::config::Document document = oeme::config::parse_document(
        "[b]\nz = 1\na = \"x\"\n[a]\nlist = [1, 2]\nmixed = [1, \"2\"]\n", "f");
    ASSERT_TRUE(document.errors.empty());
    std::vector<std::string> seen;
    for (const oeme::config::Entry& e : document.entries) {
        seen.push_back(e.path + "@" + e.where + "/" + std::to_string(e.key_line) + ":"
                       + std::to_string(e.key_column) + " " + std::string{e.value.type_name});
    }
    EXPECT_EQ(seen, (std::vector<std::string>{"b.z@f:2:5/2:1 an integer", "b.a@f:3:5/3:1 a string",
                                              "a.list@f:5:8/5:1 an array",
                                              "a.mixed@f:6:9/6:1 an array"}));
    EXPECT_EQ(std::get<std::vector<std::int64_t>>(document.entries[2].value.value),
              (std::vector<std::int64_t>{1, 2}));
    EXPECT_TRUE(std::holds_alternative<std::monostate>(document.entries[3].value.value));
}

TEST(ConfigRules, ReplicationNeedsTheJournalGroupCommitAndAPort) {
    NodeConfig config;
    config.pipeline.replication = true;
    config.pipeline.group_commit = false;
    EXPECT_EQ(validate(config),
              (std::vector<std::string>{"replication.enabled: needs journal.enabled",
                                        "replication.enabled: needs journal.group_commit",
                                        "replication.enabled: needs replication.port"}));
    EXPECT_TRUE(core_refuses(config));

    config.pipeline.journaling_enabled = true;
    EXPECT_TRUE(core_refuses(config));
    config.pipeline.group_commit = true;
    config.pipeline.journaling_enabled = false;
    EXPECT_TRUE(core_refuses(config));
    config.pipeline.journaling_enabled = true;
    EXPECT_EQ(validate(config),
              std::vector<std::string>{"replication.enabled: needs replication.port"});
    config.replication_port = 9100;
    EXPECT_EQ(validate(config), std::vector<std::string>{});
    EXPECT_FALSE(core_refuses(config));
}

TEST(ConfigRules, APoolAndTheRingsHalfFitUnderOneIndex) {
    // The pool's limit is 2^24 events, its ring region half the ring rounded up to a power of 2.
    NodeConfig config;
    config.core.matching.l2_refresh_depth = 1;
    config.pipeline.ring_buffer_size = 1 << 20;
    config.core.event_pool_capacity = (1 << 24) - (1 << 19);
    EXPECT_EQ(validate(config), std::vector<std::string>{});
    config.core.event_pool_capacity += 1;
    const std::vector<std::string> errors = validate(config);
    ASSERT_EQ(errors.size(), 1U);
    EXPECT_TRUE(errors[0].starts_with("core.event_pool_capacity: 16252929 events")) << errors[0];
    config.core.event_pool_capacity = 1'024;
    config.pipeline.ring_buffer_size = std::size_t{1} << 24;
    EXPECT_EQ(validate(config), std::vector<std::string>{});
    config.pipeline.ring_buffer_size = std::size_t{1} << 25;
    EXPECT_TRUE(std::ranges::any_of(validate(config), [](const std::string& error) {
        return error.starts_with("core.event_pool_capacity: 1024 events");
    })) << "the ring's half alone is the pool's limit";
}

TEST(ConfigRules, TheRingsL2SnapshotsTakeAGibibyteAtMost) {
    NodeConfig config;
    config.pipeline.ring_buffer_size = 65'536;
    config.core.matching.l2_refresh_depth = 341; // 65536 * 341 * 2 * 24 bytes, under 2^30
    EXPECT_EQ(validate(config), std::vector<std::string>{});
    config.core.matching.l2_refresh_depth = 342;
    const std::vector<std::string> errors = validate(config);
    ASSERT_EQ(errors.size(), 1U);
    EXPECT_TRUE(errors[0].starts_with("core.l2_depth: 342 levels")) << errors[0];
    config.pipeline.ring_buffer_size = 1'024;
    config.core.matching.l2_refresh_depth = 10'000;
    EXPECT_EQ(validate(config), std::vector<std::string>{}) << "a small ring may go deep";
}

TEST(ConfigRules, AGroupIsAQuarterOfTheRingAtMost) {
    NodeConfig config;
    config.pipeline.ring_buffer_size = 1024;
    config.pipeline.msgs_in_group_limit = 257;
    EXPECT_EQ(validate(config),
              std::vector<std::string>{
                  "pipeline.group_limit: 257 is more than a quarter of the ring, 256"});
    EXPECT_TRUE(core_refuses(config));
    config.pipeline.msgs_in_group_limit = 256;
    EXPECT_EQ(validate(config), std::vector<std::string>{});
    EXPECT_FALSE(core_refuses(config));

    // The core's ring: 16384 without the journal, 65536 with it.
    config.pipeline.ring_buffer_size = 0;
    config.pipeline.msgs_in_group_limit = 4097;
    EXPECT_EQ(validate(config).size(), 1U);
    EXPECT_TRUE(core_refuses(config));
    config.pipeline.journaling_enabled = true;
    EXPECT_EQ(validate(config), std::vector<std::string>{});
    EXPECT_FALSE(core_refuses(config));
}

TEST(ConfigRules, EveryStageThreadNeedsACpu) {
    NodeConfig config;
    config.pipeline.matching_shards = 2;
    config.pipeline.pinned_cpus = {1, 2, 3, 4};
    EXPECT_EQ(validate(config), std::vector<std::string>{"cpu.stages: 4 CPUs for 5 stage threads"});
    EXPECT_TRUE(core_refuses(config));
    config.pipeline.pinned_cpus = {1, 2, 3, 4, 5};
    EXPECT_EQ(validate(config), std::vector<std::string>{});
    EXPECT_FALSE(core_refuses(config));
    config.pipeline.pinned_cpus = {1, 2, 3, 4, 5, 6};
    EXPECT_EQ(validate(config), std::vector<std::string>{});
}

TEST(ConfigRules, ACompressorCpuForEachCompressorAtMost) {
    NodeConfig config;
    config.pipeline.journal_compressors = 2;
    config.pipeline.compress_cpus = {4, 5, 6};
    EXPECT_EQ(validate(config), std::vector<std::string>{"cpu.compress: 3 CPUs for 2 compressors"});
    config.pipeline.compress_cpus = {4, 5};
    EXPECT_EQ(validate(config), std::vector<std::string>{});
}

TEST(ConfigRules, NoCpuIsPinnedTwice) {
    NodeConfig config;
    config.pipeline.pinned_cpus = {1, 2, 3, 1};
    config.pipeline.compress_cpus = {2};
    config.pipeline.flush_cpu = 5;
    config.pipeline.sync_cpu = 5;
    config.pipeline.replica_cpu = 1;
    EXPECT_EQ(validate(config), (std::vector<std::string>{"cpu.stages: CPU 1 is pinned twice",
                                                          "cpu.compress: CPU 2 is pinned twice",
                                                          "cpu.sync: CPU 5 is pinned twice",
                                                          "cpu.replica: CPU 1 is pinned twice"}));
    {
        NodeConfig jitter;
        jitter.pipeline.flush_cpu = 6;
        jitter.jitter_cpu = 6;
        EXPECT_EQ(validate(jitter), std::vector<std::string>{});
        jitter.jitter = true;
        EXPECT_EQ(validate(jitter), std::vector<std::string>{"cpu.jitter: CPU 6 is pinned twice"});
    }
    config.pipeline.pinned_cpus = {1, 2, 3, 4, 2};
    config.pipeline.compress_cpus = {};
    config.pipeline.sync_cpu = -1;
    config.pipeline.replica_cpu = -1;
    config.pipeline.flush_cpu = -1;
    EXPECT_EQ(validate(config), std::vector<std::string>{});
}

TEST(ConfigRules, ARuleBrokenInAFileIsReportedAfterTheValues) {
    const LoadedConfig loaded =
        parse_config("[replication]\nenabled = true\nport = 70000\n", "node.toml");
    EXPECT_EQ(loaded.errors, (std::vector<std::string>{
                                 "node.toml:3:8: replication.port: 70000 is outside [0, 65535]",
                                 "node.toml: replication.enabled: needs journal.enabled",
                                 "node.toml: replication.enabled: needs replication.port"}));
}

using oeme::config::Secrets;

NodeConfig keyed_config() {
    NodeConfig config;
    config.core.matching.order_id_hash_key = 0x5EED0F1DC0FFEEULL;
    return config;
}

std::string line_setting(const std::string& printed, std::string_view key) {
    const std::string start = "\n" + std::string{key} + " = ";
    const std::size_t at = printed.find(start);
    if (at == std::string::npos) {
        return {};
    }
    const std::size_t end = printed.find('\n', at + 1);
    return printed.substr(at + 1, end == std::string::npos ? std::string::npos : end - at - 1);
}

TEST(ConfigSecrets, PrintHidesASetHashKeyAndSaysHowToSeeIt) {
    const std::string shown = print_config(keyed_config(), Secrets::SHOWN);
    const std::string hidden = print_config(keyed_config(), Secrets::HIDDEN);
    ASSERT_EQ(line_setting(shown, "order_id_hash_key"), "order_id_hash_key = \"0x5eed0f1dc0ffee\"")
        << shown;
    EXPECT_EQ(line_setting(hidden, "order_id_hash_key"), "order_id_hash_key = \"hidden\"")
        << hidden;
    EXPECT_EQ(hidden.find("5eed0f1dc0ffee"), std::string::npos) << "the key is in the print";
    EXPECT_NE(hidden.find("--show-secrets"), std::string::npos) << hidden;
    const LoadedConfig back = parse_config(hidden);
    for (const Setting& setting : settings()) {
        if (setting.path != "core.order_id_hash_key") {
            EXPECT_EQ(setting.get(back.config), setting.get(keyed_config())) << setting.path;
        }
    }
}

TEST(ConfigSecrets, ShownAsTheLibraryPrintsItTheKeyReadsBack) {
    const std::string shown = print_config(keyed_config());
    EXPECT_EQ(shown, print_config(keyed_config(), Secrets::SHOWN));
    const LoadedConfig back = parse_config(shown);
    ASSERT_TRUE(back.ok()) << errors_of(back);
    EXPECT_EQ(back.config.core.matching.order_id_hash_key, 0x5EED0F1DC0FFEEULL);
}

TEST(ConfigSecrets, AKeyLeftAtZeroIsPrintedAsItIs) {
    const std::string hidden = print_config(NodeConfig{}, Secrets::HIDDEN);
    EXPECT_EQ(line_setting(hidden, "order_id_hash_key"), "order_id_hash_key = \"0x0\"") << hidden;
    EXPECT_EQ(hidden, print_config(NodeConfig{}, Secrets::SHOWN));
}

TEST(ConfigSecrets, AHiddenKeyIsNotReadBackAsAKey) {
    const LoadedConfig loaded = parse_config(print_config(keyed_config(), Secrets::HIDDEN));
    EXPECT_FALSE(loaded.ok());
    ASSERT_EQ(loaded.errors.size(), 1U) << errors_of(loaded);
    EXPECT_NE(loaded.errors[0].find("core.order_id_hash_key: wants a string of a 64-bit unsigned"),
              std::string::npos)
        << loaded.errors[0];
}

TEST(ConfigSchema, AFileWithoutItIsVersion1) {
    EXPECT_EQ(oeme::config::kConfigSchema, std::int64_t{1});
    const LoadedConfig none = parse_config("[pipeline]\nmatching_shards = 2\n");
    ASSERT_TRUE(none.ok()) << errors_of(none);
    const LoadedConfig one = parse_config("schema = 1\n\n[pipeline]\nmatching_shards = 2\n");
    ASSERT_TRUE(one.ok()) << errors_of(one);
    EXPECT_EQ(one.config.pipeline.matching_shards, 2);
    EXPECT_EQ(print_config(one.config), print_config(none.config));
}

TEST(ConfigSchema, PrintWritesItFirstAfterTheHeading) {
    const std::string printed = print_config(NodeConfig{});
    EXPECT_TRUE(printed.starts_with("# An exchange node's configuration."))
        << printed.substr(0, 200);
    std::istringstream lines{printed};
    std::string first;
    for (std::string line; std::getline(lines, line);) {
        if (!line.empty() && !line.starts_with("#")) {
            first = line;
            break;
        }
    }
    EXPECT_EQ(first, "schema = 1") << "the first line that is not a comment";
    EXPECT_LT(printed.find("\nschema = 1\n"), printed.find("\n["));
    EXPECT_NE(print_config(keyed_config(), Secrets::HIDDEN).find("\nschema = 1\n"),
              std::string::npos);
    const LoadedConfig back = parse_config(printed);
    EXPECT_TRUE(back.ok()) << errors_of(back);
}

TEST(ConfigSchema, ANewerVersionIsRefusedWithThatErrorAlone) {
    const LoadedConfig loaded =
        parse_config("schema = 2\n[pipeline]\nmatching_shards = 3\nno_such_key = 1\n", "node.toml");
    EXPECT_FALSE(loaded.ok());
    ASSERT_EQ(loaded.errors.size(), 1U) << errors_of(loaded);
    EXPECT_TRUE(loaded.errors[0].starts_with("node.toml:1:")) << loaded.errors[0];
    EXPECT_NE(loaded.errors[0].find("schema: version 2 is newer than this build reads (1)"),
              std::string::npos)
        << loaded.errors[0];
}

TEST(ConfigSchema, AValueThatIsNotAnIntegerIsAnError) {
    for (const char* bad : {"\"1\"", "1.5", "true", "[1]"}) {
        const LoadedConfig loaded = parse_config(std::string{"schema = "} + bad + "\n");
        EXPECT_FALSE(loaded.ok()) << bad;
        EXPECT_TRUE(has(loaded, "schema: wants an integer")) << bad << ": " << errors_of(loaded);
    }
}

TEST(ConfigSchema, AVersionBelowOneIsAnError) {
    for (const char* bad : {"0", "-1"}) {
        const LoadedConfig loaded = parse_config(std::string{"schema = "} + bad + "\n");
        EXPECT_FALSE(loaded.ok()) << bad;
        EXPECT_TRUE(has(loaded, "schema: versions begin at 1")) << bad << ": " << errors_of(loaded);
    }
}

constexpr std::string_view kKeyedFile = "[core]\norder_id_hash_key = \"0x5EED\"\n";

std::filesystem::path file_with_mode(std::string_view name,
                                     std::string_view text,
                                     std::filesystem::perms mode) {
    const std::filesystem::path file =
        std::filesystem::temp_directory_path()
        / ("oeme-config-test-" + std::to_string(::getpid()) + "-" + std::string{name} + ".toml");
    {
        std::ofstream out{file, std::ios::binary | std::ios::trunc};
        out << text;
    }
    std::filesystem::permissions(file, mode, std::filesystem::perm_options::replace);
    return file;
}

TEST(ConfigSecrets, AFileOthersMayReadIsRefusedWhenItHoldsTheKey) {
    using std::filesystem::perms;
    for (const perms mode :
         {perms::owner_read | perms::owner_write | perms::group_read,
          perms::owner_read | perms::owner_write | perms::others_read,
          perms::owner_read | perms::group_exec, perms::owner_read | perms::others_write}) {
        const std::filesystem::path file = file_with_mode("exposed", kKeyedFile, mode);
        const std::string why = oeme::config::exposed_secrets(file);
        EXPECT_NE(why.find("core.order_id_hash_key"), std::string::npos)
            << static_cast<unsigned>(mode) << ": " << why;
        EXPECT_NE(why.find("chmod 600"), std::string::npos) << why;
        EXPECT_NE(why.find("OEME_CORE_ORDER_ID_HASH_KEY"), std::string::npos) << why;
        std::filesystem::remove(file);
    }
}

TEST(ConfigSecrets, AFileOnlyItsOwnerMayReadMayHoldTheKey) {
    using std::filesystem::perms;
    for (const perms mode : {perms::owner_read | perms::owner_write, perms::owner_read}) {
        const std::filesystem::path file = file_with_mode("owned", kKeyedFile, mode);
        EXPECT_EQ(oeme::config::exposed_secrets(file), "") << static_cast<unsigned>(mode);
        std::filesystem::remove(file);
    }
}

TEST(ConfigSecrets, AFileOthersMayReadIsAllowedWithoutTheKey) {
    using std::filesystem::perms;
    const perms readable =
        perms::owner_read | perms::owner_write | perms::group_read | perms::others_read;
    for (const std::string_view text : {std::string_view{"[pipeline]\nmatching_shards = 2\n"},
                                        std::string_view{"[core]\norder_id_hash_key = \"0x0\"\n"},
                                        std::string_view{"[core]\norder_id_hash_key = 0\n"}}) {
        const std::filesystem::path file = file_with_mode("readable", text, readable);
        EXPECT_EQ(oeme::config::exposed_secrets(file), "") << text;
        std::filesystem::remove(file);
    }
}

TEST(ConfigSettings, TheFeedQueueIsSizedAt152BytesACommand) {
    const Setting* queue = find_setting("feed.queue_mb");
    ASSERT_NE(queue, nullptr);
    EXPECT_NE(std::string{queue->description}.find("a command 152 bytes and 64 an event"),
              std::string::npos)
        << queue->description;
}

TEST(GenericTable, AnEmptyHeadingPrintsNoCommentAndNoSecretIsHiddenWhereNoneIs) {
    Workload work;
    const std::string plain =
        oeme::config::print_rows<Workload>(kWorkRows, kWorkSections, work, "");
    EXPECT_TRUE(plain.starts_with("\n[workload]\n")) << plain;
    const std::string headed =
        oeme::config::print_rows<Workload>(kWorkRows, kWorkSections, work, "Heading.");
    EXPECT_TRUE(headed.starts_with("# Heading.\n")) << headed;
    EXPECT_EQ(headed.substr(headed.find('\n') + 1), plain);
    EXPECT_EQ(oeme::config::print_rows<Workload>(kWorkRows, kWorkSections, work, "", true), plain);
}

} // namespace
