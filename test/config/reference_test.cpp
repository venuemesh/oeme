// SPDX-License-Identifier: Apache-2.0

#include "oeme/config/config_file.hpp"
#include "oeme/config/profile.hpp"
#include "oeme/config/reference.hpp"
#include "oeme/config/settings.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace oeme::config {
namespace {

bool has(const std::vector<std::string>& errors, std::string_view text) {
    return std::ranges::any_of(
        errors, [&](const std::string& e) { return e.find(text) != std::string::npos; });
}

std::string joined(const std::vector<std::string>& errors) {
    std::string out;
    for (const std::string& e : errors) {
        out += e + "\n";
    }
    return out;
}

TEST(NodeSettings, TheCoresRowsComeFirstAndTheNodesAfter) {
    const auto core = core_settings();
    const auto all = settings();
    ASSERT_LT(core.size(), all.size());
    EXPECT_EQ(core.back().path, "cpu.jitter");
    EXPECT_EQ(all[core.size()].path, "journal.partition_mb");
    for (const Setting& row : core) {
        EXPECT_NE(std::ranges::find(core_sections(), row.section()), core_sections().end())
            << row.path;
    }
    for (const Setting& row : all.subspan(core.size())) {
        const bool own = std::ranges::find(core_sections(), row.section()) == core_sections().end();
        const bool beside =
            row.path == "journal.partition_mb" || row.path == "journal.archive_command"
            || row.path == "journal.archive_poll_ms" || row.path == "replication.key_file"
            || row.path == "replication.cluster" || row.path == "replication.frame_mac"
            || row.path == "replication.probe_s" || row.path == "replication.restart_wait_s"
            || row.path == "replication.restart_alone" || row.path == "replication.async_port";
        EXPECT_TRUE(own || beside) << row.path;
    }
    EXPECT_EQ(core_sections().size(), 6U);
    EXPECT_EQ(sections().size(), 14U);
}

TEST(NodeSettings, TheDefaultsAreAValidNode) {
    EXPECT_EQ(validate_node(NodeConfig{}), std::vector<std::string>{});
}

TEST(NodeSettings, AKeyFileNeedsTheClustersNameOnEveryRole) {
    for (const char* role : {"PRIMARY", "WITNESS"}) {
        NodeConfig c;
        c.role = role;
        c.journal_dir = "/var/lib/oeme";
        c.witness_port = 9300;
        c.replication_key_file = "/etc/oeme/cluster.key";
        EXPECT_FALSE(has(validate_node(c), "replication.cluster")) << role;
        c.replication_cluster.clear();
        EXPECT_TRUE(has(validate_node(c), "replication.cluster: needs a name")) << role;
    }
}

TEST(NodeSettings, EachRoleSaysWhatItNeeds) {
    {
        NodeConfig c;
        c.pipeline.journaling_enabled = true;
        EXPECT_TRUE(has(validate_node(c), "journal.enabled: needs journal.dir"));
    }
    {
        NodeConfig c;
        c.role = "STANDBY";
        const auto errors = validate_node(c);
        EXPECT_TRUE(has(errors, "STANDBY needs standby.of")) << joined(errors);
        EXPECT_TRUE(has(errors, "STANDBY needs replication.enabled")) << joined(errors);
    }
    {
        NodeConfig c;
        c.role = "WITNESS";
        const auto errors = validate_node(c);
        EXPECT_TRUE(has(errors, "WITNESS needs witness.port")) << joined(errors);
        EXPECT_TRUE(has(errors, "WITNESS needs journal.dir")) << joined(errors);
    }
    {
        NodeConfig c;
        c.role = "STANDBY";
        c.standby_of = "a:1";
        c.journal_dir = "/x";
        c.pipeline.journaling_enabled = true;
        c.pipeline.group_commit = true;
        c.pipeline.replication = true;
        c.replication_port = 9100;
        c.witness_address = "w:9300";
        const auto errors = validate_node(c);
        EXPECT_EQ(errors, std::vector<std::string>{
                              "witness.address: a standby needs standby.silence_ms to know its "
                              "primary gone"});
        c.standby_silence_ms = 100;
        EXPECT_EQ(validate_node(c), std::vector<std::string>{});
        c.witness_address = "w1:9300, w2:9300,w3:9300";
        EXPECT_EQ(validate_node(c), std::vector<std::string>{});
        c.witness_address = "w1:9300,w2:9300";
        EXPECT_TRUE(has(validate_node(c), "an odd number of witnesses"))
            << joined(validate_node(c));
        c.witness_address = "w1:9300,w2,w3:9300";
        EXPECT_TRUE(has(validate_node(c), "each witness is host:port")) << joined(validate_node(c));
    }
    {
        NodeConfig c;
        c.witness_address = "w:9300";
        EXPECT_TRUE(has(validate_node(c), "a primary needs replication.enabled"));
    }
}

TEST(NodeSettings, WitnessProgressMustExceedTheLossTimeout) {
    NodeConfig c;
    c.journal_dir = "/x";
    c.pipeline.journaling_enabled = true;
    c.pipeline.group_commit = true;
    c.pipeline.replication = true;
    c.replication_port = 9100;
    c.witness_address = "w:9300";
    EXPECT_EQ(c.witness_progress_ms, 5'000);
    EXPECT_FALSE(has(validate_node(c), "witness.progress_ms")) << joined(validate_node(c));
    c.pipeline.replica_loss_timeout = std::chrono::milliseconds{200};
    c.witness_progress_ms = 200;
    EXPECT_TRUE(has(validate_node(c), "witness.progress_ms: more than replication.loss_timeout_ms"))
        << joined(validate_node(c));
    c.witness_progress_ms = 201;
    EXPECT_FALSE(has(validate_node(c), "witness.progress_ms")) << joined(validate_node(c));
    c.witness_progress_ms = 0;
    EXPECT_FALSE(has(validate_node(c), "witness.progress_ms")) << joined(validate_node(c));
    c.witness_progress_ms = 5'000;
    c.pipeline.replica_loss_timeout = std::chrono::milliseconds{10'000};
    EXPECT_TRUE(has(validate_node(c), "witness.progress_ms")) << joined(validate_node(c));
    NodeConfig standby = c;
    standby.role = "STANDBY";
    standby.standby_of = "a:9100";
    standby.standby_silence_ms = 100;
    EXPECT_TRUE(has(validate_node(standby), "witness.progress_ms"))
        << joined(validate_node(standby));
    c.witness_address.clear();
    EXPECT_FALSE(has(validate_node(c), "witness.progress_ms")) << joined(validate_node(c));

    const LoadedConfig loaded = parse_config("[witness]\nprogress_ms = 2500\n");
    ASSERT_TRUE(loaded.ok()) << joined(loaded.errors);
    EXPECT_EQ(loaded.config.witness_progress_ms, 2'500);
    EXPECT_TRUE(has(parse_config("[witness]\nprogress_ms = -1\n").errors,
                    "witness.progress_ms: -1 is outside [0, 3600000]"));
}

TEST(NodeSettings, AWitnessIdleTimeoutIsZeroOrMoreThanItsLease) {
    NodeConfig c;
    c.role = "WITNESS";
    c.journal_dir = "/x";
    c.witness_port = 9300;
    EXPECT_EQ(c.witness_idle_timeout_ms, 60'000);
    EXPECT_EQ(c.witness_connections_per_address, 16);
    EXPECT_FALSE(has(validate_node(c), "witness.idle_timeout_ms")) << joined(validate_node(c));
    c.witness_lease_ms = 300;
    c.witness_idle_timeout_ms = 300;
    EXPECT_TRUE(has(validate_node(c), "witness.idle_timeout_ms: more than witness.lease_ms, or 0"))
        << joined(validate_node(c));
    c.witness_idle_timeout_ms = 301;
    EXPECT_FALSE(has(validate_node(c), "witness.idle_timeout_ms")) << joined(validate_node(c));
    c.witness_idle_timeout_ms = 0;
    EXPECT_FALSE(has(validate_node(c), "witness.idle_timeout_ms")) << joined(validate_node(c));

    const LoadedConfig loaded =
        parse_config("[witness]\nidle_timeout_ms = 2500\nconnections_per_address = 4\n");
    ASSERT_TRUE(loaded.ok()) << joined(loaded.errors);
    EXPECT_EQ(loaded.config.witness_idle_timeout_ms, 2'500);
    EXPECT_EQ(loaded.config.witness_connections_per_address, 4);
    EXPECT_TRUE(has(parse_config("[witness]\nidle_timeout_ms = -1\n").errors,
                    "witness.idle_timeout_ms: -1 is outside [0, 3600000]"));
    EXPECT_TRUE(has(parse_config("[witness]\nconnections_per_address = 0\n").errors,
                    "witness.connections_per_address: 0 is outside [1, 65535]"));
}

TEST(NodeSettings, AReplicaNeedsItsPrimariesTakesNoWitnessAndAPortOfItsOwn) {
    NodeConfig c;
    c.role = "REPLICA";
    EXPECT_TRUE(has(validate_node(c), "REPLICA needs standby.of")) << joined(validate_node(c));
    c.standby_of = "a:9500,b:9500";
    EXPECT_FALSE(has(validate_node(c), "REPLICA needs standby.of")) << joined(validate_node(c));
    c.witness_address = "w:9300";
    EXPECT_TRUE(has(validate_node(c), "a REPLICA claims nothing from a witness"))
        << joined(validate_node(c));
    c.witness_address.clear();
    EXPECT_FALSE(has(validate_node(c), "claims nothing")) << joined(validate_node(c));
    NodeConfig primary;
    primary.replication_port = 9100;
    primary.replication_async_port = 9100;
    EXPECT_TRUE(
        has(validate_node(primary), "replication.async_port: port 9100 is replication.port's too"))
        << joined(validate_node(primary));
    primary.replication_async_port = 9400;
    primary.metrics_port = 9400;
    EXPECT_TRUE(has(validate_node(primary), "port 9400 is replication.async_port's too"))
        << joined(validate_node(primary));
    primary.metrics_port = 9401;
    EXPECT_FALSE(has(validate_node(primary), "'s too")) << joined(validate_node(primary));
}

TEST(NodeSettings, AGatewayPortNeedsItsSessionsFile) {
    NodeConfig c;
    c.gateway_port = 9000;
    EXPECT_TRUE(has(validate_node(c), "gateway.port: needs gateway.sessions"))
        << joined(validate_node(c));
    c.gateway_sessions = "/etc/oeme/sessions";
    EXPECT_FALSE(has(validate_node(c), "needs gateway.sessions")) << joined(validate_node(c));
    c.gateway_port = 0;
    EXPECT_FALSE(has(validate_node(c), "needs gateway.sessions")) << joined(validate_node(c));
    c.gateway_sessions.clear();
    EXPECT_FALSE(has(validate_node(c), "needs gateway.sessions")) << joined(validate_node(c));
}

TEST(NodeSettings, TheNodesRowsAreReadFromAFile) {
    const LoadedConfig loaded = parse_config(R"(
[node]
role = "STANDBY"
name = "venue"
id = 2
epoch = 7
[journal]
enabled = true
group_commit = true
dir = "/data"
partition_mb = 64
[replication]
enabled = true
port = 9100
[standby]
of = "a:9100,b:9100"
ack = "DURABLE"
queue_mb = 256
silence_ms = 100
[snapshot]
interval_s = 60
keep = 3
[witness]
address = "w:9300"
lease_ms = 500
)");
    ASSERT_TRUE(loaded.ok()) << joined(loaded.errors);
    const NodeConfig& c = loaded.config;
    EXPECT_EQ(c.role, "STANDBY");
    EXPECT_EQ(c.name, "venue");
    EXPECT_EQ(c.node_id, 2);
    EXPECT_EQ(c.epoch, 7);
    EXPECT_EQ(c.journal_partition_mb, 64);
    EXPECT_EQ(c.standby_of, "a:9100,b:9100");
    EXPECT_EQ(c.standby_ack, "DURABLE");
    EXPECT_EQ(c.standby_queue_mb, 256);
    EXPECT_EQ(c.standby_silence_ms, 100);
    EXPECT_EQ(c.snapshot_interval_s, 60);
    EXPECT_EQ(c.snapshot_keep, 3);
    EXPECT_EQ(c.witness_address, "w:9300");
    EXPECT_EQ(c.witness_lease_ms, 500);
    EXPECT_TRUE(has(parse_config("[node]\nrole = \"LEADER\"\n").errors, "node.role"));
}

TEST(NodeSettings, TheJournalsPartitionIs256MiBByDefault) {
    EXPECT_EQ(NodeConfig{}.journal_partition_mb, 256);
    const LoadedConfig empty = parse_config("");
    ASSERT_TRUE(empty.ok()) << joined(empty.errors);
    EXPECT_EQ(empty.config.journal_partition_mb, 256);
    const LoadedConfig store_size = parse_config("[journal]\npartition_mb = 0\n");
    ASSERT_TRUE(store_size.ok()) << joined(store_size.errors);
    EXPECT_EQ(store_size.config.journal_partition_mb, 0);
    const LoadedConfig negative = parse_config("[journal]\npartition_mb = -1\n");
    EXPECT_FALSE(negative.ok());
    EXPECT_TRUE(has(negative.errors, "journal.partition_mb")) << joined(negative.errors);
}

TEST(NodeSettings, TheExamplesAreValid) {
    for (const char* name : {"primary.toml", "standby.toml", "witness.toml"}) {
        const LoadedConfig loaded = load_config(std::string{OEME_EXAMPLES} + "/" + name);
        EXPECT_TRUE(loaded.ok()) << name << "\n" << joined(loaded.errors);
    }
    const LoadedReference reference =
        load_reference(std::string{OEME_EXAMPLES} + "/reference.toml");
    ASSERT_TRUE(reference.ok()) << joined(reference.errors);
    EXPECT_EQ(reference.data.symbols.size(), 3U);
    EXPECT_EQ(reference.data.accounts.size(), 2U);
    const LoadedConfig primary = load_config(std::string{OEME_EXAMPLES} + "/primary.toml");
    const LoadedConfig standby = load_config(std::string{OEME_EXAMPLES} + "/standby.toml");
    EXPECT_EQ(primary.config.replication_port, 9500);
    EXPECT_EQ(standby.config.replication_port, 9500);
    EXPECT_EQ(standby.config.standby_of, "192.0.2.1:9500");
}

constexpr std::string_view kUnarchived = "[journal]\nenabled = true\ndir = \"/var/lib/oeme\"\n";

TEST(NodeSettings, TheProductionProfileRefusesWhatItFindsAndOtherwiseWarns) {
    const LoadedConfig refused =
        parse_config(std::string{"[node]\nprofile = \"production\"\n"} + std::string{kUnarchived});
    EXPECT_FALSE(refused.ok());
    EXPECT_TRUE(has(refused.errors, "journal.archive_command: empty with the journal on"))
        << joined(refused.errors);
    EXPECT_TRUE(has(refused.errors, "admin.adjust_limit")) << joined(refused.errors);
    EXPECT_TRUE(has(refused.errors, "admin.operators")) << joined(refused.errors);
    const LoadedConfig warned = parse_config(kUnarchived);
    EXPECT_TRUE(warned.ok()) << joined(warned.errors);
    EXPECT_TRUE(warned.config.profile.empty());
    const LoadedConfig safe =
        parse_config(std::string{"[node]\nprofile = \"production\"\n"} + std::string{kUnarchived}
                     + "archive_command = \"archive-copy.sh %p %f /srv/archive\"\n"
                       "[admin]\nadjust_limit = 1000\noperators = \"/etc/oeme/operators\"\n");
    EXPECT_TRUE(safe.ok()) << joined(safe.errors);
}

TEST(NodeSettings, AnUnknownProfileIsAnError) {
    const LoadedConfig loaded = parse_config("[node]\nprofile = \"prod\"\n");
    EXPECT_FALSE(loaded.ok());
    EXPECT_TRUE(has(loaded.errors, "node.profile: \"prod\" is not")) << joined(loaded.errors);
    EXPECT_TRUE(parse_config("[node]\nprofile = \"\"\n").ok());
}

TEST(NodeSettings, TheProductionExamplesPassEveryRule) {
    const std::string folder = std::string{OEME_EXAMPLES} + "/production/";
    std::vector<LoadedConfig> nodes;
    for (const char* name : {"primary.toml", "standby.toml", "witness.toml"}) {
        LoadedConfig loaded = load_config(folder + name);
        EXPECT_TRUE(loaded.ok()) << name << "\n" << joined(loaded.errors);
        EXPECT_TRUE(profile::production(loaded.config)) << name;
        EXPECT_TRUE(profile::findings(loaded.config).empty())
            << name << "\n"
            << joined(profile::findings(loaded.config));
        for (const std::int64_t port :
             {std::int64_t{loaded.config.replication_port},
              std::int64_t{loaded.config.metrics_port}, loaded.config.gateway_port,
              loaded.config.feed_port, loaded.config.witness_port}) {
            EXPECT_NE(port, 9100) << name;
        }
        nodes.push_back(std::move(loaded));
    }
    ASSERT_EQ(nodes.size(), 3U);
    const NodeConfig& primary = nodes[0].config;
    EXPECT_EQ(primary.replication_port, 9500);
    EXPECT_EQ(nodes[1].config.replication_port, 9500);
    EXPECT_EQ(nodes[1].config.standby_of, "192.0.2.1:9500");
    EXPECT_NE(primary.journal_archive_command.find("/usr/local/share/oeme/scripts/"
                                                   "archive-copy.sh"),
              std::string::npos);

    const LoadedReference reference = load_reference(folder + "reference.toml");
    ASSERT_TRUE(reference.ok()) << joined(reference.errors);
    EXPECT_TRUE(profile::findings(primary, reference.data).empty())
        << joined(profile::findings(primary, reference.data));
    for (const ReferenceSymbol& symbol : reference.data.symbols) {
        EXPECT_GT(symbol.spec.band_bps, 0) << symbol.spec.symbol_id;
        EXPECT_GT(symbol.spec.max_order_notional, 0) << symbol.spec.symbol_id;
    }

    const LoadedConfig first_run = load_config(std::string{OEME_EXAMPLES} + "/primary.toml");
    ASSERT_TRUE(first_run.ok()) << joined(first_run.errors);
    const std::vector<std::string> found = profile::findings(first_run.config);
    EXPECT_TRUE(has(found, "journal.archive_command")) << joined(found);
    EXPECT_TRUE(has(found, "admin.adjust_limit")) << joined(found);
    EXPECT_TRUE(has(found, "admin.operators")) << joined(found);
    const LoadedReference first_reference =
        load_reference(std::string{OEME_EXAMPLES} + "/reference.toml");
    ASSERT_TRUE(first_reference.ok()) << joined(first_reference.errors);
    EXPECT_TRUE(has(profile::unbanded_symbols(first_reference.data), "symbol 240"));
}

constexpr std::string_view kSymbol = R"(
[[symbol]]
id = 240
base_currency = 11
quote_currency = 15
base_scale = 100
quote_scale = 10
taker_fee = 2
maker_fee = 1
)";

TEST(ReferenceData, ReadsEachTableInOrder) {
    const LoadedReference loaded = parse_reference(std::string{kSymbol} + R"(
[[symbol]]
id = 300
type = "FUTURES_CONTRACT"
base_currency = 11
quote_currency = 15
base_scale = 1
quote_scale = 1
margin_buy = 2200
margin_sell = 3210
maintenance_margin_bps = 5000
max_order_size = 1000
group = 3
status = "HALTED"
shard = 1

[[account_class]]
id = 4
groups = 8
max_orders = 10
max_position = 500
mode = "CLOSE_ONLY"

[[account]]
uid = 100
count = 10
class = 4

[[deposit]]
uid = 102
count = 3
currency = 15
amount = 1000
)");
    ASSERT_TRUE(loaded.ok()) << joined(loaded.errors);
    const ReferenceData& d = loaded.data;
    ASSERT_EQ(d.symbols.size(), 2U);
    EXPECT_EQ(d.symbols[0].spec.symbol_id, 240);
    EXPECT_EQ(d.symbols[0].spec.base_scale_k, 100);
    EXPECT_EQ(d.symbols[0].spec.taker_fee, 2);
    EXPECT_EQ(d.symbols[0].status, "TRADING");
    EXPECT_EQ(d.symbols[0].shard, -1);
    const auto& futures = d.symbols[1];
    EXPECT_EQ(futures.spec.type, core::SymbolType::FUTURES_CONTRACT);
    EXPECT_EQ(futures.spec.margin_sell, 3210);
    EXPECT_EQ(futures.spec.maintenance_margin_bps, 5000);
    EXPECT_EQ(futures.spec.max_order_size, 1000);
    EXPECT_EQ(futures.spec.group, 3);
    EXPECT_EQ(futures.status, "HALTED");
    EXPECT_EQ(futures.shard, 1);
    ASSERT_EQ(d.account_classes.size(), 1U);
    EXPECT_EQ(d.account_classes[0].id, 4);
    EXPECT_EQ(d.account_classes[0].groups, 8);
    EXPECT_EQ(d.account_classes[0].max_orders, 10);
    EXPECT_EQ(d.account_classes[0].max_position, 500);
    EXPECT_EQ(d.account_classes[0].mode, "CLOSE_ONLY");
    ASSERT_EQ(d.accounts.size(), 1U);
    EXPECT_EQ(d.accounts[0].uid, 100);
    EXPECT_EQ(d.accounts[0].count, 10);
    EXPECT_EQ(d.accounts[0].account_class, 4);
    ASSERT_EQ(d.deposits.size(), 1U);
    EXPECT_EQ(d.deposits[0].amount, 1000);
}

TEST(ReferenceData, FeesInBasisPointsAndAClassDiscountAreRead) {
    const LoadedReference loaded = parse_reference(R"(
[[symbol]]
id = 241
base_currency = 11
quote_currency = 15
base_scale = 1
quote_scale = 1
taker_fee = 10
maker_fee = 5
fee_mode = "BPS"

[[account_class]]
id = 2
fee_discount_bps = 2500
)");
    ASSERT_TRUE(loaded.ok()) << joined(loaded.errors);
    ASSERT_EQ(loaded.data.symbols.size(), 1U);
    EXPECT_EQ(loaded.data.symbols[0].spec.fee_mode, core::FeeMode::BPS);
    ASSERT_EQ(loaded.data.account_classes.size(), 1U);
    EXPECT_EQ(loaded.data.account_classes[0].fee_discount_bps, 2'500);

    const auto errors_of = [](const std::string& text) {
        return parse_reference(text, "r").errors;
    };
    EXPECT_TRUE(has(errors_of("[[symbol]]\nid = 5\nbase_currency = 1\nquote_currency = 2\n"
                              "base_scale = 1\nquote_scale = 1\ntaker_fee = 10001\n"
                              "fee_mode = \"BPS\"\n"),
                    "above 10000 under fee_mode BPS"));
    EXPECT_FALSE(errors_of("[[account_class]]\nid = 2\nfee_discount_bps = 10001\n").empty());
}

TEST(ReferenceData, AKeyOrATableItDoesNotKnowIsAnErrorThatSaysWhere) {
    const LoadedReference loaded =
        parse_reference("[[symbol]]\nid = 1\ncolour = 2\n\n[[currency]]\nid = 3\n", "ref.toml");
    EXPECT_TRUE(has(loaded.errors, "ref.toml:3:1: symbol.colour: no such setting"))
        << joined(loaded.errors);
    EXPECT_TRUE(has(loaded.errors, "currency: no such table")) << joined(loaded.errors);
    EXPECT_TRUE(
        has(parse_reference("[symbol]\nid = 1\n").errors, "wants an array of tables, [[symbol]]"));
    EXPECT_TRUE(has(parse_reference("[[symbol]]\nid = 0\n").errors, "symbol.id"));
    EXPECT_TRUE(has(parse_reference("[[account_class]]\nid = 256\n").errors, "account_class.id"));
    EXPECT_TRUE(has(parse_reference("[[symbol]]\nstatus = \"OPEN\"\n").errors, "symbol.status"));
}

TEST(ReferenceData, ASymbolMayOpenInAnAuctionBeDelistedAndCarryAVolatilityHalt) {
    const LoadedReference loaded =
        parse_reference(std::string{kSymbol}
                        + "status = \"AUCTION\"\nhalt_bps = 150\n"
                          "halt_auction_s = 30\nhalt_reference_s = 60\n");
    ASSERT_TRUE(loaded.ok()) << joined(loaded.errors);
    ASSERT_EQ(loaded.data.symbols.size(), 1U);
    EXPECT_EQ(loaded.data.symbols[0].status, "AUCTION");
    EXPECT_EQ(loaded.data.symbols[0].halt_bps, 150);
    EXPECT_EQ(loaded.data.symbols[0].halt_auction_s, 30);
    EXPECT_EQ(loaded.data.symbols[0].halt_reference_s, 60);
    EXPECT_TRUE(parse_reference(std::string{kSymbol} + "status = \"DELISTED\"\n").ok());
    EXPECT_TRUE(has(parse_reference(std::string{kSymbol} + "halt_bps = 10001\n").errors,
                    "symbol.halt_bps"));
    EXPECT_TRUE(has(parse_reference(std::string{kSymbol} + "halt_auction_s = -1\n").errors,
                    "symbol.halt_auction_s"));
    EXPECT_TRUE(has(parse_reference(std::string{kSymbol} + "halt_reference_s = 86401\n").errors,
                    "symbol.halt_reference_s"));
}

TEST(ReferenceData, TheRulesBetweenKeysAndTablesAreChecked) {
    const auto errors_of = [](const std::string& text) {
        return parse_reference(text, "r").errors;
    };
    EXPECT_TRUE(
        has(errors_of(std::string{kSymbol} + std::string{kSymbol}), "symbol 240 is given twice"));
    EXPECT_TRUE(has(errors_of("[[symbol]]\nid = 5\n"), "needs base_currency and quote_currency"));
    EXPECT_TRUE(
        has(errors_of("[[symbol]]\nid = 5\nbase_currency = 1\nquote_currency = 2\nbase_scale = 1\n"
                      "quote_scale = 1\ntaker_fee = 0\nmaker_fee = 1\n"),
            "taker_fee is less than maker_fee"));
    EXPECT_TRUE(
        has(errors_of(std::string{kSymbol} + "margin_buy = 5\n"), "a spot pair has no margin"));
    EXPECT_TRUE(
        has(errors_of(std::string{kSymbol} + "type = \"OPTION\"\n"), "options are not traded"));
    EXPECT_TRUE(has(errors_of(std::string{kSymbol} + "type = \"FUTURES_CONTRACT\"\n"),
                    "a futures contract's quote_scale is 1"));
    EXPECT_TRUE(has(errors_of(std::string{kSymbol} + "min_price = 9\nmax_price = 3\n"),
                    "min_price is above"));
    EXPECT_TRUE(has(errors_of("[[account_class]]\nid = 2\n[[account_class]]\nid = 2\n"),
                    "class 2 is given twice"));
    EXPECT_TRUE(
        has(errors_of("[[account]]\nuid = 1\ncount = 5\n[[account]]\nuid = 3\n"), "given twice"));
    EXPECT_TRUE(
        has(errors_of("[[account]]\nuid = 1\nclass = 9\n"), "class 9 is not an account_class"));
    EXPECT_TRUE(has(
        errors_of("[[account]]\nuid = 1\ncount = 5\n[[deposit]]\nuid = 4\ncount = 3\ncurrency = 1\n"
                  "amount = 1\n"),
        "not all in one [[account]]"));
    EXPECT_TRUE(
        errors_of("[[account]]\nuid = 1\ncount = 5\n[[deposit]]\nuid = 3\ncount = 3\ncurrency = 1\n"
                  "amount = 1\n")
            .empty());
}

TEST(ReferenceData, TheCheckedInTableIsGenerated) {
    std::ifstream in{OEME_REFERENCE_TABLE};
    std::stringstream text;
    text << in.rdbuf();
    EXPECT_EQ(text.str(), reference_markdown())
        << "regenerate it: oeme-config reference > deploy/config/reference.md";
}

TEST(NodeSettings, AnEvenNumberOfWitnessesOrAMalformedOneIsRefused) {
    constexpr std::string_view kEven =
        "witness.address: an odd number of witnesses, so that a majority decides";
    constexpr std::string_view kMalformed = "witness.address: each witness is host:port";
    const auto witness_errors = [](const NodeConfig& config) {
        std::vector<std::string> out;
        for (const std::string& error : validate_node(config)) {
            if (error.starts_with("witness.address")) {
                out.push_back(error);
            }
        }
        return out;
    };
    NodeConfig c;
    c.journal_dir = "/x";
    c.pipeline.journaling_enabled = true;
    c.pipeline.group_commit = true;
    c.pipeline.replication = true;
    c.replication_port = 9100;
    for (const char* odd : {"w:9300", "w1:9300,w2:9300,w3:9300", "a:1,b:2,c:3,d:4,e:5"}) {
        c.witness_address = odd;
        EXPECT_EQ(witness_errors(c), std::vector<std::string>{}) << odd;
    }
    for (const char* even : {"w1:9300,w2:9300", "a:1,b:2,c:3,d:4"}) {
        c.witness_address = even;
        EXPECT_EQ(witness_errors(c), std::vector<std::string>{std::string{kEven}}) << even;
    }
    for (const char* malformed :
         {":9300", "w:", "w", "w1:9300,,w3:9300", "w1:9300,w2:9300,", "w1:9300,w2"}) {
        c.witness_address = malformed;
        EXPECT_EQ(witness_errors(c), std::vector<std::string>{std::string{kMalformed}})
            << malformed;
    }
}

TEST(ReferenceData, TheDocumentationHasEveryTable) {
    const std::string text = reference_markdown();
    for (const char* heading :
         {"### [[symbol]]", "### [[account_class]]", "### [[account]]", "### [[deposit]]",
          "`symbol.maintenance_margin_bps`", "`deposit.amount`"}) {
        EXPECT_NE(text.find(heading), std::string::npos) << heading;
    }
}

} // namespace
} // namespace oeme::config
