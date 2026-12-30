// SPDX-License-Identifier: Apache-2.0

#include "oeme/config/profile.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace oeme::config::profile {
namespace {

NodeConfig safe_primary() {
    NodeConfig c;
    c.profile = std::string{kProduction};
    c.pipeline.journaling_enabled = true;
    c.journal_dir = "/var/lib/oeme";
    c.journal_archive_command = "archive-copy.sh %p %f /srv/archive";
    c.admin = true;
    c.admin_adjust_limit = 1'000'000;
    c.admin_operators = "/etc/oeme/operators";
    c.tick_ms = 100;
    return c;
}

NodeConfig witness_node() {
    NodeConfig c;
    c.role = "WITNESS";
    c.journal_dir = "/var/lib/oeme";
    c.witness_port = 9300;
    return c;
}

ReferenceSymbol symbol(std::int32_t id,
                       std::string status,
                       std::int32_t band_bps,
                       std::int64_t halt_bps) {
    ReferenceSymbol s;
    s.spec.symbol_id = id;
    s.spec.base_currency = 11;
    s.spec.quote_currency = 15;
    s.spec.base_scale_k = 100;
    s.spec.quote_scale_k = 10;
    s.spec.band_bps = band_bps;
    s.status = std::move(status);
    s.halt_bps = halt_bps;
    return s;
}

TEST(ProductionProfile, OnlyTheWordProductionIsTheProfile) {
    NodeConfig c;
    EXPECT_FALSE(production(c));
    c.profile = "production";
    EXPECT_TRUE(production(c));
    c.profile = "Production";
    EXPECT_FALSE(production(c));
}

TEST(ProductionProfile, ASafePrimaryHasNoFinding) {
    const NodeConfig c = safe_primary();
    EXPECT_TRUE(findings(c).empty());
    ReferenceData data;
    data.symbols.push_back(symbol(240, "TRADING", 1'000, 500));
    EXPECT_TRUE(findings(c, data).empty());
}

TEST(ProductionProfile, AJournalWithoutAnArchiveIsFound) {
    NodeConfig c = safe_primary();
    c.journal_archive_command.clear();
    const std::string found = archive(c);
    EXPECT_EQ(found.rfind("journal.archive_command: ", 0), 0U) << found;
    EXPECT_TRUE(archive(safe_primary()).empty());
    c.pipeline.journaling_enabled = false;
    EXPECT_TRUE(archive(c).empty());
    NodeConfig w = witness_node();
    w.pipeline.journaling_enabled = true;
    EXPECT_TRUE(archive(w).empty());
}

TEST(ProductionProfile, ANonLoopbackReplicationAddressWithoutAKeyIsFound) {
    NodeConfig c = safe_primary();
    c.pipeline.replication = true;
    c.replication_port = 9500;
    c.replication_address = "192.0.2.1";
    const std::string found = cluster_key(c);
    EXPECT_NE(found.find("replication.address names 192.0.2.1"), std::string::npos) << found;
    EXPECT_EQ(found.rfind("replication.key_file: ", 0), 0U) << found;
    c.replication_key_file = "/etc/oeme/cluster.key";
    EXPECT_TRUE(cluster_key(c).empty());
    c.replication_key_file.clear();
    for (const char* loopback : {"127.0.0.1", "127.1.2.3", "localhost", "::1"}) {
        c.replication_address = loopback;
        EXPECT_TRUE(cluster_key(c).empty()) << loopback;
    }
    c.replication_address = "192.0.2.1";
    c.pipeline.replication = false;
    EXPECT_TRUE(cluster_key(c).empty());
    c.replication_async_port = 9600;
    EXPECT_NE(cluster_key(c).find("replication.address"), std::string::npos);
}

TEST(ProductionProfile, ARemotePeerInStandbyOfOrWitnessAddressWithoutAKeyIsFound) {
    NodeConfig c = safe_primary();
    c.standby_of = "127.0.0.1:9500,192.0.2.2:9500";
    EXPECT_NE(cluster_key(c).find("standby.of names 192.0.2.2"), std::string::npos)
        << cluster_key(c);
    c.standby_of = "127.0.0.1:9500,[::1]:9500";
    EXPECT_TRUE(cluster_key(c).empty()) << cluster_key(c);
    c.witness_address = "192.0.2.3:9300";
    EXPECT_NE(cluster_key(c).find("witness.address names 192.0.2.3"), std::string::npos)
        << cluster_key(c);
    c.replication_key_file = "/etc/oeme/cluster.key";
    EXPECT_TRUE(cluster_key(c).empty());
}

TEST(ProductionProfile, AWitnessListeningOffLoopbackWithoutAKeyIsFound) {
    NodeConfig w = witness_node();
    w.witness_listen_address = "192.0.2.3";
    EXPECT_NE(cluster_key(w).find("witness.listen_address names 192.0.2.3"), std::string::npos)
        << cluster_key(w);
    w.replication_key_file = "/etc/oeme/cluster.key";
    EXPECT_TRUE(cluster_key(w).empty());
    w.replication_key_file.clear();
    w.witness_listen_address = "127.0.0.1";
    EXPECT_TRUE(cluster_key(w).empty());
}

TEST(ProductionProfile, AnAdjustLimitOfZeroWithAdminOnIsFound) {
    NodeConfig c = safe_primary();
    c.admin_adjust_limit = 0;
    EXPECT_EQ(adjust_limit(c).rfind("admin.adjust_limit: ", 0), 0U) << adjust_limit(c);
    EXPECT_TRUE(adjust_limit(safe_primary()).empty());
    c.admin = false;
    EXPECT_TRUE(adjust_limit(c).empty());
    NodeConfig w = witness_node();
    w.admin_adjust_limit = 0;
    EXPECT_TRUE(adjust_limit(w).empty());
}

TEST(ProductionProfile, AnAdminSocketWithoutOperatorsIsFound) {
    NodeConfig c = safe_primary();
    c.admin_operators.clear();
    EXPECT_EQ(operators(c).rfind("admin.operators: ", 0), 0U) << operators(c);
    EXPECT_TRUE(operators(safe_primary()).empty());
    c.admin = false;
    EXPECT_TRUE(operators(c).empty());
    EXPECT_TRUE(operators(witness_node()).empty());
}

TEST(ProductionProfile, AFundingIntervalWithMarksFromTheBooksIsFound) {
    NodeConfig c = safe_primary();
    c.futures_funding_interval_s = 28'800;
    c.futures_mark_source = "BOOK";
    EXPECT_EQ(funding_without_index(c).rfind("futures.funding_interval_s: ", 0), 0U)
        << funding_without_index(c);
    c.futures_mark_source = "ADMIN";
    EXPECT_TRUE(funding_without_index(c).empty());
    c.futures_mark_source = "BOOK";
    c.futures_funding_interval_s = 0;
    EXPECT_TRUE(funding_without_index(c).empty());
}

TEST(ProductionProfile, AdminMarksWithTheAdminSocketOffAreFound) {
    NodeConfig c = safe_primary();
    c.futures_mark_source = "ADMIN";
    c.admin = false;
    EXPECT_EQ(admin_marks_without_admin(c).rfind("futures.mark_source: ", 0), 0U)
        << admin_marks_without_admin(c);
    c.admin = true;
    EXPECT_TRUE(admin_marks_without_admin(c).empty());
    c.admin = false;
    c.futures_mark_source = "BOOK";
    EXPECT_TRUE(admin_marks_without_admin(c).empty());
}

TEST(ProductionProfile, ATradingSymbolWithoutABandIsFound) {
    ReferenceData data;
    data.symbols.push_back(symbol(240, "TRADING", 0, 0));
    data.symbols.push_back(symbol(241, "TRADING", 1'000, 0));
    data.symbols.push_back(symbol(242, "HALTED", 0, 0));
    data.symbols.push_back(symbol(243, "AUCTION", 0, 0));
    const std::vector<std::string> found = unbanded_symbols(data);
    ASSERT_EQ(found.size(), 1U);
    EXPECT_EQ(found[0].rfind("symbol 240: band_bps 0", 0), 0U) << found[0];
    data.symbols[0].spec.band_bps = 500;
    EXPECT_TRUE(unbanded_symbols(data).empty());
}

TEST(ProductionProfile, AHaltWithoutTicksIsFound) {
    NodeConfig c = safe_primary();
    c.tick_ms = 0;
    ReferenceData data;
    data.symbols.push_back(symbol(240, "TRADING", 1'000, 500));
    data.symbols.push_back(symbol(241, "TRADING", 1'000, 0));
    const std::vector<std::string> found = halts_without_ticks(c, data);
    ASSERT_EQ(found.size(), 1U);
    EXPECT_EQ(found[0].rfind("symbol 240: halt_bps set while node.tick_ms is 0", 0), 0U)
        << found[0];
    c.tick_ms = 100;
    EXPECT_TRUE(halts_without_ticks(c, data).empty());
}

TEST(ProductionProfile, AWitnessNamedByHostNameIsFound) {
    NodeConfig c = safe_primary();
    c.replication_key_file = "/etc/oeme/cluster.key";
    EXPECT_TRUE(witness_by_name(c).empty()) << "no witness";
    c.witness_address = "192.0.2.3:9300, 192.0.2.4:9300,\t192.0.2.5:9300";
    EXPECT_TRUE(witness_by_name(c).empty()) << witness_by_name(c);
    c.witness_address = "localhost:9300";
    EXPECT_TRUE(witness_by_name(c).empty()) << witness_by_name(c);

    c.witness_address = "192.0.2.3:9300,witness-b:9300,192.0.2.5:9300";
    const std::string found = witness_by_name(c);
    EXPECT_EQ(found.rfind("witness.address: names witness-b, not an address", 0), 0U) << found;
    EXPECT_EQ(findings(c), std::vector<std::string>{found});
    for (const char* malformed :
         {"256.1.1.1:9300", "192.0.2:9300", "1.2.3.4.5:9300", "1.2.3.:9300", "1.2.3.0004:9300"}) {
        c.witness_address = malformed;
        EXPECT_FALSE(witness_by_name(c).empty()) << malformed << " taken for an address";
    }

    NodeConfig w = witness_node();
    w.witness_address = "witness-b:9300";
    EXPECT_TRUE(witness_by_name(w).empty()) << witness_by_name(w);
}

TEST(ProductionProfile, TheFindingsCollectEveryRuleInOrder) {
    NodeConfig c = safe_primary();
    c.journal_archive_command.clear();
    c.admin_adjust_limit = 0;
    c.admin_operators.clear();
    c.futures_funding_interval_s = 3'600;
    const std::vector<std::string> found = findings(c);
    ASSERT_EQ(found.size(), 4U);
    EXPECT_EQ(found[0], archive(c));
    EXPECT_EQ(found[1], adjust_limit(c));
    EXPECT_EQ(found[2], operators(c));
    EXPECT_EQ(found[3], funding_without_index(c));

    c.tick_ms = 0;
    ReferenceData data;
    data.symbols.push_back(symbol(240, "TRADING", 0, 500));
    const std::vector<std::string> over_data = findings(c, data);
    ASSERT_EQ(over_data.size(), 2U);
    EXPECT_EQ(over_data[0], unbanded_symbols(data)[0]);
    EXPECT_EQ(over_data[1], halts_without_ticks(c, data)[0]);
}

} // namespace
} // namespace oeme::config::profile
