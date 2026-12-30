// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <cstdint>
#include <string>

namespace oeme::config {

struct NodeConfig {
    core::ExchangeCoreConfig core{};
    core::PipelineConfig pipeline{};

    std::string journal_dir{};
    /// The replication, witness and metrics ports trust whoever reaches them: loopback unless told.
    std::string replication_address = "127.0.0.1";
    std::uint16_t replication_port = 0;
    /// The same file on both nodes and the witness; empty: peers prove nothing.
    std::string replication_key_file{};
    std::string replication_cluster = "oeme";
    bool replication_frame_mac = true;
    std::string metrics_address = "127.0.0.1";
    std::uint16_t metrics_port = 0;

    bool jitter = false;
    int jitter_cpu = -1;
    std::int64_t jitter_threshold_ns = 10'000;
    std::int64_t jitter_interval_ms = 10'000;

    std::string role = "PRIMARY";
    std::string profile{};
    std::string name = "oeme";
    std::int64_t node_id = 1;
    /// A newer epoch written in the node's folder wins over this.
    std::int64_t epoch = 1;
    std::string reference{};

    std::int64_t snapshot_interval_s = 300;
    std::int64_t snapshot_keep = 2;
    std::string accept_rules{};
    std::int64_t balance_report_s = 60;
    std::int64_t stall_s = 20;
    std::int64_t stop_drain_s = 30;
    /// A recovery reads a partition whole, so a smaller one bounds memory.
    std::int64_t journal_partition_mb = 256;
    std::string journal_archive_command{};
    std::int64_t journal_archive_poll_ms = 1'000;

    std::int64_t replication_probe_s = 300;
    std::int64_t replication_restart_wait_s = 30;
    bool replication_restart_alone = false;
    std::uint16_t replication_async_port = 0;

    std::string standby_of{};
    std::string standby_ack = "WRITTEN";
    std::int64_t standby_queue_mb = 1'024;
    std::int64_t standby_silence_ms = 0;

    std::string witness_address{};
    std::string witness_listen_address = "127.0.0.1";
    std::int64_t witness_port = 0;
    std::int64_t witness_lease_ms = 300;
    std::int64_t witness_idle_timeout_ms = 60'000;
    std::int64_t witness_connections_per_address = 16;
    std::int64_t witness_progress_ms = 5'000;

    std::int64_t tick_ms = 0;

    std::string gateway_address = "0.0.0.0";
    std::int64_t gateway_port = 0;
    std::string gateway_sessions{};
    std::int64_t gateway_resend_messages = 16'384;
    std::int64_t gateway_history_messages = 4'096;
    std::int64_t gateway_drop_copy_history = 65'536;
    std::int64_t gateway_heartbeat_ms = 1'000;
    std::int64_t gateway_idle_timeout_ms = 10'000;
    std::int64_t gateway_login_timeout_ms = 5'000;
    std::int64_t gateway_first_bytes_ms = 1'000;
    std::int64_t gateway_reconnect_grace_ms = 10'000;
    std::int64_t gateway_waiting_per_address = 16;
    std::int64_t gateway_send_buffer_kb = 4'096;
    std::int64_t gateway_cpu = -1;
    bool gateway_spin = false;
    bool gateway_proxy_protocol = false;
    std::int64_t gateway_busy_percent = 0;
    std::int64_t gateway_answer_spill_limit = 262'144;
    std::int64_t gateway_account_order_rate = 0;
    std::int64_t gateway_account_order_burst = 0;
    std::int64_t gateway_account_cancel_rate = 0;
    std::int64_t gateway_account_cancel_burst = 0;
    std::int64_t admin_adjust_limit = 0;

    std::string feed_address = "0.0.0.0";
    std::int64_t feed_port = 0;
    std::int64_t feed_queue_mb = 64;
    std::int64_t feed_send_buffer_kb = 16'384;
    std::int64_t feed_max_depth = 50;
    std::int64_t feed_connections_per_address = 64;
    std::int64_t feed_subscribe_timeout_ms = 5'000;
    std::int64_t feed_cpu = -1;
    bool feed_proxy_protocol = false;
    std::int64_t feed_trade_history = 10'000;
    std::int64_t feed_max_subscribers = 10'000;
    std::int64_t feed_buffer_budget_mb = 4'096;
    std::int64_t feed_retransmit_batches = 0;
    std::int64_t feed_stats_ms = 1'000;
    std::int64_t feed_conflate_kb = 1'024;

    bool admin = true;
    std::string admin_socket_group{};
    std::string admin_operators{};
    std::int64_t admin_client_timeout_ms = 10'000;

    std::int64_t futures_mark_ms = 1'000;
    std::string futures_mark_source = "BOOK";
    std::int64_t futures_liquidation_band_bps = 500;
    std::int64_t futures_funding_interval_s = 0;
    std::int64_t futures_funding_cap_bps = 75;
};

} // namespace oeme::config
