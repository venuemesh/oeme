// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/marketdata/market_data_engine.hpp"

#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <vector>

namespace oeme::core {

// Block: magic, version, record count, CRC-32 of the records, then fixed 78-byte records. A torn
// block fails its checksum and ends the readable part.
class MarketDataJournal {
public:
    static constexpr std::int32_t kMagic = 0x4D444A31; // "MDJ1"
    static constexpr std::int32_t kVersion = 1;
    static constexpr std::size_t kRecordBytes = 78;

    explicit MarketDataJournal(std::filesystem::path path, std::size_t block_records = 4'096);
    ~MarketDataJournal();
    MarketDataJournal(const MarketDataJournal&) = delete;
    MarketDataJournal& operator=(const MarketDataJournal&) = delete;

    void append(const MarketDataMessage& message);
    [[nodiscard]] bool flush(bool durable = false);

    /// Permanent, since a partial block hides every later one.
    [[nodiscard]] bool failed() const noexcept { return failed_; }
    [[nodiscard]] std::size_t waiting() const noexcept { return pending_count_; }

    [[nodiscard]] static std::vector<MarketDataMessage> read(std::span<const std::byte> bytes,
                                                             bool& torn);

private:
    std::filesystem::path path_;
    std::size_t block_records_;
    BytesWriter pending_;
    std::size_t pending_count_ = 0;
    int fd_ = -1;
    bool failed_ = false;
};

} // namespace oeme::core
