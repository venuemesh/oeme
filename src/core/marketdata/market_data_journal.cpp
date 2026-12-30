// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/marketdata/market_data_journal.hpp"

#include "oeme/core/common/crc32.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <utility>

namespace oeme::core {

namespace {

constexpr std::size_t kHeaderBytes = 16;

bool write_all(int fd, std::span<const std::byte> bytes) {
    while (!bytes.empty()) {
        const ssize_t wrote = ::write(fd, bytes.data(), bytes.size());
        if (wrote < 0 && errno == EINTR) {
            continue;
        }
        if (wrote <= 0) {
            return false;
        }
        bytes = bytes.subspan(static_cast<std::size_t>(wrote));
    }
    return true;
}

bool sync_folder_of(const std::filesystem::path& path) {
    const std::filesystem::path folder =
        path.has_parent_path() ? path.parent_path() : std::filesystem::path{"."};
    const int fd = ::open(folder.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        return false;
    }
    const bool synced = ::fsync(fd) == 0;
    ::close(fd);
    return synced;
}

} // namespace

MarketDataJournal::MarketDataJournal(std::filesystem::path path, std::size_t block_records)
    : path_{std::move(path)}, block_records_{block_records == 0 ? 1 : block_records} {
    std::error_code ec;
    const bool existed = std::filesystem::exists(path_, ec);
    fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    failed_ = fd_ < 0 || (!existed && !sync_folder_of(path_));
}

MarketDataJournal::~MarketDataJournal() {
    static_cast<void>(flush());
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

void MarketDataJournal::append(const MarketDataMessage& m) {
    if (failed_) {
        return;
    }
    pending_.write_i64(m.seq);
    pending_.write_i64(m.order_id);
    pending_.write_i64(m.price);
    pending_.write_i64(m.size);
    pending_.write_i64(m.orders);
    pending_.write_i64(m.trade_id);
    pending_.write_i64(m.taker_order_id);
    pending_.write_i64(m.ask_price);
    pending_.write_i64(m.ask_size);
    pending_.write_i32(m.symbol);
    pending_.write_i8(static_cast<std::int8_t>(m.type));
    pending_.write_i8(to_code(m.side));
    if (++pending_count_ >= block_records_) {
        static_cast<void>(flush());
    }
}

bool MarketDataJournal::flush(bool durable) {
    if (failed_) {
        return false;
    }
    if (pending_count_ != 0) {
        const std::vector<std::byte> records = pending_.take();
        BytesWriter header;
        header.write_i32(kMagic);
        header.write_i32(kVersion);
        header.write_i32(static_cast<std::int32_t>(pending_count_));
        header.write_i32(static_cast<std::int32_t>(crc32(records)));
        pending_count_ = 0;
        pending_ = BytesWriter{};
        if (!write_all(fd_, header.bytes()) || !write_all(fd_, records)) {
            failed_ = true;
            return false;
        }
    }
    if (durable && ::fdatasync(fd_) != 0) {
        failed_ = true;
        return false;
    }
    return true;
}

std::vector<MarketDataMessage> MarketDataJournal::read(std::span<const std::byte> bytes,
                                                       bool& torn) {
    std::vector<MarketDataMessage> out;
    torn = false;
    while (!bytes.empty()) {
        if (bytes.size() < kHeaderBytes) {
            torn = true;
            return out;
        }
        BytesReader header{bytes.first(kHeaderBytes)};
        const auto magic = header.read_i32();
        const auto version = header.read_i32();
        const auto count = header.read_i32();
        const auto crc = header.read_i32();
        if (magic != kMagic || version != kVersion || !count || *count <= 0 || !crc) {
            torn = true;
            return out;
        }
        const std::size_t length = static_cast<std::size_t>(*count) * kRecordBytes;
        if (bytes.size() - kHeaderBytes < length) {
            torn = true;
            return out;
        }
        const std::span<const std::byte> records = bytes.subspan(kHeaderBytes, length);
        if (static_cast<std::int32_t>(crc32(records)) != *crc) {
            torn = true;
            return out;
        }
        BytesReader in{records};
        for (std::int32_t i = 0; i < *count; ++i) {
            MarketDataMessage m;
            m.seq = *in.read_i64();
            m.order_id = *in.read_i64();
            m.price = *in.read_i64();
            m.size = *in.read_i64();
            m.orders = *in.read_i64();
            m.trade_id = *in.read_i64();
            m.taker_order_id = *in.read_i64();
            m.ask_price = *in.read_i64();
            m.ask_size = *in.read_i64();
            m.symbol = *in.read_i32();
            const std::int8_t type = *in.read_i8();
            const std::optional<OrderAction> side = from_code<OrderAction>(*in.read_i8());
            if (type < 0 || type > static_cast<std::int8_t>(MarketDataType::STATUS)
                || !side.has_value()) {
                torn = true;
                return out;
            }
            m.type = static_cast<MarketDataType>(type);
            m.side = *side;
            out.push_back(m);
        }
        bytes = bytes.subspan(kHeaderBytes + length);
    }
    return out;
}

} // namespace oeme::core
