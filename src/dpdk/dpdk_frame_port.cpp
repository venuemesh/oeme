// SPDX-License-Identifier: Apache-2.0

#include "oeme/dpdk/dpdk_frame_port.hpp"

#include <rte_eal.h>
#include <rte_errno.h>
#include <rte_ethdev.h>
#include <rte_ether.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>

#include <sched.h>

#include <algorithm>
#include <charconv>
#include <cstring>
#include <mutex>
#include <span>
#include <stdexcept>
#include <thread>

namespace oeme::dpdk {

std::optional<Mac> parse_mac(std::string_view text) {
    Mac mac{};
    for (std::size_t i = 0; i < mac.size(); ++i) {
        if (text.size() < 2) {
            return std::nullopt;
        }
        unsigned value = 0;
        const auto [end, error] = std::from_chars(text.data(), text.data() + 2, value, 16);
        if (error != std::errc{} || end != text.data() + 2) {
            return std::nullopt;
        }
        mac[i] = static_cast<std::uint8_t>(value);
        text.remove_prefix(2);
        if (i + 1 < mac.size()) {
            if (text.empty() || text.front() != ':') {
                return std::nullopt;
            }
            text.remove_prefix(1);
        }
    }
    return text.empty() ? std::optional<Mac>{mac} : std::nullopt;
}

namespace {

std::once_flag eal_once;
bool eal_up = false;

[[noreturn]] void failed(const std::string& what) {
    throw std::runtime_error{"dpdk: " + what + ": " + rte_strerror(rte_errno)};
}

[[noreturn]] void failed(const std::string& what, int code) {
    throw std::runtime_error{"dpdk: " + what + ": " + rte_strerror(code < 0 ? -code : code)};
}

constexpr std::uint16_t kBurst = 32;

class DpdkFramePort final : public core::FramePort {
public:
    DpdkFramePort(const DpdkPortConfig& config, rte_mempool* pool) : config_{config}, pool_{pool} {
        if (rte_eth_macaddr_get(config.port, &self_) != 0) {
            failed("the port's address");
        }
        std::memcpy(peer_.addr_bytes, config.peer.data(), config.peer.size());
        ether_type_ = rte_cpu_to_be_16(config.ether_type);
    }

    ~DpdkFramePort() override {
        flush();
        rte_pktmbuf_free_bulk(tx_.data(), tx_count_);
        if (current_ != nullptr) {
            rte_pktmbuf_free(current_);
        }
        for (std::uint16_t i = rx_at_; i < rx_count_; ++i) {
            rte_pktmbuf_free(rx_[i]);
        }
        static_cast<void>(rte_eth_dev_stop(config_.port));
    }
    DpdkFramePort(const DpdkFramePort&) = delete;
    DpdkFramePort& operator=(const DpdkFramePort&) = delete;

    [[nodiscard]] std::size_t frame_bytes() const noexcept override { return RTE_ETHER_MTU; }

    [[nodiscard]] bool send(std::span<const std::byte> frame) override {
        if (frame.size() > RTE_ETHER_MTU) {
            return false;
        }
        if (tx_count_ == kBurst) {
            flush();
            if (tx_count_ == kBurst) {
                return false;
            }
        }
        rte_mbuf* m = rte_pktmbuf_alloc(pool_);
        if (m == nullptr) {
            return false;
        }
        const auto length = static_cast<std::uint16_t>(sizeof(rte_ether_hdr) + frame.size());
        char* at = rte_pktmbuf_append(m, length);
        if (at == nullptr) {
            rte_pktmbuf_free(m);
            return false;
        }
        rte_ether_hdr header{};
        header.dst_addr = peer_;
        header.src_addr = self_;
        header.ether_type = ether_type_;
        std::memcpy(at, &header, sizeof(header));
        std::memcpy(at + sizeof(header), frame.data(), frame.size());
        tx_[tx_count_++] = m;
        return true;
    }

    void flush() override {
        if (tx_count_ == 0) {
            return;
        }
        const std::uint16_t sent = rte_eth_tx_burst(config_.port, 0, tx_.data(), tx_count_);
        // What the NIC did not take waits for the next flush, in order.
        std::copy(tx_.begin() + sent, tx_.begin() + tx_count_, tx_.begin());
        tx_count_ = static_cast<std::uint16_t>(tx_count_ - sent);
    }

    [[nodiscard]] std::span<const std::byte> next() override {
        if (current_ != nullptr) {
            rte_pktmbuf_free(current_);
            current_ = nullptr;
        }
        while (true) {
            if (rx_at_ == rx_count_) {
                rx_count_ = rte_eth_rx_burst(config_.port, 0, rx_.data(), kBurst);
                rx_at_ = 0;
                if (rx_count_ == 0) {
                    return {};
                }
            }
            rte_mbuf* m = rx_[rx_at_++];
            const auto* header = rte_pktmbuf_mtod(m, const rte_ether_hdr*);
            if (m->nb_segs != 1 || m->data_len < sizeof(rte_ether_hdr)
                || header->ether_type != ether_type_
                || !rte_is_same_ether_addr(&header->src_addr, &peer_)) {
                rte_pktmbuf_free(m); // not ours, not the peer's, or not in one piece
                continue;
            }
            current_ = m;
            const auto* data = rte_pktmbuf_mtod_offset(m, const std::byte*, sizeof(rte_ether_hdr));
            return {data, m->data_len - sizeof(rte_ether_hdr)};
        }
    }

private:
    DpdkPortConfig config_;
    rte_mempool* pool_;
    rte_ether_addr self_{};
    rte_ether_addr peer_{};
    std::uint16_t ether_type_ = 0;
    std::array<rte_mbuf*, kBurst> tx_{};
    std::uint16_t tx_count_ = 0;
    std::array<rte_mbuf*, kBurst> rx_{};
    std::uint16_t rx_count_ = 0;
    std::uint16_t rx_at_ = 0;
    rte_mbuf* current_ = nullptr;
};

} // namespace

bool start_eal(const std::vector<std::string>& eal) {
    std::call_once(eal_once, [&] {
        std::vector<std::string> words{"oeme"};
        words.insert(words.end(), eal.begin(), eal.end());
        std::vector<char*> argv;
        argv.reserve(words.size() + 1);
        for (auto& word : words) {
            argv.push_back(word.data());
        }
        argv.push_back(nullptr);
        // The EAL pins this thread and later ones inherit it, so the caller's affinity goes back.
        cpu_set_t before;
        const bool had = ::sched_getaffinity(0, sizeof(before), &before) == 0;
        eal_up = rte_eal_init(static_cast<int>(words.size()), argv.data()) >= 0;
        if (had) {
            static_cast<void>(::sched_setaffinity(0, sizeof(before), &before));
        }
    });
    return eal_up;
}

std::optional<Mac> port_mac(std::uint16_t port) {
    rte_ether_addr address{};
    if (!eal_up || rte_eth_macaddr_get(port, &address) != 0) {
        return std::nullopt;
    }
    Mac mac{};
    std::memcpy(mac.data(), address.addr_bytes, mac.size());
    return mac;
}

std::unique_ptr<core::FramePort> open_dpdk_port(const DpdkPortConfig& config) {
    // Only the peer's frames are taken, and none come from a zero or group address.
    const bool zero = std::ranges::all_of(config.peer, [](std::uint8_t byte) { return byte == 0; });
    if (zero || (config.peer[0] & 0x01U) != 0) {
        throw std::invalid_argument{
            "dpdk: the peer's address must be one host's, not zero nor a group's"};
    }
    if (!start_eal(config.eal)) {
        failed("rte_eal_init");
    }
    if (!rte_eth_dev_is_valid_port(config.port)) {
        throw std::runtime_error{"dpdk: no port " + std::to_string(config.port) + " ("
                                 + std::to_string(rte_eth_dev_count_avail()) + " found)"};
    }
    const std::string name = "xrl" + std::to_string(config.port);
    rte_mempool* pool = rte_mempool_lookup(name.c_str());
    if (pool == nullptr) {
        // Each queue's ring full, a burst each way in hand, and room to spare.
        const unsigned count = 4u * config.descriptors + 4u * kBurst + 1'023u;
        pool = rte_pktmbuf_pool_create(name.c_str(), count, 0, 0, RTE_MBUF_DEFAULT_BUF_SIZE,
                                       rte_eth_dev_socket_id(config.port));
        if (pool == nullptr) {
            failed("rte_pktmbuf_pool_create");
        }
    }
    rte_eth_conf conf{};
    int code = rte_eth_dev_configure(config.port, 1, 1, &conf);
    if (code != 0) {
        failed("rte_eth_dev_configure", code);
    }
    std::uint16_t rx_descriptors = config.descriptors;
    std::uint16_t tx_descriptors = config.descriptors;
    static_cast<void>(
        rte_eth_dev_adjust_nb_rx_tx_desc(config.port, &rx_descriptors, &tx_descriptors));
    const int socket = rte_eth_dev_socket_id(config.port);
    const unsigned queue_socket = socket < 0 ? 0U : static_cast<unsigned>(socket);
    if ((code = rte_eth_rx_queue_setup(config.port, 0, rx_descriptors, queue_socket, nullptr, pool))
        != 0) {
        failed("rte_eth_rx_queue_setup", code);
    }
    if ((code = rte_eth_tx_queue_setup(config.port, 0, tx_descriptors, queue_socket, nullptr))
        != 0) {
        failed("rte_eth_tx_queue_setup", code);
    }
    if ((code = rte_eth_dev_start(config.port)) != 0) {
        failed("rte_eth_dev_start", code);
    }
    const auto until = std::chrono::steady_clock::now() + config.link_wait;
    while (true) {
        rte_eth_link link{};
        if (rte_eth_link_get_nowait(config.port, &link) == 0
            && link.link_status == RTE_ETH_LINK_UP) {
            break;
        }
        if (std::chrono::steady_clock::now() >= until) {
            static_cast<void>(rte_eth_dev_stop(config.port));
            throw std::runtime_error{"dpdk: the link of port " + std::to_string(config.port)
                                     + " did not come up"};
        }
        std::this_thread::sleep_for(std::chrono::milliseconds{50});
    }
    std::this_thread::sleep_for(config.settle);
    return std::make_unique<DpdkFramePort>(config, pool);
}

} // namespace oeme::dpdk
