// SPDX-License-Identifier: Apache-2.0

#include "oeme/dpdk/dpdk_frame_port.hpp"

#include <rte_eth_ring.h>
#include <rte_ethdev.h>
#include <rte_ether.h>
#include <rte_mbuf.h>
#include <rte_ring.h>

#include <gtest/gtest.h>

#include <sched.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>

namespace oeme::dpdk {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

struct RingPorts {
    std::uint16_t a = 0;
    std::uint16_t b = 0;
    std::uint16_t c = 0;
    std::uint16_t d = 0;
    bool ok = false;
};

const RingPorts& ring_ports() {
    static const RingPorts ports = [] {
        RingPorts made;
        if (!start_eal({"--no-huge", "-m", "256", "--no-pci", "--in-memory", "--no-telemetry", "-l",
                        "0", "--log-level", "lib.eal:error"})) {
            return made;
        }
        rte_ring* there =
            rte_ring_create("xrl_there", 4096, SOCKET_ID_ANY, RING_F_SP_ENQ | RING_F_SC_DEQ);
        rte_ring* back =
            rte_ring_create("xrl_back", 4096, SOCKET_ID_ANY, RING_F_SP_ENQ | RING_F_SC_DEQ);
        if (there == nullptr || back == nullptr) {
            return made;
        }
        rte_ring* small_there =
            rte_ring_create("xrl_small_there", 16, SOCKET_ID_ANY, RING_F_SP_ENQ | RING_F_SC_DEQ);
        rte_ring* small_back =
            rte_ring_create("xrl_small_back", 16, SOCKET_ID_ANY, RING_F_SP_ENQ | RING_F_SC_DEQ);
        if (small_there == nullptr || small_back == nullptr) {
            return made;
        }
        const int a = rte_eth_from_rings("xrl_a", &back, 1, &there, 1, rte_socket_id());
        const int b = rte_eth_from_rings("xrl_b", &there, 1, &back, 1, rte_socket_id());
        const int c = rte_eth_from_rings("xrl_c", &small_back, 1, &small_there, 1, rte_socket_id());
        const int d = rte_eth_from_rings("xrl_d", &small_there, 1, &small_back, 1, rte_socket_id());
        if (a < 0 || b < 0 || c < 0 || d < 0) {
            return made;
        }
        // A ring port's address is zero, which `open_dpdk_port` refuses as a peer: each gets one.
        std::uint8_t last = 0xa1;
        for (const int port : {a, b, c, d}) {
            rte_ether_addr address{{0x02, 0x00, 0x00, 0x00, 0x00, last++}};
            if (rte_eth_dev_mac_addr_add(static_cast<std::uint16_t>(port), &address, 0) != 0) {
                return made;
            }
        }
        made.a = static_cast<std::uint16_t>(a);
        made.b = static_cast<std::uint16_t>(b);
        made.c = static_cast<std::uint16_t>(c);
        made.d = static_cast<std::uint16_t>(d);
        made.ok = true;
        return made;
    }();
    return ports;
}

DpdkPortConfig config_of(std::uint16_t port,
                         std::uint16_t peer,
                         std::uint16_t ether_type = 0x88b5) {
    DpdkPortConfig config;
    config.port = port;
    config.peer = port_mac(peer).value_or(Mac{});
    config.ether_type = ether_type;
    config.settle = 0ms;
    config.link_wait = 1s;
    return config;
}

void drain(core::FramePort& port) {
    while (!port.next().empty()) {
    }
}

TEST(DpdkPort, ReadsAMacAndNothingElse) {
    const std::optional<Mac> mac = parse_mac("02:00:00:00:ab:01");
    ASSERT_TRUE(mac.has_value());
    EXPECT_EQ(*mac, (Mac{0x02, 0x00, 0x00, 0x00, 0xab, 0x01}));
    EXPECT_FALSE(parse_mac("02:00:00:00:ab").has_value());
    EXPECT_FALSE(parse_mac("02:00:00:00:ab:01:11").has_value());
    EXPECT_FALSE(parse_mac("02-00-00-00-ab-01").has_value());
    EXPECT_FALSE(parse_mac("g2:00:00:00:ab:01").has_value());
}

TEST(DpdkPort, RefusesAPeerThatIsNoOneHost) {
    for (const Mac peer : {Mac{}, Mac{0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
                           Mac{0x01, 0x00, 0x5e, 0x00, 0x00, 0x01}}) {
        DpdkPortConfig config{};
        config.peer = peer;
        EXPECT_THROW(static_cast<void>(open_dpdk_port(config)), std::invalid_argument);
    }
}

TEST(DpdkPort, TheEalLeavesTheCallersThreadWhereItWas) {
    cpu_set_t before;
    ASSERT_EQ(::sched_getaffinity(0, sizeof(before), &before), 0);
    ASSERT_TRUE(ring_ports().ok);
    cpu_set_t after;
    ASSERT_EQ(::sched_getaffinity(0, sizeof(after), &after), 0);
    EXPECT_TRUE(CPU_EQUAL(&before, &after));
}

TEST(DpdkPort, CarriesFramesBetweenTwoPorts) {
    const RingPorts& ports = ring_ports();
    ASSERT_TRUE(ports.ok);
    auto a = open_dpdk_port(config_of(ports.a, ports.b));
    auto b = open_dpdk_port(config_of(ports.b, ports.a));
    drain(*a);
    drain(*b);
    std::vector<std::vector<std::byte>> sent;
    std::mt19937 random{5};
    for (int i = 0; i < 100; ++i) {
        std::vector<std::byte> frame(1 + random() % a->frame_bytes());
        for (auto& x : frame) {
            x = static_cast<std::byte>(random());
        }
        ASSERT_TRUE(a->send(frame));
        sent.push_back(std::move(frame));
    }
    a->flush();
    std::size_t got = 0;
    const auto until = Clock::now() + 2s;
    while (got < sent.size() && Clock::now() < until) {
        const std::span<const std::byte> frame = b->next();
        if (frame.empty()) {
            continue;
        }
        ASSERT_EQ(frame.size(), sent[got].size()) << got;
        EXPECT_TRUE(std::equal(frame.begin(), frame.end(), sent[got].begin())) << got;
        ++got;
    }
    EXPECT_EQ(got, sent.size());
    EXPECT_FALSE(a->send(std::vector<std::byte>(a->frame_bytes() + 1)));
}

TEST(DpdkPort, TakesOnlyFramesOfItsOwnEtherType) {
    const RingPorts& ports = ring_ports();
    ASSERT_TRUE(ports.ok);
    auto a = open_dpdk_port(config_of(ports.a, ports.b, 0x88b5));
    auto b = open_dpdk_port(config_of(ports.b, ports.a, 0x88b6));
    drain(*b);
    ASSERT_TRUE(a->send(std::vector<std::byte>(100, std::byte{1})));
    a->flush();
    std::this_thread::sleep_for(10ms);
    EXPECT_TRUE(b->next().empty());
}

TEST(DpdkPort, TakesOnlyFramesFromItsPeer) {
    const RingPorts& ports = ring_ports();
    ASSERT_TRUE(ports.ok);
    auto a = open_dpdk_port(config_of(ports.a, ports.b));
    DpdkPortConfig from_elsewhere = config_of(ports.b, ports.a);
    from_elsewhere.peer = Mac{0x02, 0x00, 0x00, 0x00, 0x00, 0x0c};
    auto b = open_dpdk_port(from_elsewhere);
    drain(*b);
    ASSERT_TRUE(a->send(std::vector<std::byte>(100, std::byte{1})));
    a->flush();
    std::this_thread::sleep_for(10ms);
    EXPECT_TRUE(b->next().empty());
}

TEST(DpdkPort, AFrameGoesInAnEthernetFrameToThePeer) {
    const RingPorts& ports = ring_ports();
    ASSERT_TRUE(ports.ok);
    DpdkPortConfig to_b = config_of(ports.a, ports.b);
    to_b.peer = Mac{0x02, 0x00, 0x00, 0x00, 0x00, 0x0b};
    auto a = open_dpdk_port(to_b);
    auto b = open_dpdk_port(config_of(ports.b, ports.a));
    drain(*b);
    const std::vector<std::byte> payload(77, std::byte{0x5a});
    ASSERT_TRUE(a->send(payload));
    a->flush();
    std::array<rte_mbuf*, 4> got{};
    std::uint16_t n = 0;
    const auto until = Clock::now() + 2s;
    while (n == 0 && Clock::now() < until) {
        n = rte_eth_rx_burst(ports.b, 0, got.data(), got.size());
    }
    ASSERT_EQ(n, 1);
    rte_mbuf* m = got[0];
    ASSERT_EQ(m->data_len, sizeof(rte_ether_hdr) + payload.size());
    rte_ether_hdr header{};
    std::memcpy(&header, rte_pktmbuf_mtod(m, const void*), sizeof(header));
    rte_ether_addr mac_a{};
    ASSERT_EQ(rte_eth_macaddr_get(ports.a, &mac_a), 0);
    rte_ether_addr peer{};
    std::memcpy(peer.addr_bytes, to_b.peer.data(), to_b.peer.size());
    EXPECT_TRUE(rte_is_same_ether_addr(&header.dst_addr, &peer));
    EXPECT_TRUE(rte_is_same_ether_addr(&header.src_addr, &mac_a));
    const auto* type = reinterpret_cast<const std::uint8_t*>(&header.ether_type);
    EXPECT_EQ(type[0], 0x88); // on the wire, most significant byte first
    EXPECT_EQ(type[1], 0xb5);
    const auto* body = rte_pktmbuf_mtod_offset(m, const std::byte*, sizeof(rte_ether_hdr));
    EXPECT_TRUE(std::equal(payload.begin(), payload.end(), body));
    rte_pktmbuf_free(m);
}

TEST(DpdkPort, WhatAFullRingDidNotTakeGoesLaterInOrder) {
    const RingPorts& ports = ring_ports();
    ASSERT_TRUE(ports.ok);
    auto c = open_dpdk_port(config_of(ports.c, ports.d));
    auto d = open_dpdk_port(config_of(ports.d, ports.c));
    drain(*d);
    int accepted = 0;
    for (int i = 0; i < 100; ++i) {
        if (!c->send(std::vector<std::byte>(10 + static_cast<std::size_t>(i),
                                            static_cast<std::byte>(i)))) {
            break;
        }
        ++accepted;
        if (i % 8 == 7) {
            c->flush();
        }
    }
    EXPECT_GE(accepted, 15 + 1);
    EXPECT_LT(accepted, 100);
    int got = 0;
    const auto until = Clock::now() + 2s;
    while (got < accepted && Clock::now() < until) {
        c->flush();
        const std::span<const std::byte> frame = d->next();
        if (frame.empty()) {
            continue;
        }
        ASSERT_EQ(frame.size(), 10U + static_cast<std::size_t>(got)) << got;
        EXPECT_EQ(frame[0], static_cast<std::byte>(got)) << got;
        ++got;
    }
    EXPECT_EQ(got, accepted);
    c->flush();
    EXPECT_TRUE(d->next().empty());
}

TEST(DpdkPort, AStreamBothWaysThroughTwoHubs) {
    const RingPorts& ports = ring_ports();
    ASSERT_TRUE(ports.ok);
    core::FrameHub near_hub{open_dpdk_port(config_of(ports.a, ports.b))};
    core::FrameHub far_hub{open_dpdk_port(config_of(ports.b, ports.a))};
    auto endpoint = far_hub.listen();
    std::unique_ptr<core::ReplicationLink> far;
    std::thread accepting{[&] { far = endpoint->accept(2s); }};
    std::unique_ptr<core::ReplicationLink> near = near_hub.connect(2s);
    accepting.join();
    ASSERT_NE(near, nullptr);
    ASSERT_NE(far, nullptr);

    const std::size_t size = std::size_t{4} << 20;
    std::vector<std::byte> data(size);
    std::mt19937_64 random{3};
    for (auto& x : data) {
        x = static_cast<std::byte>(random());
    }
    std::atomic<bool> done{false};
    bool sent = false;
    std::thread writer{[&] {
        sent = near->send(data);
        while (!done.load()) {
            static_cast<void>(near->writable());
        }
    }};
    std::vector<std::byte> got;
    std::vector<std::byte> buffer(64 << 10);
    const auto until = Clock::now() + 20s;
    while (got.size() < size && Clock::now() < until) {
        const std::ptrdiff_t n = far->receive(buffer);
        ASSERT_GE(n, 0);
        got.insert(got.end(), buffer.begin(), buffer.begin() + n);
    }
    done.store(true);
    writer.join();
    EXPECT_TRUE(sent);
    EXPECT_TRUE(got == data);
    EXPECT_EQ(near_hub.counters().foreign + far_hub.counters().foreign, 0U);
}

} // namespace
} // namespace oeme::dpdk
