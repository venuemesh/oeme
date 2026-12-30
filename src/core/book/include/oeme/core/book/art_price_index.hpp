// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/state_hash.hpp"

#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <functional>
#include <vector>

namespace oeme::core {

class ArtPriceIndex {
public:
    static constexpr std::uint32_t kNoValue = 0xFFFF'FFFFU;

    [[nodiscard]] std::uint32_t get(std::int64_t key) const noexcept;

    void put(std::int64_t key, std::uint32_t value);

    bool remove(std::int64_t key);

    /// Strict, like `higher_value`.
    [[nodiscard]] std::uint32_t lower_value(std::int64_t key) const noexcept;

    [[nodiscard]] std::uint32_t higher_value(std::int64_t key) const noexcept;

    struct Probe {
        std::uint32_t value = kNoValue;
        /// Only when the key is absent.
        std::uint32_t neighbour = kNoValue;
        std::int64_t neighbour_key = 0;
    };

    [[nodiscard]] Probe probe(std::int64_t key, bool want_lower) const noexcept;

    /// Strictly beyond `key`, whether or not it is present.
    [[nodiscard]] Probe nearest(std::int64_t key, bool want_lower) const noexcept;

    void for_each(const std::function<void(std::int64_t, std::uint32_t)>& fn,
                  std::size_t limit) const;

    void for_each_desc(const std::function<void(std::int64_t, std::uint32_t)>& fn,
                       std::size_t limit) const;

    [[nodiscard]] std::size_t size(std::size_t limit) const noexcept;

    [[nodiscard]] std::size_t size() const noexcept { return entries_; }
    [[nodiscard]] bool empty() const noexcept { return entries_ == 0; }

    void clear();

    [[nodiscard]] bool validate_internal_state() const;

    /// Independent of tree shape.
    [[nodiscard]] StateHash state_hash() const;

private:
    enum class NodeType : std::uint32_t {
        NONE = 0,
        LEAF = 1,
        NODE4 = 2,
        NODE16 = 3,
        NODE48 = 4,
        NODE256 = 5,
    };

    /// Three bits of type, 29 of slab index.
    using NodeRef = std::uint32_t;
    static constexpr NodeRef kNullRef = 0;
    static constexpr std::uint32_t kIndexBits = 29;
    static constexpr std::uint32_t kIndexMask = (1U << kIndexBits) - 1U;

    /// A prefix is at most seven bytes; eight lets it load as one word.
    static constexpr std::size_t kMaxPrefix = 8;

    struct Prefix {
        std::uint8_t length = 0;
        std::array<std::uint8_t, kMaxPrefix> bytes{};
    };

    struct Leaf {
        std::int64_t key = 0;
        std::uint32_t value = kNoValue;
        std::uint32_t next_free = 0;
    };

    struct Node4 {
        Prefix prefix;
        std::uint8_t count = 0;
        std::array<std::uint8_t, 4> keys{};
        std::array<NodeRef, 4> children{};
        std::uint32_t next_free = 0;
    };

    struct Node16 {
        Prefix prefix;
        std::uint8_t count = 0;
        std::array<std::uint8_t, 16> keys{};
        std::array<NodeRef, 16> children{};
        std::uint32_t next_free = 0;
    };

    struct Node48 {
        Prefix prefix;
        std::uint8_t count = 0;
        /// 0xFF means absent.
        std::array<std::uint8_t, 256> child_index{};
        std::array<NodeRef, 48> children{};
        std::uint32_t next_free = 0;
    };

    struct Node256 {
        Prefix prefix;
        std::uint16_t count = 0;
        std::array<NodeRef, 256> children{};
        std::uint32_t next_free = 0;
    };

    [[nodiscard]] static constexpr NodeRef make_ref(NodeType type, std::uint32_t index) noexcept {
        return (static_cast<std::uint32_t>(type) << kIndexBits) | index;
    }
    [[nodiscard]] static constexpr NodeType type_of(NodeRef ref) noexcept {
        return static_cast<NodeType>(ref >> kIndexBits);
    }
    [[nodiscard]] static constexpr std::uint32_t index_of(NodeRef ref) noexcept {
        return ref & kIndexMask;
    }

    /// Sign-flipped so unsigned byte order matches signed order.
    [[nodiscard]] static constexpr std::uint64_t encode(std::int64_t key) noexcept {
        return static_cast<std::uint64_t>(key) ^ 0x8000'0000'0000'0000ULL;
    }
    [[nodiscard]] static constexpr std::uint8_t key_byte(std::int64_t key,
                                                         std::size_t depth) noexcept {
        return static_cast<std::uint8_t>((encode(key) >> (56 - 8 * depth)) & 0xFFU);
    }

    [[nodiscard]] static std::size_t matched(const Prefix& prefix,
                                             std::int64_t key,
                                             std::size_t depth) noexcept {
        static_assert(std::endian::native == std::endian::little);
        std::uint64_t stored = 0;
        std::memcpy(&stored, prefix.bytes.data(), sizeof(stored)); // byte i at bits 8i
        const std::uint64_t wanted = std::byteswap(encode(key)) >> (8 * depth);
        const std::uint64_t mask = prefix.length >= sizeof(stored)
                                       ? ~std::uint64_t{0}
                                       : (std::uint64_t{1} << (8U * prefix.length)) - 1U;
        const std::uint64_t differ = (stored ^ wanted) & mask;
        return differ == 0 ? prefix.length : static_cast<std::size_t>(std::countr_zero(differ)) / 8;
    }

    [[nodiscard]] std::uint32_t alloc_leaf(std::int64_t key, std::uint32_t value);
    [[nodiscard]] std::uint32_t alloc_node4();
    [[nodiscard]] std::uint32_t alloc_node16();
    [[nodiscard]] std::uint32_t alloc_node48();
    [[nodiscard]] std::uint32_t alloc_node256();
    void free_node(NodeRef ref);

    [[nodiscard]] Prefix& prefix_of(NodeRef ref);
    [[nodiscard]] const Prefix& prefix_of(NodeRef ref) const;
    [[nodiscard]] std::size_t child_count(NodeRef ref) const;

    [[nodiscard]] NodeRef find_child(NodeRef ref, std::uint8_t byte) const;
    void add_child(NodeRef& ref, std::uint8_t byte, NodeRef child);
    void replace_child(NodeRef ref, std::uint8_t byte, NodeRef child);
    void remove_child(NodeRef& ref, std::uint8_t byte);

    /// -1 for none; next and prev are strict.
    [[nodiscard]] int first_child_byte(NodeRef ref) const;
    [[nodiscard]] int last_child_byte(NodeRef ref) const;
    [[nodiscard]] int next_child_byte(NodeRef ref, int byte) const;
    [[nodiscard]] int prev_child_byte(NodeRef ref, int byte) const;

    [[nodiscard]] NodeRef leftmost_leaf(NodeRef ref) const;
    [[nodiscard]] NodeRef rightmost_leaf(NodeRef ref) const;

    void put_at(NodeRef& ref, std::int64_t key, std::uint32_t value, std::size_t depth);
    bool remove_at(NodeRef& ref, std::int64_t key, std::size_t depth);

    [[nodiscard]] Probe neighbour(std::int64_t key, bool want_lower, bool stop_at_key) const;

    void walk(NodeRef ref,
              const std::function<void(std::int64_t, std::uint32_t)>& fn,
              std::size_t& remaining,
              bool ascending) const;

    [[nodiscard]] bool validate_node(NodeRef ref,
                                     std::size_t depth,
                                     std::array<std::uint8_t, kMaxPrefix>& path,
                                     std::size_t& leaves) const;

    NodeRef root_ = kNullRef;
    std::size_t entries_ = 0;

    std::vector<Leaf> leaves_;
    std::vector<Node4> nodes4_;
    std::vector<Node16> nodes16_;
    std::vector<Node48> nodes48_;
    std::vector<Node256> nodes256_;

    /// Zero means none, so index 0 of each slab is never handed out.
    std::uint32_t free_leaf_ = 0;
    std::uint32_t free_node4_ = 0;
    std::uint32_t free_node16_ = 0;
    std::uint32_t free_node48_ = 0;
    std::uint32_t free_node256_ = 0;
};

} // namespace oeme::core
