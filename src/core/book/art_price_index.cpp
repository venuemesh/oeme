// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/art_price_index.hpp"

#include <algorithm>
#include <cassert>

namespace oeme::core {
namespace {

/// Hysteresis: shrinking below the growth point stops a node converting on every oscillation.
constexpr std::size_t kNode4Max = 4;
constexpr std::size_t kNode16Max = 16;
constexpr std::size_t kNode48Max = 48;

constexpr std::size_t kNode16Min = 3;
constexpr std::size_t kNode48Min = 12;
constexpr std::size_t kNode256Min = 37;

constexpr std::uint8_t kAbsent = 0xFF;

} // namespace

std::uint32_t ArtPriceIndex::alloc_leaf(std::int64_t key, std::uint32_t value) {
    if (leaves_.empty()) {
        leaves_.emplace_back(); // index 0 is reserved so 0 can mean "none"
    }
    std::uint32_t index = 0;
    if (free_leaf_ != 0) {
        index = free_leaf_;
        free_leaf_ = leaves_[index].next_free;
    } else {
        leaves_.emplace_back();
        index = static_cast<std::uint32_t>(leaves_.size() - 1);
    }
    leaves_[index] = Leaf{.key = key, .value = value, .next_free = 0};
    return index;
}

std::uint32_t ArtPriceIndex::alloc_node4() {
    if (nodes4_.empty()) {
        nodes4_.emplace_back();
    }
    std::uint32_t index = 0;
    if (free_node4_ != 0) {
        index = free_node4_;
        free_node4_ = nodes4_[index].next_free;
    } else {
        nodes4_.emplace_back();
        index = static_cast<std::uint32_t>(nodes4_.size() - 1);
    }
    nodes4_[index] = Node4{};
    return index;
}

std::uint32_t ArtPriceIndex::alloc_node16() {
    if (nodes16_.empty()) {
        nodes16_.emplace_back();
    }
    std::uint32_t index = 0;
    if (free_node16_ != 0) {
        index = free_node16_;
        free_node16_ = nodes16_[index].next_free;
    } else {
        nodes16_.emplace_back();
        index = static_cast<std::uint32_t>(nodes16_.size() - 1);
    }
    nodes16_[index] = Node16{};
    return index;
}

std::uint32_t ArtPriceIndex::alloc_node48() {
    if (nodes48_.empty()) {
        nodes48_.emplace_back();
    }
    std::uint32_t index = 0;
    if (free_node48_ != 0) {
        index = free_node48_;
        free_node48_ = nodes48_[index].next_free;
    } else {
        nodes48_.emplace_back();
        index = static_cast<std::uint32_t>(nodes48_.size() - 1);
    }
    nodes48_[index] = Node48{};
    nodes48_[index].child_index.fill(kAbsent);
    return index;
}

std::uint32_t ArtPriceIndex::alloc_node256() {
    if (nodes256_.empty()) {
        nodes256_.emplace_back();
    }
    std::uint32_t index = 0;
    if (free_node256_ != 0) {
        index = free_node256_;
        free_node256_ = nodes256_[index].next_free;
    } else {
        nodes256_.emplace_back();
        index = static_cast<std::uint32_t>(nodes256_.size() - 1);
    }
    nodes256_[index] = Node256{};
    return index;
}

void ArtPriceIndex::free_node(NodeRef ref) {
    const std::uint32_t index = index_of(ref);
    switch (type_of(ref)) {
    case NodeType::LEAF:
        leaves_[index].next_free = free_leaf_;
        free_leaf_ = index;
        break;
    case NodeType::NODE4:
        nodes4_[index].next_free = free_node4_;
        free_node4_ = index;
        break;
    case NodeType::NODE16:
        nodes16_[index].next_free = free_node16_;
        free_node16_ = index;
        break;
    case NodeType::NODE48:
        nodes48_[index].next_free = free_node48_;
        free_node48_ = index;
        break;
    case NodeType::NODE256:
        nodes256_[index].next_free = free_node256_;
        free_node256_ = index;
        break;
    case NodeType::NONE:
        break;
    }
}

ArtPriceIndex::Prefix& ArtPriceIndex::prefix_of(NodeRef ref) {
    const std::uint32_t index = index_of(ref);
    switch (type_of(ref)) {
    case NodeType::NODE4:
        return nodes4_[index].prefix;
    case NodeType::NODE16:
        return nodes16_[index].prefix;
    case NodeType::NODE48:
        return nodes48_[index].prefix;
    default:
        return nodes256_[index].prefix;
    }
}

const ArtPriceIndex::Prefix& ArtPriceIndex::prefix_of(NodeRef ref) const {
    const std::uint32_t index = index_of(ref);
    switch (type_of(ref)) {
    case NodeType::NODE4:
        return nodes4_[index].prefix;
    case NodeType::NODE16:
        return nodes16_[index].prefix;
    case NodeType::NODE48:
        return nodes48_[index].prefix;
    default:
        return nodes256_[index].prefix;
    }
}

std::size_t ArtPriceIndex::child_count(NodeRef ref) const {
    const std::uint32_t index = index_of(ref);
    switch (type_of(ref)) {
    case NodeType::NODE4:
        return nodes4_[index].count;
    case NodeType::NODE16:
        return nodes16_[index].count;
    case NodeType::NODE48:
        return nodes48_[index].count;
    case NodeType::NODE256:
        return nodes256_[index].count;
    default:
        return 0;
    }
}

ArtPriceIndex::NodeRef ArtPriceIndex::find_child(NodeRef ref, std::uint8_t byte) const {
    const std::uint32_t index = index_of(ref);
    switch (type_of(ref)) {
    case NodeType::NODE4: {
        const Node4& node = nodes4_[index];
        for (std::uint8_t i = 0; i < node.count; ++i) {
            if (node.keys[i] == byte) {
                return node.children[i];
            }
        }
        return kNullRef;
    }
    case NodeType::NODE16: {
        const Node16& node = nodes16_[index];
        for (std::uint8_t i = 0; i < node.count; ++i) {
            if (node.keys[i] == byte) {
                return node.children[i];
            }
        }
        return kNullRef;
    }
    case NodeType::NODE48: {
        const Node48& node = nodes48_[index];
        const std::uint8_t slot = node.child_index[byte];
        return slot == kAbsent ? kNullRef : node.children[slot];
    }
    case NodeType::NODE256:
        return nodes256_[index].children[byte];
    default:
        return kNullRef;
    }
}

void ArtPriceIndex::replace_child(NodeRef ref, std::uint8_t byte, NodeRef child) {
    const std::uint32_t index = index_of(ref);
    switch (type_of(ref)) {
    case NodeType::NODE4: {
        Node4& node = nodes4_[index];
        for (std::uint8_t i = 0; i < node.count; ++i) {
            if (node.keys[i] == byte) {
                node.children[i] = child;
                return;
            }
        }
        return;
    }
    case NodeType::NODE16: {
        Node16& node = nodes16_[index];
        for (std::uint8_t i = 0; i < node.count; ++i) {
            if (node.keys[i] == byte) {
                node.children[i] = child;
                return;
            }
        }
        return;
    }
    case NodeType::NODE48: {
        Node48& node = nodes48_[index];
        const std::uint8_t slot = node.child_index[byte];
        if (slot != kAbsent) {
            node.children[slot] = child;
        }
        return;
    }
    case NodeType::NODE256:
        nodes256_[index].children[byte] = child;
        return;
    default:
        return;
    }
}

void ArtPriceIndex::add_child(NodeRef& ref, std::uint8_t byte, NodeRef child) {
    switch (type_of(ref)) {
    case NodeType::NODE4: {
        Node4& node = nodes4_[index_of(ref)];
        if (node.count < kNode4Max) {
            // Kept sorted for neighbour walks and ordered iteration.
            std::uint8_t pos = 0;
            while (pos < node.count && node.keys[pos] < byte) {
                ++pos;
            }
            for (std::uint8_t i = node.count; i > pos; --i) {
                node.keys[i] = node.keys[i - 1];
                node.children[i] = node.children[i - 1];
            }
            node.keys[pos] = byte;
            node.children[pos] = child;
            ++node.count;
            return;
        }
        const std::uint32_t grown_index = alloc_node16();
        Node16& grown = nodes16_[grown_index];
        Node4& source = nodes4_[index_of(ref)];
        grown.prefix = source.prefix;
        grown.count = source.count;
        for (std::uint8_t i = 0; i < source.count; ++i) {
            grown.keys[i] = source.keys[i];
            grown.children[i] = source.children[i];
        }
        free_node(ref);
        ref = make_ref(NodeType::NODE16, grown_index);
        add_child(ref, byte, child);
        return;
    }

    case NodeType::NODE16: {
        Node16& node = nodes16_[index_of(ref)];
        if (node.count < kNode16Max) {
            std::uint8_t pos = 0;
            while (pos < node.count && node.keys[pos] < byte) {
                ++pos;
            }
            for (std::uint8_t i = node.count; i > pos; --i) {
                node.keys[i] = node.keys[i - 1];
                node.children[i] = node.children[i - 1];
            }
            node.keys[pos] = byte;
            node.children[pos] = child;
            ++node.count;
            return;
        }
        const std::uint32_t grown_index = alloc_node48();
        Node48& grown = nodes48_[grown_index];
        Node16& source = nodes16_[index_of(ref)];
        grown.prefix = source.prefix;
        grown.count = source.count;
        for (std::uint8_t i = 0; i < source.count; ++i) {
            grown.child_index[source.keys[i]] = i;
            grown.children[i] = source.children[i];
        }
        free_node(ref);
        ref = make_ref(NodeType::NODE48, grown_index);
        add_child(ref, byte, child);
        return;
    }

    case NodeType::NODE48: {
        Node48& node = nodes48_[index_of(ref)];
        if (node.count < kNode48Max) {
            // Not always `count`: removals leave holes.
            std::uint8_t slot = 0;
            while (slot < kNode48Max && node.children[slot] != kNullRef) {
                ++slot;
            }
            node.children[slot] = child;
            node.child_index[byte] = slot;
            ++node.count;
            return;
        }
        const std::uint32_t grown_index = alloc_node256();
        Node256& grown = nodes256_[grown_index];
        Node48& source = nodes48_[index_of(ref)];
        grown.prefix = source.prefix;
        grown.count = source.count;
        for (std::size_t b = 0; b < 256; ++b) {
            const std::uint8_t slot = source.child_index[b];
            if (slot != kAbsent) {
                grown.children[b] = source.children[slot];
            }
        }
        free_node(ref);
        ref = make_ref(NodeType::NODE256, grown_index);
        add_child(ref, byte, child);
        return;
    }

    case NodeType::NODE256: {
        Node256& node = nodes256_[index_of(ref)];
        if (node.children[byte] == kNullRef) {
            ++node.count;
        }
        node.children[byte] = child;
        return;
    }

    default:
        return;
    }
}

void ArtPriceIndex::remove_child(NodeRef& ref, std::uint8_t byte) {
    switch (type_of(ref)) {
    case NodeType::NODE4: {
        Node4& node = nodes4_[index_of(ref)];
        for (std::uint8_t i = 0; i < node.count; ++i) {
            if (node.keys[i] == byte) {
                for (std::uint8_t j = i; j + 1 < node.count; ++j) {
                    node.keys[j] = node.keys[j + 1];
                    node.children[j] = node.children[j + 1];
                }
                --node.count;
                node.children[node.count] = kNullRef;
                return;
            }
        }
        return;
    }

    case NodeType::NODE16: {
        Node16& node = nodes16_[index_of(ref)];
        for (std::uint8_t i = 0; i < node.count; ++i) {
            if (node.keys[i] == byte) {
                for (std::uint8_t j = i; j + 1 < node.count; ++j) {
                    node.keys[j] = node.keys[j + 1];
                    node.children[j] = node.children[j + 1];
                }
                --node.count;
                node.children[node.count] = kNullRef;
                break;
            }
        }
        if (node.count >= kNode16Min) {
            return;
        }
        const std::uint32_t shrunk_index = alloc_node4();
        Node4& shrunk = nodes4_[shrunk_index];
        Node16& source = nodes16_[index_of(ref)];
        shrunk.prefix = source.prefix;
        shrunk.count = source.count;
        for (std::uint8_t i = 0; i < source.count; ++i) {
            shrunk.keys[i] = source.keys[i];
            shrunk.children[i] = source.children[i];
        }
        free_node(ref);
        ref = make_ref(NodeType::NODE4, shrunk_index);
        return;
    }

    case NodeType::NODE48: {
        Node48& node = nodes48_[index_of(ref)];
        const std::uint8_t slot = node.child_index[byte];
        if (slot == kAbsent) {
            return;
        }
        node.children[slot] = kNullRef;
        node.child_index[byte] = kAbsent;
        --node.count;

        if (node.count >= kNode48Min) {
            return;
        }
        const std::uint32_t shrunk_index = alloc_node16();
        Node16& shrunk = nodes16_[shrunk_index];
        Node48& source = nodes48_[index_of(ref)];
        shrunk.prefix = source.prefix;
        std::uint8_t written = 0;
        for (std::size_t b = 0; b < 256; ++b) {
            const std::uint8_t source_slot = source.child_index[b];
            if (source_slot != kAbsent) {
                shrunk.keys[written] = static_cast<std::uint8_t>(b);
                shrunk.children[written] = source.children[source_slot];
                ++written;
            }
        }
        shrunk.count = written;
        free_node(ref);
        ref = make_ref(NodeType::NODE16, shrunk_index);
        return;
    }

    case NodeType::NODE256: {
        Node256& node = nodes256_[index_of(ref)];
        if (node.children[byte] == kNullRef) {
            return;
        }
        node.children[byte] = kNullRef;
        --node.count;

        if (node.count >= kNode256Min) {
            return;
        }
        const std::uint32_t shrunk_index = alloc_node48();
        Node48& shrunk = nodes48_[shrunk_index];
        Node256& source = nodes256_[index_of(ref)];
        shrunk.prefix = source.prefix;
        std::uint8_t written = 0;
        for (std::size_t b = 0; b < 256; ++b) {
            if (source.children[b] != kNullRef) {
                shrunk.child_index[b] = written;
                shrunk.children[written] = source.children[b];
                ++written;
            }
        }
        shrunk.count = written;
        free_node(ref);
        ref = make_ref(NodeType::NODE48, shrunk_index);
        return;
    }

    default:
        return;
    }
}

int ArtPriceIndex::first_child_byte(NodeRef ref) const {
    return next_child_byte(ref, -1);
}

int ArtPriceIndex::last_child_byte(NodeRef ref) const {
    return prev_child_byte(ref, 256);
}

int ArtPriceIndex::next_child_byte(NodeRef ref, int byte) const {
    const std::uint32_t index = index_of(ref);
    switch (type_of(ref)) {
    case NodeType::NODE4: {
        const Node4& node = nodes4_[index];
        for (std::uint8_t i = 0; i < node.count; ++i) {
            if (static_cast<int>(node.keys[i]) > byte) {
                return node.keys[i];
            }
        }
        return -1;
    }
    case NodeType::NODE16: {
        const Node16& node = nodes16_[index];
        for (std::uint8_t i = 0; i < node.count; ++i) {
            if (static_cast<int>(node.keys[i]) > byte) {
                return node.keys[i];
            }
        }
        return -1;
    }
    case NodeType::NODE48: {
        const Node48& node = nodes48_[index];
        for (int b = byte + 1; b < 256; ++b) {
            if (node.child_index[static_cast<std::size_t>(b)] != kAbsent) {
                return b;
            }
        }
        return -1;
    }
    case NodeType::NODE256: {
        const Node256& node = nodes256_[index];
        for (int b = byte + 1; b < 256; ++b) {
            if (node.children[static_cast<std::size_t>(b)] != kNullRef) {
                return b;
            }
        }
        return -1;
    }
    default:
        return -1;
    }
}

int ArtPriceIndex::prev_child_byte(NodeRef ref, int byte) const {
    const std::uint32_t index = index_of(ref);
    switch (type_of(ref)) {
    case NodeType::NODE4: {
        const Node4& node = nodes4_[index];
        for (int i = static_cast<int>(node.count) - 1; i >= 0; --i) {
            if (static_cast<int>(node.keys[static_cast<std::size_t>(i)]) < byte) {
                return node.keys[static_cast<std::size_t>(i)];
            }
        }
        return -1;
    }
    case NodeType::NODE16: {
        const Node16& node = nodes16_[index];
        for (int i = static_cast<int>(node.count) - 1; i >= 0; --i) {
            if (static_cast<int>(node.keys[static_cast<std::size_t>(i)]) < byte) {
                return node.keys[static_cast<std::size_t>(i)];
            }
        }
        return -1;
    }
    case NodeType::NODE48: {
        const Node48& node = nodes48_[index];
        for (int b = std::min(byte, 256) - 1; b >= 0; --b) {
            if (node.child_index[static_cast<std::size_t>(b)] != kAbsent) {
                return b;
            }
        }
        return -1;
    }
    case NodeType::NODE256: {
        const Node256& node = nodes256_[index];
        for (int b = std::min(byte, 256) - 1; b >= 0; --b) {
            if (node.children[static_cast<std::size_t>(b)] != kNullRef) {
                return b;
            }
        }
        return -1;
    }
    default:
        return -1;
    }
}

ArtPriceIndex::NodeRef ArtPriceIndex::leftmost_leaf(NodeRef ref) const {
    while (ref != kNullRef && type_of(ref) != NodeType::LEAF) {
        const int byte = first_child_byte(ref);
        if (byte < 0) {
            return kNullRef;
        }
        ref = find_child(ref, static_cast<std::uint8_t>(byte));
    }
    return ref;
}

ArtPriceIndex::NodeRef ArtPriceIndex::rightmost_leaf(NodeRef ref) const {
    while (ref != kNullRef && type_of(ref) != NodeType::LEAF) {
        const int byte = last_child_byte(ref);
        if (byte < 0) {
            return kNullRef;
        }
        ref = find_child(ref, static_cast<std::uint8_t>(byte));
    }
    return ref;
}

std::uint32_t ArtPriceIndex::get(std::int64_t key) const noexcept {
    NodeRef ref = root_;
    std::size_t depth = 0;

    while (ref != kNullRef) {
        if (type_of(ref) == NodeType::LEAF) {
            const Leaf& leaf = leaves_[index_of(ref)];
            return leaf.key == key ? leaf.value : kNoValue;
        }

        const Prefix& prefix = prefix_of(ref);
        if (matched(prefix, key, depth) != prefix.length) {
            return kNoValue;
        }
        depth += prefix.length;
        ref = find_child(ref, key_byte(key, depth));
        ++depth;
    }
    return kNoValue;
}

void ArtPriceIndex::put(std::int64_t key, std::uint32_t value) {
    put_at(root_, key, value, 0);
}

void ArtPriceIndex::put_at(NodeRef& ref, std::int64_t key, std::uint32_t value, std::size_t depth) {
    if (ref == kNullRef) {
        ref = make_ref(NodeType::LEAF, alloc_leaf(key, value));
        ++entries_;
        return;
    }

    if (type_of(ref) == NodeType::LEAF) {
        const std::uint32_t existing_index = index_of(ref);
        if (leaves_[existing_index].key == key) {
            leaves_[existing_index].value = value;
            return;
        }

        // Keys are fixed-length, so a differing byte exists.
        const std::int64_t existing_key = leaves_[existing_index].key;
        std::size_t common = 0;
        while (key_byte(key, depth + common) == key_byte(existing_key, depth + common)) {
            ++common;
        }

        const std::uint32_t branch_index = alloc_node4();
        Node4& branch = nodes4_[branch_index];
        branch.prefix.length = static_cast<std::uint8_t>(common);
        for (std::size_t i = 0; i < common; ++i) {
            branch.prefix.bytes[i] = key_byte(key, depth + i);
        }

        NodeRef branch_ref = make_ref(NodeType::NODE4, branch_index);
        const std::uint32_t new_leaf = alloc_leaf(key, value);
        add_child(branch_ref, key_byte(existing_key, depth + common), ref);
        add_child(branch_ref, key_byte(key, depth + common), make_ref(NodeType::LEAF, new_leaf));

        ref = branch_ref;
        ++entries_;
        return;
    }

    const Prefix prefix = prefix_of(ref);
    if (const auto i = static_cast<std::uint8_t>(matched(prefix, key, depth)); i < prefix.length) {
        const std::uint32_t split_index = alloc_node4();
        Node4& split = nodes4_[split_index];
        split.prefix.length = i;
        for (std::uint8_t j = 0; j < i; ++j) {
            split.prefix.bytes[j] = prefix.bytes[j];
        }

        // Minus the byte that selects the old node in the split.
        Prefix& old_prefix = prefix_of(ref);
        const std::uint8_t old_byte = prefix.bytes[i];
        old_prefix.length = static_cast<std::uint8_t>(prefix.length - i - 1);
        for (std::uint8_t j = 0; j < old_prefix.length; ++j) {
            old_prefix.bytes[j] = prefix.bytes[static_cast<std::size_t>(i) + 1U + j];
        }

        NodeRef split_ref = make_ref(NodeType::NODE4, split_index);
        add_child(split_ref, old_byte, ref);
        add_child(split_ref, key_byte(key, depth + i),
                  make_ref(NodeType::LEAF, alloc_leaf(key, value)));

        ref = split_ref;
        ++entries_;
        return;
    }

    const std::size_t next_depth = depth + prefix.length;
    const std::uint8_t byte = key_byte(key, next_depth);
    NodeRef child = find_child(ref, byte);

    if (child == kNullRef) {
        add_child(ref, byte, make_ref(NodeType::LEAF, alloc_leaf(key, value)));
        ++entries_;
        return;
    }

    NodeRef updated = child;
    put_at(updated, key, value, next_depth + 1);
    if (updated != child) {
        replace_child(ref, byte, updated);
    }
}

bool ArtPriceIndex::remove(std::int64_t key) {
    return remove_at(root_, key, 0);
}

bool ArtPriceIndex::remove_at(NodeRef& ref, std::int64_t key, std::size_t depth) {
    if (ref == kNullRef) {
        return false;
    }

    if (type_of(ref) == NodeType::LEAF) {
        if (leaves_[index_of(ref)].key != key) {
            return false;
        }
        free_node(ref);
        ref = kNullRef;
        --entries_;
        return true;
    }

    const Prefix prefix = prefix_of(ref);
    if (matched(prefix, key, depth) != prefix.length) {
        return false;
    }

    const std::size_t next_depth = depth + prefix.length;
    const std::uint8_t byte = key_byte(key, next_depth);
    NodeRef child = find_child(ref, byte);
    if (child == kNullRef) {
        return false;
    }

    NodeRef updated = child;
    if (!remove_at(updated, key, next_depth + 1)) {
        return false;
    }

    if (updated == kNullRef) {
        remove_child(ref, byte);
    } else if (updated != child) {
        replace_child(ref, byte, updated);
    }

    if (type_of(ref) == NodeType::NODE4 && child_count(ref) == 1) {
        const int only_byte = first_child_byte(ref);
        const NodeRef only_child = find_child(ref, static_cast<std::uint8_t>(only_byte));
        const Prefix parent_prefix = prefix_of(ref);

        if (type_of(only_child) != NodeType::LEAF) {
            Prefix& child_prefix = prefix_of(only_child);
            Prefix merged;
            merged.length =
                static_cast<std::uint8_t>(parent_prefix.length + 1 + child_prefix.length);
            for (std::uint8_t i = 0; i < parent_prefix.length; ++i) {
                merged.bytes[i] = parent_prefix.bytes[i];
            }
            merged.bytes[parent_prefix.length] = static_cast<std::uint8_t>(only_byte);
            for (std::uint8_t i = 0; i < child_prefix.length; ++i) {
                merged.bytes[static_cast<std::size_t>(parent_prefix.length) + 1U + i] =
                    child_prefix.bytes[i];
            }
            child_prefix = merged;
        }
        free_node(ref);
        ref = only_child;
    }

    return true;
}

ArtPriceIndex::Probe ArtPriceIndex::neighbour(std::int64_t key,
                                              bool want_lower,
                                              bool stop_at_key) const {
    // So the search can back up and take a neighbouring branch.
    std::array<NodeRef, 16> path_node{};
    std::array<int, 16> path_byte{};
    std::size_t levels = 0;

    NodeRef ref = root_;
    std::size_t depth = 0;
    bool have_answer = false;
    std::uint32_t answer = kNoValue;
    std::int64_t answer_key = 0;

    while (ref != kNullRef && !have_answer) {
        if (type_of(ref) == NodeType::LEAF) {
            const Leaf& leaf = leaves_[index_of(ref)];
            if (leaf.key == key && stop_at_key) {
                return Probe{.value = leaf.value};
            }
            if (leaf.key != key) {
                const bool leaf_below = encode(leaf.key) < encode(key);
                if (leaf_below == want_lower) {
                    answer = leaf.value;
                    answer_key = leaf.key;
                    have_answer = true;
                }
            }
            break;
        }

        const Prefix& prefix = prefix_of(ref);
        if (const std::size_t i = matched(prefix, key, depth); i != prefix.length) {
            // The whole subtree lies on one side of the key.
            const bool subtree_below = prefix.bytes[i] < key_byte(key, depth + i);
            if (subtree_below == want_lower) {
                const NodeRef leaf = want_lower ? rightmost_leaf(ref) : leftmost_leaf(ref);
                if (leaf != kNullRef) {
                    answer = leaves_[index_of(leaf)].value;
                    answer_key = leaves_[index_of(leaf)].key;
                    have_answer = true;
                }
            }
            break;
        }

        depth += prefix.length;
        const std::uint8_t byte = key_byte(key, depth);
        path_node[levels] = ref;
        path_byte[levels] = byte;
        ++levels;

        ref = find_child(ref, byte);
        ++depth;
    }

    if (have_answer) {
        return Probe{.neighbour = answer, .neighbour_key = answer_key};
    }

    while (levels > 0) {
        --levels;
        const NodeRef node = path_node[levels];
        const int neighbour_byte = want_lower ? prev_child_byte(node, path_byte[levels])
                                              : next_child_byte(node, path_byte[levels]);
        if (neighbour_byte < 0) {
            continue;
        }
        const NodeRef child = find_child(node, static_cast<std::uint8_t>(neighbour_byte));
        const NodeRef leaf = want_lower ? rightmost_leaf(child) : leftmost_leaf(child);
        if (leaf != kNullRef) {
            const Leaf& found = leaves_[index_of(leaf)];
            return Probe{.neighbour = found.value, .neighbour_key = found.key};
        }
    }

    return Probe{};
}

std::uint32_t ArtPriceIndex::lower_value(std::int64_t key) const noexcept {
    return neighbour(key, true, false).neighbour;
}

std::uint32_t ArtPriceIndex::higher_value(std::int64_t key) const noexcept {
    return neighbour(key, false, false).neighbour;
}

ArtPriceIndex::Probe ArtPriceIndex::probe(std::int64_t key, bool want_lower) const noexcept {
    return neighbour(key, want_lower, true);
}

ArtPriceIndex::Probe ArtPriceIndex::nearest(std::int64_t key, bool want_lower) const noexcept {
    return neighbour(key, want_lower, false);
}

void ArtPriceIndex::walk(NodeRef ref,
                         const std::function<void(std::int64_t, std::uint32_t)>& fn,
                         std::size_t& remaining,
                         bool ascending) const {
    if (ref == kNullRef || remaining == 0) {
        return;
    }
    if (type_of(ref) == NodeType::LEAF) {
        const Leaf& leaf = leaves_[index_of(ref)];
        fn(leaf.key, leaf.value);
        --remaining;
        return;
    }

    if (ascending) {
        for (int byte = first_child_byte(ref); byte >= 0 && remaining > 0;
             byte = next_child_byte(ref, byte)) {
            walk(find_child(ref, static_cast<std::uint8_t>(byte)), fn, remaining, ascending);
        }
    } else {
        for (int byte = last_child_byte(ref); byte >= 0 && remaining > 0;
             byte = prev_child_byte(ref, byte)) {
            walk(find_child(ref, static_cast<std::uint8_t>(byte)), fn, remaining, ascending);
        }
    }
}

void ArtPriceIndex::for_each(const std::function<void(std::int64_t, std::uint32_t)>& fn,
                             std::size_t limit) const {
    std::size_t remaining = limit;
    walk(root_, fn, remaining, true);
}

void ArtPriceIndex::for_each_desc(const std::function<void(std::int64_t, std::uint32_t)>& fn,
                                  std::size_t limit) const {
    std::size_t remaining = limit;
    walk(root_, fn, remaining, false);
}

std::size_t ArtPriceIndex::size(std::size_t limit) const noexcept {
    return std::min(entries_, limit);
}

void ArtPriceIndex::clear() {
    root_ = kNullRef;
    entries_ = 0;
    leaves_.clear();
    nodes4_.clear();
    nodes16_.clear();
    nodes48_.clear();
    nodes256_.clear();
    free_leaf_ = 0;
    free_node4_ = 0;
    free_node16_ = 0;
    free_node48_ = 0;
    free_node256_ = 0;
}

StateHash ArtPriceIndex::state_hash() const {
    OrderedHash hasher;
    for_each([&hasher](std::int64_t key, std::uint32_t value) { hasher.field(key).field(value); },
             entries_);
    return hasher.finish();
}

bool ArtPriceIndex::validate_node(NodeRef ref,
                                  std::size_t depth,
                                  std::array<std::uint8_t, kMaxPrefix>& path,
                                  std::size_t& leaves) const {
    if (ref == kNullRef) {
        return true;
    }

    if (type_of(ref) == NodeType::LEAF) {
        if (depth > kMaxPrefix) {
            return false;
        }
        const std::int64_t key = leaves_[index_of(ref)].key;
        for (std::size_t i = 0; i < depth; ++i) {
            if (key_byte(key, i) != path[i]) {
                return false;
            }
        }
        ++leaves;
        return true;
    }

    const Prefix& prefix = prefix_of(ref);
    if (prefix.length > kMaxPrefix) {
        return false;
    }

    const std::size_t count = child_count(ref);
    switch (type_of(ref)) {
    case NodeType::NODE4:
        // A node with a single child is folded on removal.
        if (count < 2 || count > kNode4Max) {
            return false;
        }
        break;
    case NodeType::NODE16:
        if (count < kNode16Min || count > kNode16Max) {
            return false;
        }
        break;
    case NodeType::NODE48:
        if (count < kNode48Min || count > kNode48Max) {
            return false;
        }
        break;
    case NodeType::NODE256:
        if (count < kNode256Min || count > 256) {
            return false;
        }
        break;
    default:
        return false;
    }

    int previous = -1;
    std::size_t seen = 0;
    for (int byte = first_child_byte(ref); byte >= 0; byte = next_child_byte(ref, byte)) {
        if (byte <= previous) {
            return false;
        }
        previous = byte;
        ++seen;

        const NodeRef child = find_child(ref, static_cast<std::uint8_t>(byte));
        if (child == kNullRef) {
            return false;
        }

        const NodeRef sample = leftmost_leaf(child);
        if (sample == kNullRef) {
            return false;
        }
        const std::int64_t sample_key = leaves_[index_of(sample)].key;
        for (std::uint8_t i = 0; i < prefix.length; ++i) {
            if (key_byte(sample_key, depth + i) != prefix.bytes[i]) {
                return false;
            }
        }
        if (key_byte(sample_key, depth + prefix.length) != static_cast<std::uint8_t>(byte)) {
            return false;
        }

        const std::size_t child_depth = depth + prefix.length + 1;
        if (child_depth > kMaxPrefix) {
            return false;
        }
        for (std::uint8_t i = 0; i < prefix.length; ++i) {
            path[depth + i] = prefix.bytes[i];
        }
        path[depth + prefix.length] = static_cast<std::uint8_t>(byte);

        if (!validate_node(child, child_depth, path, leaves)) {
            return false;
        }
    }

    return seen == count;
}

bool ArtPriceIndex::validate_internal_state() const {
    std::size_t leaves = 0;
    std::array<std::uint8_t, kMaxPrefix> path{};
    if (!validate_node(root_, 0, path, leaves)) {
        return false;
    }
    if (leaves != entries_) {
        return false;
    }

    const auto free_list_ok = [](std::uint32_t head, auto next_of, std::size_t slab_size) {
        std::size_t steps = 0;
        while (head != 0) {
            if (head >= slab_size || steps > slab_size) {
                return false;
            }
            head = next_of(head);
            ++steps;
        }
        return true;
    };

    return free_list_ok(
               free_leaf_, [this](std::uint32_t i) { return leaves_[i].next_free; }, leaves_.size())
           && free_list_ok(
               free_node4_, [this](std::uint32_t i) { return nodes4_[i].next_free; },
               nodes4_.size())
           && free_list_ok(
               free_node16_, [this](std::uint32_t i) { return nodes16_[i].next_free; },
               nodes16_.size())
           && free_list_ok(
               free_node48_, [this](std::uint32_t i) { return nodes48_[i].next_free; },
               nodes48_.size())
           && free_list_ok(
               free_node256_, [this](std::uint32_t i) { return nodes256_[i].next_free; },
               nodes256_.size());
}

} // namespace oeme::core
