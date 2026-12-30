// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include "oeme/core/common/platform.hpp"

namespace oeme::core {

/// Mixed so the low bits depend on the whole client-chosen id.
struct KeyedIdHash {
    std::uint64_t multiplier = 0x9E37'79B9'7F4A'7C15ULL;

    [[nodiscard]] std::size_t operator()(std::int64_t id) const noexcept {
        const std::uint64_t h = static_cast<std::uint64_t>(id) * multiplier;
        const std::size_t mixed = h ^ (h >> 32U);
        return mixed;
    }
};

/// Entry: record number + 1 low, odd hash-top tag high, so no live entry is zero. The multiplier
/// comes from a configured key so clients cannot pick colliding ids; key zero is a fixed one.
class BucketIdIndex {
public:
    static constexpr std::uint32_t kAbsent = 0xFFFF'FFFFU;

    /// `slot` is bucket * 8 + place.
    struct Where {
        std::uint32_t ref = kAbsent;
        std::size_t slot = 0;
    };

    explicit BucketIdIndex(std::size_t expected = 0, std::uint64_t key = 0)
        : multiplier_{multiplier_for(key)} {
        std::size_t buckets = 2;
        while (buckets * kPerBucket < expected) {
            buckets *= 2;
        }
        resize(buckets);
    }

    BucketIdIndex(const BucketIdIndex&) = delete;
    BucketIdIndex& operator=(const BucketIdIndex&) = delete;
    BucketIdIndex(BucketIdIndex&& other) noexcept { *this = std::move(other); }
    BucketIdIndex& operator=(BucketIdIndex&& other) noexcept {
        store_ = std::move(other.store_);
        multiplier_ = other.multiplier_;
        mask_ = std::exchange(other.mask_, 0);
        shift_ = std::exchange(other.shift_, 64U);
        size_ = std::exchange(other.size_, 0);
        return *this;
    }

    [[nodiscard]] static constexpr std::uint64_t multiplier_for(std::uint64_t key) noexcept {
        if (key == 0) {
            return kGolden;
        }
        std::uint64_t z = key + kGolden;
        z = (z ^ (z >> 30U)) * 0xBF58'476D'1CE4'E5B9ULL;
        z = (z ^ (z >> 27U)) * 0x94D0'49BB'1331'11EBULL;
        return (z ^ (z >> 31U)) | 1U;
    }

    [[nodiscard]] std::uint64_t multiplier() const noexcept { return multiplier_; }

    [[nodiscard]] std::uint64_t hash_of(std::int64_t id) const noexcept {
        return static_cast<std::uint64_t>(id) * multiplier_;
    }

    template <class IdOf>
    [[nodiscard]] Where find(std::int64_t id, const IdOf& id_of) const noexcept {
        const std::uint64_t hash = hash_of(id);
        const std::uint32_t tag = tag_of(hash);
        const Bucket* const buckets = store_.data();
        std::size_t b = hash >> shift_;
        // Bounded: overflow counts can stay up on every bucket of a nearly empty table, and an
        // absent id would otherwise loop forever.
        for (std::size_t left = mask_;; --left) {
            const Bucket& k = buckets[b];
            for (unsigned hits = matches(k, tag); hits != 0; hits &= hits - 1) {
                const auto i = static_cast<unsigned>(std::countr_zero(hits));
                const auto ref = static_cast<std::uint32_t>(k.slot[i]) - 1;
                if (id_of(ref) == id) {
                    return {ref, b * kStride + i};
                }
            }
            if ((k.word >> 8) == 0 || left == 0) [[likely]] {
                return {};
            }
            b = (b + 1) & mask_;
        }
    }

    /// The id must be absent.
    void insert(std::int64_t id, std::uint32_t ref) {
        if (std::size_t{size_} + 1 > buckets() * kPerBucket) [[unlikely]] {
            resize(2 * buckets());
        }
        const std::uint64_t hash = hash_of(id);
        push(hash >> shift_, (std::uint64_t{tag_of(hash)} << 32) | (std::uint64_t{ref} + 1));
        ++size_;
    }

    void erase(const Where& where) noexcept {
        const std::size_t b = where.slot / kStride;
        const std::size_t i = where.slot % kStride;
        Bucket& k = store_[b];
        const std::size_t top = (k.word & 0xFF) - 1;
        const std::uint64_t gone = k.slot[i];
        k.slot[i] = k.slot[top];
        k.slot[top] = 0;
        k.word -= 1;
        for (std::size_t h = home(static_cast<std::uint32_t>(gone >> 32)); h != b;
             h = (h + 1) & mask_) {
            store_[h].word -= kOverflowOne;
        }
        --size_;
    }

    void repoint(const Where& where, std::uint32_t ref) noexcept {
        std::uint64_t& entry = store_[where.slot / kStride].slot[where.slot % kStride];
        entry = (entry & ~std::uint64_t{0xFFFF'FFFFU}) | (std::uint64_t{ref} + 1);
    }

    [[nodiscard]] const void* home_line(std::int64_t id) const noexcept {
        return &store_[hash_of(id) >> shift_];
    }

    [[nodiscard]] std::uint32_t guess(std::int64_t id) const noexcept {
        const std::uint64_t hash = hash_of(id);
        const Bucket& k = store_[hash >> shift_];
        const unsigned hits = matches(k, tag_of(hash));
        if (hits == 0) {
            return kAbsent;
        }
        return static_cast<std::uint32_t>(k.slot[std::countr_zero(hits)]) - 1;
    }

    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] std::size_t capacity() const noexcept { return buckets() * kPerBucket; }

    [[nodiscard]] bool validate_internal_state() const {
        std::vector<std::uint64_t> passed(buckets(), 0);
        std::size_t total = 0;
        for (std::size_t b = 0; b < buckets(); ++b) {
            const Bucket& k = store_[b];
            const std::size_t n = k.word & 0xFF;
            if (n > kSlots) {
                return false;
            }
            for (std::size_t j = 0; j < kSlots; ++j) {
                const std::uint64_t entry = k.slot[j];
                if ((j < n) != (entry != 0) || (entry != 0 && ((entry >> 32) & 1U) == 0)) {
                    return false;
                }
                if (entry != 0) {
                    for (std::size_t h = home(static_cast<std::uint32_t>(entry >> 32)); h != b;
                         h = (h + 1) & mask_) {
                        ++passed[h];
                    }
                }
            }
            total += n;
        }
        for (std::size_t b = 0; b < buckets(); ++b) {
            if ((store_[b].word >> 8) != passed[b]) {
                return false;
            }
        }
        return total == size_;
    }

private:
    static constexpr std::uint64_t kGolden = 0x9E37'79B9'7F4A'7C15ULL;
    static constexpr unsigned kSlots = 7;
    static constexpr std::size_t kStride = 8;
    static constexpr std::size_t kPerBucket = 4;
    static constexpr std::uint64_t kOverflowOne = std::uint64_t{1} << 8;

    struct alignas(64) Bucket {
        std::uint64_t slot[kSlots]; // the bottom `count` taken, the rest zero
        std::uint64_t word; // count (low byte); ids that passed it full (from bit 8)
    };
    static_assert(sizeof(Bucket) == 64);

    static std::uint32_t tag_of(std::uint64_t hash) noexcept {
        return static_cast<std::uint32_t>(hash >> 32) | 1U;
    }

    /// The tag is the hash's top half, so it gives the home bucket.
    [[nodiscard]] std::size_t home(std::uint32_t tag) const noexcept {
        return (std::uint64_t{tag} << 32) >> shift_;
    }

    /// Empty slots are zero and tags odd, so all seven compare safely.
    static unsigned matches(const Bucket& k, std::uint32_t tag) noexcept {
        return platform::high_halves_equal<kSlots>(k.slot, tag);
    }

    void push(std::size_t b, std::uint64_t entry) noexcept {
        for (;;) {
            Bucket& k = store_[b];
            const std::size_t n = k.word & 0xFF;
            if (n < kSlots) {
                k.slot[n] = entry;
                k.word += 1;
                return;
            }
            k.word += kOverflowOne;
            b = (b + 1) & mask_;
        }
    }

    void resize(std::size_t buckets) {
        std::vector<Bucket> old;
        old.swap(store_);
        store_.assign(buckets, Bucket{});
        mask_ = buckets - 1;
        shift_ = 64U - static_cast<unsigned>(std::countr_zero(buckets));
        for (const Bucket& k : old) {
            for (std::size_t j = 0; j < (k.word & 0xFF); ++j) {
                push(home(static_cast<std::uint32_t>(k.slot[j] >> 32)), k.slot[j]);
            }
        }
    }

    [[nodiscard]] std::size_t buckets() const noexcept { return mask_ + 1; }

    // 48 bytes, so a book can keep its best prices in the same cache line.
    std::vector<Bucket> store_;
    std::uint64_t multiplier_ = kGolden;
    std::size_t mask_ = 0;
    unsigned shift_ = 64;
    std::uint32_t size_ = 0;
};

} // namespace oeme::core
