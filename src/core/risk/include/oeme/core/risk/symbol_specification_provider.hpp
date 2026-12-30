// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/state_hash.hpp"
#include "oeme/core/common/bytes.hpp"
#include "oeme/core/model/symbol_specification.hpp"
#include "oeme/core/persistence/snapshot.hpp"

#include <cstdint>
#include <unordered_map>
#include <vector>

namespace oeme::core {

class SymbolSpecificationProvider {
public:
    SymbolSpecificationProvider() = default;
    /// Repoints the array at the copy's own map nodes.
    SymbolSpecificationProvider(const SymbolSpecificationProvider& other);
    SymbolSpecificationProvider& operator=(const SymbolSpecificationProvider& other);
    /// Defaulted: a moved map keeps its nodes, so the array stays valid.
    SymbolSpecificationProvider(SymbolSpecificationProvider&&) noexcept = default;
    SymbolSpecificationProvider& operator=(SymbolSpecificationProvider&&) noexcept = default;
    ~SymbolSpecificationProvider() = default;

    /// Re-adding a symbol is an error: it would reprice live holds.
    [[nodiscard]] CommandResultCode add_symbol(const CoreSymbolSpecification& spec);

    [[nodiscard]] const CoreSymbolSpecification* find(std::int32_t symbol_id) const noexcept {
        const auto at = static_cast<std::uint32_t>(symbol_id);
        if (at < dense_.size()) {
            return dense_[at];
        }
        return at < kDenseLimit ? nullptr : find_in_map(symbol_id);
    }

    [[nodiscard]] std::size_t size() const noexcept { return specs_.size(); }

    void reset() {
        specs_.clear();
        dense_.clear();
    }

    static constexpr std::uint32_t kDenseLimit = 1U << 20;

    template <typename Fn>
    void for_each(Fn&& fn) const {
        for (const auto& [symbol_id, spec] : specs_) {
            fn(symbol_id, spec);
        }
    }

    [[nodiscard]] StateHash state_hash() const;

    [[nodiscard]] bool validate_internal_state() const;

    void write_snapshot(BytesWriter& out) const;
    [[nodiscard]] bool read_snapshot(BytesReader& in,
                                     std::int32_t version = kSnapshotFormatVersion);

private:
    [[nodiscard]] const CoreSymbolSpecification* find_in_map(std::int32_t symbol_id) const noexcept;
    void file(const CoreSymbolSpecification& spec);
    void refile();

    std::unordered_map<std::int32_t, CoreSymbolSpecification> specs_;
    std::vector<const CoreSymbolSpecification*> dense_;
};

} // namespace oeme::core
