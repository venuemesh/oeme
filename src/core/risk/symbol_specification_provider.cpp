// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/risk/symbol_specification_provider.hpp"
#include "oeme/core/persistence/snapshot.hpp"

namespace oeme::core {

SymbolSpecificationProvider::SymbolSpecificationProvider(const SymbolSpecificationProvider& other)
    : specs_{other.specs_} {
    refile();
}

SymbolSpecificationProvider& SymbolSpecificationProvider::operator=(
    const SymbolSpecificationProvider& other) {
    if (this != &other) {
        specs_ = other.specs_;
        refile();
    }
    return *this;
}

CommandResultCode SymbolSpecificationProvider::add_symbol(const CoreSymbolSpecification& spec) {
    const auto [it, inserted] = specs_.try_emplace(spec.symbol_id, spec.registered());
    if (!inserted) {
        return CommandResultCode::SYMBOL_MGMT_SYMBOL_ALREADY_EXISTS;
    }
    file(it->second);
    return CommandResultCode::SUCCESS;
}

const CoreSymbolSpecification* SymbolSpecificationProvider::find_in_map(
    std::int32_t symbol_id) const noexcept {
    const auto it = specs_.find(symbol_id);
    return it == specs_.end() ? nullptr : &it->second;
}

void SymbolSpecificationProvider::file(const CoreSymbolSpecification& spec) {
    const auto at = static_cast<std::uint32_t>(spec.symbol_id);
    if (at >= kDenseLimit) {
        return;
    }
    if (at >= dense_.size()) {
        dense_.resize(static_cast<std::size_t>(at) + 1, nullptr);
    }
    dense_[at] = &spec;
}

void SymbolSpecificationProvider::refile() {
    dense_.clear();
    for (const auto& [symbol_id, spec] : specs_) {
        file(spec);
    }
}

StateHash SymbolSpecificationProvider::state_hash() const {
    UnorderedHash hasher;
    for (const auto& [symbol_id, spec] : specs_) {
        hasher.entry(symbol_id, spec.state_hash());
    }
    return hasher.finish();
}

bool SymbolSpecificationProvider::validate_internal_state() const {
    std::size_t filed = 0;
    for (const CoreSymbolSpecification* spec : dense_) {
        filed += spec != nullptr ? 1U : 0U;
    }
    for (const auto& [symbol_id, spec] : specs_) {
        if (spec.symbol_id != symbol_id) {
            return false;
        }
        if (find(symbol_id) != &spec) {
            return false;
        }
        if (!spec.is_consistent()) {
            return false;
        }
        if (static_cast<std::uint32_t>(symbol_id) < kDenseLimit) {
            --filed;
        }
    }
    return filed == 0;
}

void SymbolSpecificationProvider::write_snapshot(BytesWriter& out) const {
    out.write_i32(static_cast<std::int32_t>(specs_.size()));
    for (const auto* entry : in_key_order(specs_)) {
        oeme::core::write_snapshot(out, entry->second);
    }
}

bool SymbolSpecificationProvider::read_snapshot(BytesReader& in, std::int32_t version) {
    reset();

    const std::optional<std::int32_t> count = in.read_i32();
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 45U > in.remaining()) {
        return false;
    }

    for (std::int32_t i = 0; i < *count; ++i) {
        CoreSymbolSpecification spec;
        if (!oeme::core::read_snapshot(in, spec, version)) {
            return false;
        }
        const auto [it, inserted] = specs_.emplace(spec.symbol_id, spec);
        if (!inserted) {
            return false;
        }
        file(it->second);
    }
    return true;
}

} // namespace oeme::core
