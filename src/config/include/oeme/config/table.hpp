// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace oeme::config {

enum class SettingClass : std::uint8_t {
    RESTART,
    /// In the configuration fingerprint: it changes answers or market data.
    STATE,
    LIVE,
};

[[nodiscard]] std::string_view name_of(SettingClass klass) noexcept;

enum class SettingKind : std::uint8_t {
    BOOL,
    INTEGER,
    /// Written as a string, "0x..." or decimal, because a TOML integer is signed.
    UNSIGNED64,
    REAL,
    CHOICE,
    TEXT,
    CPUS,
};

using SettingValue =
    std::variant<bool, std::int64_t, std::uint64_t, double, std::string, std::vector<std::int64_t>>;

enum class Constraint : std::uint8_t {
    NONE,
    POWER_OF_TWO,
    POWER_OF_TWO_OR_ZERO,
};

struct RowShape {
    std::string_view path;
    SettingClass klass;
    SettingKind kind;
    std::string_view unit;
    /// Inclusive; for CPUS, the range of each CPU number.
    std::int64_t min = 0;
    std::int64_t max = 0;
    Constraint constraint = Constraint::NONE;
    std::span<const std::string_view> choices{};
    std::string_view description;
    double real_min = 0.0;
    double real_max = 0.0;
    bool secret = false;

    [[nodiscard]] std::string_view section() const noexcept {
        return path.substr(0, path.find('.'));
    }
    [[nodiscard]] std::string_view key() const noexcept { return path.substr(path.find('.') + 1); }
};

template <typename Config>
struct Row : RowShape {
    SettingValue (*get)(const Config&) = nullptr;
    void (*set)(Config&, const SettingValue&) = nullptr;
};

[[nodiscard]] std::string check_value(const RowShape& row, const SettingValue& value);

[[nodiscard]] std::string written(const RowShape& row, const SettingValue& value);

[[nodiscard]] std::string takes(const RowShape& row);

[[nodiscard]] std::string environment_name(const RowShape& row);

struct EntryValue {
    /// A list of anything but integers is `std::monostate`.
    std::variant<std::monostate, bool, std::int64_t, double, std::string, std::vector<std::int64_t>>
        value;
    std::string_view type_name;
    bool textual = false;
};

struct Entry {
    std::string path;
    EntryValue value;
    std::string where;
    /// Errors are reported file first, then environment, then command line.
    std::uint32_t rank = 0;
    std::uint32_t line = 0;
    std::uint32_t column = 0;
    std::uint32_t key_line = 0;
    std::uint32_t key_column = 0;

    [[nodiscard]] std::string key_where() const;
};

class ErrorList {
public:
    void add(const Entry& at, std::string_view path, std::string_view what);
    void add_at_key(const Entry& at, std::string_view path, std::string_view what);
    void add(std::uint32_t rank, std::uint32_t line, std::uint32_t column, std::string text);
    void move_to(std::vector<std::string>& out);
    [[nodiscard]] bool empty() const noexcept { return errors_.empty(); }

private:
    struct Error {
        std::uint32_t rank;
        std::uint32_t line;
        std::uint32_t column;
        std::string text;
    };
    std::vector<Error> errors_;
};

[[nodiscard]] bool convert(const RowShape& row,
                           const EntryValue& value,
                           SettingValue& out,
                           std::string& wanted);

[[nodiscard]] bool set_entry(std::string_view assignment,
                             std::uint32_t order,
                             Entry& out,
                             std::string& error);

template <typename Config>
bool apply_entry(std::span<const Row<Config>> rows,
                 std::span<const std::string_view> sections,
                 Config& config,
                 const Entry& entry,
                 ErrorList& errors) {
    const std::string_view path = entry.path;
    const std::string_view section = path.substr(0, path.find('.'));
    if (std::ranges::find(sections, section) == sections.end()) {
        return false;
    }
    if (path.find('.') == std::string_view::npos) {
        errors.add(entry, path,
                   std::string{"wants a table, not "} + std::string{entry.value.type_name});
        return true;
    }
    const auto row =
        std::ranges::find_if(rows, [&](const Row<Config>& r) { return r.path == path; });
    if (row == rows.end()) {
        errors.add_at_key(entry, path, "no such setting");
        return true;
    }
    SettingValue value;
    std::string wanted;
    if (!convert(*row, entry.value, value, wanted)) {
        errors.add(entry, path,
                   entry.value.textual
                       ? "wants " + wanted
                       : "wants " + wanted + ", not " + std::string{entry.value.type_name});
        return true;
    }
    if (std::string why = check_value(*row, value); !why.empty()) {
        errors.add(entry, path, why);
        return true;
    }
    row->set(config, value);
    return true;
}

template <typename Config, typename Lookup>
std::vector<Entry> environment_entries(std::span<const Row<Config>> rows, Lookup lookup) {
    std::vector<Entry> entries;
    std::uint32_t order = 0;
    for (const Row<Config>& row : rows) {
        const std::string name = environment_name(row);
        if (const char* text = lookup(name.c_str()); text != nullptr) {
            Entry entry;
            entry.path = std::string{row.path};
            entry.value.value = std::string{text};
            entry.value.type_name = "text";
            entry.value.textual = true;
            entry.where = "environment " + name;
            entry.rank = 1;
            entry.line = ++order;
            entry.key_line = order;
            entries.push_back(std::move(entry));
        }
    }
    return entries;
}

template <typename Config>
std::string print_rows(std::span<const Row<Config>> rows,
                       std::span<const std::string_view> sections,
                       const Config& config,
                       std::string_view heading,
                       bool hide_secrets = false);

template <typename Config>
std::string markdown_rows(std::span<const Row<Config>> rows,
                          const Config& defaults,
                          bool environment = true);

namespace detail {
void comment(std::string& out, std::string_view text, std::size_t width = 100);
std::string markdown_row(const RowShape& row, const SettingValue& value, bool environment = true);
[[nodiscard]] bool is_set(const SettingValue& value) noexcept;
} // namespace detail

template <typename Config>
std::string print_rows(std::span<const Row<Config>> rows,
                       std::span<const std::string_view> sections,
                       const Config& config,
                       std::string_view heading,
                       bool hide_secrets) {
    std::string out;
    if (!heading.empty()) {
        detail::comment(out, heading);
    }
    for (const std::string_view section : sections) {
        bool first = true;
        for (const Row<Config>& row : rows) {
            if (row.section() != section) {
                continue;
            }
            if (first) {
                out.append("\n[").append(section).append("]\n");
                first = false;
            }
            out += '\n';
            detail::comment(out, row.description);
            detail::comment(out, std::string{name_of(row.klass)} + "; " + takes(row));
            const SettingValue value = row.get(config);
            if (hide_secrets && row.secret && detail::is_set(value)) {
                detail::comment(out, "Hidden: a secret. `--show-secrets` prints it.");
                out.append(row.key()).append(" = \"hidden\"\n");
                continue;
            }
            out.append(row.key()).append(" = ").append(written(row, value)).append("\n");
        }
    }
    return out;
}

template <typename Config>
std::string markdown_rows(std::span<const Row<Config>> rows,
                          const Config& defaults,
                          bool environment) {
    std::string out = environment
                          ? "| Setting | Class | Default | Takes | Environment | Description |\n"
                            "|---|---|---|---|---|---|\n"
                          : "| Setting | Class | Default | Takes | Description |\n"
                            "|---|---|---|---|---|\n";
    for (const Row<Config>& row : rows) {
        out += detail::markdown_row(row, row.get(defaults), environment);
    }
    return out;
}

} // namespace oeme::config
