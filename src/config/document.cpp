// SPDX-License-Identifier: Apache-2.0
#include "oeme/config/document.hpp"

#include <toml++/toml.hpp>

#include <algorithm>
#include <fstream>
#include <sstream>

namespace oeme::config {

namespace {

std::string_view type_name(const toml::node& node) noexcept {
    switch (node.type()) {
    case toml::node_type::table:
        return "a table";
    case toml::node_type::array:
        return "an array";
    case toml::node_type::string:
        return "a string";
    case toml::node_type::integer:
        return "an integer";
    case toml::node_type::floating_point:
        return "a floating-point number";
    case toml::node_type::boolean:
        return "a boolean";
    case toml::node_type::date:
    case toml::node_type::time:
    case toml::node_type::date_time:
        return "a date or a time";
    case toml::node_type::none:
        break;
    }
    return "nothing";
}

class Walker {
public:
    explicit Walker(std::string_view source) : source_{source} {}

    void table(const toml::table& table, const std::string& prefix) {
        for (const auto& [key, node] : table) {
            const std::string path =
                prefix.empty() ? std::string{key.str()} : prefix + "." + std::string{key.str()};
            if (const toml::table* inner = node.as_table()) {
                this->table(*inner, path);
                continue;
            }
            if (const toml::array* array = node.as_array();
                array != nullptr && array->is_array_of_tables()) {
                std::size_t index = 0;
                for (const toml::node& element : *array) {
                    this->table(*element.as_table(), path + "." + std::to_string(index++));
                }
                continue;
            }
            value(path, node, key.source());
        }
    }

    std::vector<Entry> take() {
        std::ranges::stable_sort(entries_, {},
                                 [](const Entry& e) { return std::pair{e.line, e.column}; });
        return std::move(entries_);
    }

private:
    void value(const std::string& path, const toml::node& node, const toml::source_region& key) {
        Entry entry;
        entry.path = path;
        entry.value.type_name = type_name(node);
        if (const auto* b = node.as_boolean()) {
            entry.value.value = b->get();
        } else if (const auto* i = node.as_integer()) {
            entry.value.value = i->get();
        } else if (const auto* d = node.as_floating_point()) {
            entry.value.value = d->get();
        } else if (const auto* s = node.as_string()) {
            entry.value.value = s->get();
        } else if (const auto* list = node.as_array()) {
            std::vector<std::int64_t> integers;
            bool all = true;
            for (const toml::node& element : *list) {
                const auto* v = element.as_integer();
                all = all && v != nullptr;
                if (v != nullptr) {
                    integers.push_back(v->get());
                }
            }
            if (all) {
                entry.value.value = std::move(integers);
            }
        }
        const toml::source_region& at = node.source().begin.line != 0 ? node.source() : key;
        entry.line = at.begin.line;
        entry.column = at.begin.column;
        entry.where = std::string{source_} + ":" + std::to_string(entry.line) + ":"
                      + std::to_string(entry.column);
        entry.key_line = key.begin.line;
        entry.key_column = key.begin.column;
        entries_.push_back(std::move(entry));
    }

    std::string_view source_;
    std::vector<Entry> entries_;
};

} // namespace

Document parse_document(std::string_view text, std::string_view source) {
    Document document;
    toml::table root;
    try {
        root = toml::parse(text, source);
    } catch (const toml::parse_error& error) {
        document.errors.push_back(std::string{source} + ":"
                                  + std::to_string(error.source().begin.line) + ":"
                                  + std::to_string(error.source().begin.column)
                                  + ": syntax: " + std::string{error.description()});
        return document;
    }
    Walker walker{source};
    walker.table(root, "");
    document.entries = walker.take();
    return document;
}

bool read_file(const std::string& path, std::string& text, std::string& error) {
    std::ifstream in{path, std::ios::binary};
    if (!in) {
        error = path + ": cannot be read";
        return false;
    }
    std::ostringstream all;
    all << in.rdbuf();
    text = all.str();
    return true;
}

} // namespace oeme::config
