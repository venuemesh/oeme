// SPDX-License-Identifier: Apache-2.0
#include "oeme/config/config_file.hpp"

#include "oeme/config/document.hpp"
#include "oeme/config/settings.hpp"

#include <sys/stat.h>

#include <algorithm>
#include <set>

namespace oeme::config {

namespace {

constexpr std::string_view kSchemaText =
    "The version of this file's layout. A file without it is version 1; a build refuses a file "
    "of a newer version than it reads.";

constexpr std::string_view kHeading =
    "An exchange node's configuration. Each setting has its description above it, then its class "
    "-- "
    "restart: read at start; state: changes answers, and is in the fingerprint; live: changes no "
    "answer, and `oeme-config admin SOCKET set` applies it to a serving primary -- and "
    "what it takes. A setting left out keeps its default. Each can be overridden by its "
    "environment variable, "
    "OEME_<SECTION>_<KEY>, and then by --set section.key=value.";

LoadedConfig load(const std::vector<Entry>& file_entries,
                  const std::vector<std::string>& syntax,
                  const ConfigSources& sources,
                  std::string_view source) {
    LoadedConfig loaded;
    if (!syntax.empty()) {
        loaded.errors = syntax;
        return loaded;
    }
    ErrorList errors;
    // A newer schema stops the reading: its keys may mean what this build does not know.
    std::vector<Entry> entries;
    for (const Entry& entry : file_entries) {
        if (entry.path != "schema") {
            entries.push_back(entry);
            continue;
        }
        const std::int64_t* version = std::get_if<std::int64_t>(&entry.value.value);
        if (version == nullptr) {
            errors.add(entry, "schema",
                       "wants an integer, not " + std::string{entry.value.type_name});
        } else if (*version < 1) {
            errors.add(entry, "schema", "versions begin at 1");
        } else if (*version > kConfigSchema) {
            loaded.errors.push_back(entry.where + ": schema: version " + std::to_string(*version)
                                    + " is newer than this build reads ("
                                    + std::to_string(kConfigSchema)
                                    + "): run the release that wrote the file, or write it again "
                                      "for this one (oeme-config print)");
            return loaded;
        }
    }
    if (sources.environment) {
        for (Entry& e : environment_entries(settings(), sources.environment)) {
            entries.push_back(std::move(e));
        }
    }
    std::uint32_t order = 0;
    for (const std::string& assignment : sources.sets) {
        Entry entry;
        std::string error;
        if (!set_entry(assignment, ++order, entry, error)) {
            errors.add(2, order, 0, error);
            continue;
        }
        entries.push_back(std::move(entry));
    }

    std::vector<const Entry*> rest;
    apply_node_entries(loaded.config, entries, errors, rest);
    unknown_sections(rest, errors);
    errors.move_to(loaded.errors);

    for (std::string& error : validate_node(loaded.config)) {
        loaded.errors.push_back(std::string{source} + ": " + std::move(error));
    }
    return loaded;
}

} // namespace

void apply_node_entries(NodeConfig& config,
                        std::span<const Entry> entries,
                        ErrorList& errors,
                        std::vector<const Entry*>& rest) {
    for (const Entry& entry : entries) {
        if (!apply_entry(settings(), sections(), config, entry, errors)) {
            rest.push_back(&entry);
        }
    }
}

void unknown_sections(std::span<const Entry* const> rest, ErrorList& errors) {
    std::set<std::string> told;
    for (const Entry* entry : rest) {
        const std::string section = entry->path.substr(0, entry->path.find('.'));
        if (told.insert(section).second) {
            errors.add_at_key(*entry, section, "no such section");
        }
    }
}

LoadedConfig parse_config(std::string_view text, std::string_view source) {
    const Document document = parse_document(text, source);
    return load(document.entries, document.errors, ConfigSources{}, source);
}

LoadedConfig load_config(const std::filesystem::path& file) {
    return load_config(ConfigSources{.file = file, .environment = {}, .sets = {}});
}

LoadedConfig load_config(const ConfigSources& sources) {
    if (sources.file.empty()) {
        return load({}, {}, sources, "config");
    }
    const std::string name = sources.file.string();
    std::string text;
    std::string error;
    if (!read_file(name, text, error)) {
        LoadedConfig failed;
        failed.errors.push_back(error);
        return failed;
    }
    const Document document = parse_document(text, name);
    return load(document.entries, document.errors, sources, name);
}

std::string print_config(const NodeConfig& config, Secrets secrets) {
    std::string out;
    detail::comment(out, kHeading);
    out += '\n';
    detail::comment(out, kSchemaText);
    out += "schema = " + std::to_string(kConfigSchema) + "\n";
    out += print_rows(settings(), sections(), config, {}, secrets == Secrets::HIDDEN);
    return out;
}

std::string exposed_secrets(const std::filesystem::path& file) {
    const std::string name = file.string();
    struct stat status{};
    if (::stat(name.c_str(), &status) != 0 || (status.st_mode & (S_IRWXG | S_IRWXO)) == 0) {
        return {};
    }
    std::string text;
    std::string error;
    if (!read_file(name, text, error)) {
        return {};
    }
    const std::span<const Setting> rows = settings();
    for (const Entry& entry : parse_document(text, name).entries) {
        const auto row = std::ranges::find_if(
            rows, [&entry](const Setting& s) { return s.secret && s.path == entry.path; });
        if (row == rows.end()) {
            continue;
        }
        SettingValue value;
        std::string wanted;
        if (convert(*row, entry.value, value, wanted) && detail::is_set(value)) {
            return name + ": holds " + entry.path
                   + ", a secret, and others may read it: chmod 600 (or give it in "
                   + environment_name(*row) + " instead)";
        }
    }
    return {};
}

std::string settings_markdown() {
    return markdown_rows(settings(), NodeConfig{});
}

} // namespace oeme::config
