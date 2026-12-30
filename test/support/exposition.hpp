// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <gtest/gtest.h>

#include <cstring>
#include <map>
#include <set>
#include <string>

namespace oeme::core::testing {

struct Exposition {
    std::map<std::string, double> samples;
    std::set<std::string> typed;
    std::set<std::string> helped;
    bool well_formed = true;

    explicit Exposition(const std::string& text) {
        std::size_t from = 0;
        while (from < text.size()) {
            std::size_t to = text.find('\n', from);
            if (to == std::string::npos) {
                well_formed = false;
                to = text.size();
            }
            const std::string line = text.substr(from, to - from);
            from = to + 1;
            if (line.starts_with("# TYPE ")) {
                typed.insert(line.substr(7, line.find(' ', 7) - 7));
            } else if (line.starts_with("# HELP ")) {
                helped.insert(line.substr(7, line.find(' ', 7) - 7));
            } else {
                const std::size_t space = line.rfind(' ');
                if (space == std::string::npos) {
                    well_formed = false;
                    continue;
                }
                const std::string name = line.substr(0, space);
                std::string family = name.substr(0, name.find('{'));
                if (!typed.contains(family)) {
                    for (const char* suffix : {"_sum", "_count", "_bucket"}) {
                        if (family.ends_with(suffix)) {
                            family.resize(family.size() - std::strlen(suffix));
                        }
                    }
                }
                well_formed = well_formed && typed.contains(family) && helped.contains(family)
                              && !samples.contains(name);
                samples[name] = std::stod(line.substr(space + 1));
            }
        }
    }
    [[nodiscard]] double at(const std::string& name) const {
        const auto found = samples.find(name);
        EXPECT_NE(found, samples.end()) << name;
        return found == samples.end() ? -1e300 : found->second;
    }
};

} // namespace oeme::core::testing
