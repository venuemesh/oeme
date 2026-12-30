// SPDX-License-Identifier: Apache-2.0

#include "oeme/journal/journal_tool.hpp"

#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

int main(int argc, char** argv) {
    const std::vector<std::string> args(argv + 1, argv + argc);
    // The environment too, so the node's settings read as the node read them.
    return oeme::journal::run(args, std::cout, std::cerr,
                              [](const char* name) -> const char* { return std::getenv(name); });
}
