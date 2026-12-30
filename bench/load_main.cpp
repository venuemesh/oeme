// SPDX-License-Identifier: Apache-2.0

#include "load.hpp"

#include <cstdio>
#include <iostream>
#include <string_view>
#include <vector>

int main(int argc, char** argv) {
    // Line-buffered even into a file, so a run that dies keeps its last lines.
    static_cast<void>(std::setvbuf(stdout, nullptr, _IOLBF, 0));
    if (argc < 2) {
        return oeme::bench::load::usage();
    }
    oeme::bench::load::LoadArgs args;
    if (!oeme::bench::load::read_args(argc, argv, args)
        || (args.mode != "prepare" && args.mode != "run")) {
        return oeme::bench::load::usage();
    }
    std::vector<std::string_view> rest{args.bench.begin(), args.bench.end()};
    const oeme::bench::ParsedOptions parsed = oeme::bench::parse_options(rest);
    for (const std::string& error : parsed.errors) {
        std::cerr << error << '\n';
    }
    if (!parsed.errors.empty() || parsed.usage) {
        return 2;
    }
    if (parsed.options.scenario_runner != oeme::bench::load::kRunner) {
        std::cerr << (parsed.options.scenario_file.empty() ? std::string{"the run"}
                                                           : parsed.options.scenario_file)
                  << ": run by " << parsed.options.scenario_runner << ", not oeme-load\n";
        return 2;
    }
    return args.mode == "prepare" ? oeme::bench::load::prepare(parsed.options, args)
                                  : oeme::bench::load::run(parsed.options, args);
}
