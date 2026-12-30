// SPDX-License-Identifier: Apache-2.0

#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <random>
#include <string>
#include <vector>

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size);

namespace {

const std::vector<std::uint8_t>* current = nullptr;
std::string current_name;

extern "C" void keep(int signal) {
    if (current == nullptr) {
        std::fprintf(stderr, "the input was %s\n", current_name.c_str());
    } else {
        if (std::FILE* out = std::fopen(current_name.c_str(), "wb"); out != nullptr) {
            std::fwrite(current->data(), 1, current->size(), out);
            std::fclose(out);
            std::fprintf(stderr, "the input is in %s\n", current_name.c_str());
        }
    }
    std::signal(signal, SIG_DFL);
    std::raise(signal);
}

void run_file(const std::filesystem::path& path) {
    current = nullptr;
    current_name = path.string();
    std::ifstream file{path, std::ios::binary};
    if (!file) {
        std::fprintf(stderr, "cannot read %s\n", current_name.c_str());
        std::exit(2);
    }
    const std::vector<char> bytes{std::istreambuf_iterator<char>{file},
                                  std::istreambuf_iterator<char>{}};
    static_cast<void>(
        LLVMFuzzerTestOneInput(reinterpret_cast<const std::uint8_t*>(bytes.data()), bytes.size()));
}

} // namespace

int main(int argc, char** argv) {
    std::uint64_t random = 0;
    std::uint64_t seed = 1;
    std::size_t max_len = 2'048;
    std::size_t files = 0;
    std::signal(SIGABRT, keep);
    for (int i = 1; i < argc; ++i) {
        const std::string arg{argv[i]};
        if (arg == "--random" && i + 1 < argc) {
            random = std::strtoull(argv[++i], nullptr, 10);
        } else if (arg == "--seed" && i + 1 < argc) {
            seed = std::strtoull(argv[++i], nullptr, 10);
        } else if (arg == "--max-len" && i + 1 < argc) {
            max_len = std::strtoull(argv[++i], nullptr, 10);
        } else if (std::filesystem::is_directory(arg)) {
            std::size_t in_folder = 0;
            for (const auto& entry : std::filesystem::directory_iterator{arg}) {
                if (entry.is_regular_file()) {
                    run_file(entry.path());
                    ++files;
                    ++in_folder;
                }
            }
            if (in_folder == 0) {
                std::fprintf(stderr, "%s holds no inputs\n", arg.c_str());
                return 2;
            }
        } else if (!std::filesystem::exists(arg)) {
            std::fprintf(stderr, "no such input: %s\n", arg.c_str());
            return 2;
        } else {
            run_file(arg);
            ++files;
        }
    }

    std::mt19937_64 rng{seed};
    std::vector<std::uint8_t> input;
    current = &input;
    for (std::uint64_t n = 0; n < random; ++n) {
        input.resize(rng() % (max_len + 1));
        for (std::uint8_t& byte : input) {
            byte = static_cast<std::uint8_t>(rng());
        }
        current_name = "crash-" + std::to_string(seed) + "-" + std::to_string(n);
        static_cast<void>(LLVMFuzzerTestOneInput(input.data(), input.size()));
    }
    std::printf("%zu files and %llu random inputs, nothing found\n", files,
                static_cast<unsigned long long>(random));
    return 0;
}
