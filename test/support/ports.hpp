// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <fcntl.h>
#include <netinet/in.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>

namespace oeme::test {

namespace ports_detail {

struct PortRange {
    std::uint32_t first = 0;
    std::uint32_t last = 0;
};

inline PortRange range() {
    std::uint32_t low = 32'768;
    std::uint32_t high = 60'999;
    {
        std::ifstream in{"/proc/sys/net/ipv4/ip_local_port_range"};
        std::uint32_t read_low = 0;
        std::uint32_t read_high = 0;
        if (in >> read_low >> read_high && read_low <= read_high && read_high <= 65'535) {
            low = read_low;
            high = read_high;
        }
    }
    constexpr std::uint32_t kFloor = 10'000; // clear of the well-known and most registered ports
    constexpr std::uint32_t kLeast = 2'000;
    if (low > kFloor + kLeast) {
        return PortRange{.first = kFloor, .last = low - 1};
    }
    if (high + kLeast < 65'535) {
        return PortRange{.first = high + 1, .last = 65'535};
    }
    return PortRange{.first = 20'000, .last = 30'000};
}

inline bool bindable(std::uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return false;
    }
    const int one = 1;
    static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    const bool bound =
        ::bind(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0;
    ::close(fd);
    return bound;
}

/// OEME_TEST_PORT_LOCKS names a folder that containers on the host's network both see.
inline std::filesystem::path lock_folder() {
    const char* named = std::getenv("OEME_TEST_PORT_LOCKS");
    std::filesystem::path folder = named != nullptr && *named != '\0'
                                       ? std::filesystem::path{named}
                                       : std::filesystem::temp_directory_path() / "oeme_ports";
    std::error_code ignored;
    std::filesystem::create_directories(folder, ignored);
    // Another user's run on the same host shares the folder.
    std::filesystem::permissions(folder, std::filesystem::perms::all,
                                 std::filesystem::perm_options::add, ignored);
    return folder;
}

/// The descriptor is never closed: the lock goes when the process does, a crash included.
inline bool lock(const std::filesystem::path& folder, std::uint16_t port) {
    const std::string file = (folder / (std::to_string(port) + ".lock")).string();
    const int fd = ::open(file.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0666);
    if (fd < 0) {
        return false;
    }
    if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
        ::close(fd);
        return false;
    }
    return true;
}

} // namespace ports_detail

inline std::uint16_t reserve_port() {
    static std::mutex mutex;
    static const ports_detail::PortRange kRange = ports_detail::range();
    static const std::filesystem::path kFolder = ports_detail::lock_folder();
    // Processes start their search at different places, so that a run's tests seldom meet.
    static std::uint32_t next = static_cast<std::uint32_t>(
        (static_cast<std::uint64_t>(::getpid()) * 7'919U
         + static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count()))
        % (kRange.last - kRange.first + 1));
    const std::lock_guard guard{mutex};
    const std::uint32_t size = kRange.last - kRange.first + 1;
    for (std::uint32_t tried = 0; tried < size; ++tried) {
        const auto port = static_cast<std::uint16_t>(kRange.first + next);
        next = (next + 1) % size;
        if (!ports_detail::lock(kFolder, port)) {
            continue;
        }
        if (ports_detail::bindable(port)) {
            return port;
        }
        // Another program holds it: keeping the lock costs one port and keeps other tests off it.
    }
    throw std::runtime_error("no free port to reserve");
}

} // namespace oeme::test
