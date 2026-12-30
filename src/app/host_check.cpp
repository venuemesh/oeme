// SPDX-License-Identifier: Apache-2.0
#include "oeme/app/host_check.hpp"

#include "oeme/config/settings.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sched.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/statfs.h>
#include <sys/statvfs.h>
#include <sys/timex.h>
#include <unistd.h>

#include <cerrno>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string_view>

namespace oeme::app {

namespace {

constexpr std::int64_t kExt4 = 0xEF53;
constexpr std::int64_t kXfs = 0x58465342;
constexpr std::int64_t kTmpfs = 0x01021994;
constexpr std::int64_t kRamfs = 0x858458F6;
constexpr std::int64_t kNfs = 0x6969;
constexpr std::int64_t kCifs = 0xFF534D42;
constexpr std::int64_t kSmb2 = 0xFE534D42;
constexpr std::int64_t kFuse = 0x65735546;
constexpr std::int64_t kOverlay = 0x794C7630;

constexpr std::uint64_t kGb = std::uint64_t{1} << 30;
constexpr std::uint64_t kLowRoom = 10 * kGb;
constexpr std::uint64_t kOpenFiles = 65'536;
constexpr std::int64_t kClockErrorUs = 100'000;

std::set<std::int64_t> cpu_list(std::string_view text) {
    std::set<std::int64_t> out;
    while (!text.empty()) {
        const std::size_t comma = text.find(',');
        std::string_view part = text.substr(0, comma);
        text = comma == std::string_view::npos ? std::string_view{} : text.substr(comma + 1);
        while (!part.empty() && (part.back() == '\n' || part.back() == ' ')) {
            part.remove_suffix(1);
        }
        if (part.empty()) {
            continue;
        }
        const std::size_t dash = part.find('-');
        std::int64_t first = 0;
        std::int64_t last = 0;
        const std::string_view a = part.substr(0, dash);
        if (std::from_chars(a.data(), a.data() + a.size(), first).ec != std::errc{}) {
            continue;
        }
        last = first;
        if (dash != std::string_view::npos) {
            const std::string_view b = part.substr(dash + 1);
            if (std::from_chars(b.data(), b.data() + b.size(), last).ec != std::errc{}) {
                continue;
            }
        }
        for (std::int64_t c = first; c <= last && c - first < 65'536; ++c) {
            out.insert(c);
        }
    }
    return out;
}

std::string file_text(const char* path) {
    std::ifstream in{path};
    std::ostringstream text;
    text << in.rdbuf();
    return text.str();
}

std::string fs_name(std::int64_t magic) {
    switch (magic) {
    case kExt4:
        return "ext4";
    case kXfs:
        return "xfs";
    case kTmpfs:
        return "tmpfs";
    case kRamfs:
        return "ramfs";
    case kNfs:
        return "nfs";
    case kCifs:
    case kSmb2:
        return "smb";
    case kFuse:
        return "fuse";
    case kOverlay:
        return "overlayfs";
    default: {
        std::ostringstream text;
        text << "file system 0x" << std::hex << magic;
        return text.str();
    }
    }
}

std::string cpus_text(const std::set<std::int64_t>& cpus) {
    std::string out;
    for (const std::int64_t c : cpus) {
        out += (out.empty() ? "" : ",") + std::to_string(c);
    }
    return out.empty() ? std::string{"none"} : out;
}

/// SO_REUSEADDR as the node's listeners set it: a held port fails, TIME_WAIT does not.
std::string bind_error(const std::string& address, std::int64_t port) {
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_port = htons(static_cast<std::uint16_t>(port));
    if (::inet_pton(AF_INET, address.c_str(), &where.sin_addr) != 1) {
        return "not an IPv4 address";
    }
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return std::strerror(errno);
    }
    int one = 1;
    static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)));
    const bool bound = ::bind(fd, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) == 0;
    const int error = errno;
    ::close(fd);
    return bound ? std::string{} : std::string{std::strerror(error)};
}

} // namespace

std::vector<BoundPort> bound_ports(const config::NodeConfig& config) {
    std::vector<BoundPort> out;
    const auto add = [&out](std::string_view setting, const std::string& address,
                            std::int64_t port) {
        if (port != 0) {
            out.push_back(
                BoundPort{.setting = std::string{setting}, .address = address, .port = port});
        }
    };
    if (config.role == "WITNESS") {
        add("witness.port", config.witness_listen_address, config.witness_port);
    } else {
        if (config.pipeline.replication) {
            add("replication.port", config.replication_address, config.replication_port);
        }
        add("replication.async_port", config.replication_address, config.replication_async_port);
        add("gateway.port", config.gateway_address, config.gateway_port);
        add("feed.port", config.feed_address, config.feed_port);
    }
    add("metrics.port", config.metrics_address, config.metrics_port);
    return out;
}

HostFacts read_host(const config::NodeConfig& config) {
    HostFacts facts;
    facts.online = cpu_list(file_text("/sys/devices/system/cpu/online"));
    facts.isolated = cpu_list(file_text("/sys/devices/system/cpu/isolated"));
    cpu_set_t set;
    CPU_ZERO(&set);
    if (::sched_getaffinity(0, sizeof(set), &set) == 0) {
        for (std::size_t c = 0; c < CPU_SETSIZE; ++c) {
            if (CPU_ISSET(c, &set)) {
                facts.allowed.insert(static_cast<std::int64_t>(c));
            }
        }
    }
    timex clock{};
    if (const int state = ::adjtimex(&clock); state >= 0) {
        facts.clock = HostFacts::Clock{.synchronised =
                                           state != TIME_ERROR && (clock.status & STA_UNSYNC) == 0,
                                       .max_error_us = clock.maxerror};
    }
    if (!config.journal_dir.empty()) {
        std::filesystem::path at{config.journal_dir};
        std::error_code error;
        while (!at.empty() && !std::filesystem::exists(at, error) && at != at.parent_path()) {
            at = at.parent_path();
        }
        struct statfs fs{};
        if (!at.empty() && ::statfs(at.c_str(), &fs) == 0) {
            facts.journal_fs = static_cast<std::int64_t>(fs.f_type);
        }
        struct statvfs room{};
        if (!at.empty() && ::statvfs(at.c_str(), &room) == 0) {
            facts.journal_free_bytes = static_cast<std::uint64_t>(room.f_bavail) * room.f_frsize;
        }
    }
    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) == 0) {
        facts.open_files = limit.rlim_cur;
    }
    if (::getrlimit(RLIMIT_CORE, &limit) == 0) {
        facts.core_bytes = limit.rlim_cur == RLIM_INFINITY ? ~std::uint64_t{0} : limit.rlim_cur;
    }
    for (BoundPort& port : bound_ports(config)) {
        std::string error = bind_error(port.address, port.port);
        facts.ports.push_back(HostFacts::Port{.port = std::move(port), .error = std::move(error)});
    }
    return facts;
}

std::vector<HostLine> host_check(const config::NodeConfig& config, const HostFacts& facts) {
    using Level = HostLine::Level;
    std::vector<HostLine> out;
    const auto say = [&out](Level level, std::string text) {
        out.push_back(HostLine{.level = level, .text = std::move(text)});
    };
    const auto pinned = config::pinned_cpus(config);
    if (pinned.empty()) {
        say(Level::WARN, "cpu: no thread is pinned; the scheduler moves the stages");
    }
    for (const auto& [cpu, name] : pinned) {
        const std::string what = std::string{name} + ": CPU " + std::to_string(cpu);
        if (!facts.online.contains(cpu)) {
            say(Level::FAIL, what + " is not online (online: " + cpus_text(facts.online) + ")");
        } else if (!facts.allowed.contains(cpu)) {
            say(Level::FAIL, what + " is outside the process's CPUs (" + cpus_text(facts.allowed)
                                 + "): systemd's CPUAffinity or the container's cpuset");
        } else if (!facts.isolated.contains(cpu)) {
            say(Level::WARN, what + " is not isolated: other work may run on it (isolcpus)");
        } else {
            say(Level::PASS, what + ", isolated");
        }
    }
    if (!facts.clock.has_value()) {
        say(Level::WARN, "clock: its state cannot be read");
    } else if (!facts.clock->synchronised) {
        say(Level::FAIL, "clock: not synchronised; orders' times and expiries come from it "
                         "(chrony or ntpd)");
    } else if (facts.clock->max_error_us > kClockErrorUs) {
        say(Level::WARN, "clock: synchronised, but its error may be "
                             + std::to_string(facts.clock->max_error_us / 1'000) + " ms");
    } else {
        say(Level::PASS, "clock: synchronised");
    }
    if (config.role != "WITNESS" && !config.journal_dir.empty()) {
        if (!facts.journal_fs.has_value()) {
            say(Level::WARN, "journal.dir: its file system cannot be read");
        } else {
            const std::int64_t fs = *facts.journal_fs;
            const std::string what = "journal.dir: " + fs_name(fs);
            if (fs == kExt4 || fs == kXfs) {
                say(Level::PASS, what);
            } else if (fs == kTmpfs || fs == kRamfs) {
                say(Level::FAIL, what + " is memory: the journal is gone with the host");
            } else if (fs == kNfs || fs == kCifs || fs == kSmb2 || fs == kFuse) {
                say(Level::FAIL, what + " is over the network: its fsync is not the disk's");
            } else {
                say(Level::WARN, what + ": the journal is measured on ext4 and xfs");
            }
        }
        const std::string room =
            std::to_string(facts.journal_free_bytes / kGb) + " GB free in journal.dir";
        say(facts.journal_free_bytes < kLowRoom ? Level::WARN : Level::PASS, room);
    }
    say(facts.open_files < kOpenFiles ? Level::WARN : Level::PASS,
        "open files: " + std::to_string(facts.open_files)
            + (facts.open_files < kOpenFiles ? ", under 65536 (LimitNOFILE)" : ""));
    say(facts.core_bytes == 0 ? Level::WARN : Level::PASS,
        facts.core_bytes == 0 ? std::string{"core dumps: off (LimitCORE)"}
                              : std::string{"core dumps: on"});
    // Check with the node stopped: it holds its own ports.
    const bool later = config.role == "STANDBY" || config.role == "REPLICA";
    for (const HostFacts::Port& each : facts.ports) {
        const BoundPort& port = each.port;
        const std::string what =
            port.setting + ": " + port.address + ":" + std::to_string(port.port);
        if (each.error.empty()) {
            say(Level::PASS, what + " can be bound");
        } else {
            const bool promoted = later && port.setting != "metrics.port";
            say(Level::FAIL, what + " cannot be bound (" + each.error + "): "
                                 + (promoted ? "the promotion would fail there"
                                             : "the node would fail to start there"));
        }
    }
    return out;
}

std::string host_report(const std::vector<HostLine>& lines) {
    std::string out;
    for (const HostLine& line : lines) {
        switch (line.level) {
        case HostLine::Level::PASS:
            out += "PASS ";
            break;
        case HostLine::Level::WARN:
            out += "WARN ";
            break;
        case HostLine::Level::FAIL:
            out += "FAIL ";
            break;
        }
        out += line.text + "\n";
    }
    return out;
}

} // namespace oeme::app
