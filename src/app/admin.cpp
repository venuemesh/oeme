// SPDX-License-Identifier: Apache-2.0
#include "oeme/app/admin.hpp"

#include "oeme/core/common/wall_clock.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/core/persistence/journal.hpp"

#include <grp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <climits>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <span>
#include <sstream>

namespace oeme::app {

namespace {

using core::CommandResultCode;
using core::OrderCommand;
using core::OrderCommandType;

constexpr auto kAnswerWait = std::chrono::seconds{10};
constexpr std::int32_t kField = static_cast<std::int32_t>(wire::GatewayResult::FIELD);
constexpr std::int32_t kNotServing = static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING);
constexpr std::int32_t kSuccess = static_cast<std::int32_t>(CommandResultCode::SUCCESS);
constexpr std::int32_t kAccepted = static_cast<std::int32_t>(CommandResultCode::ACCEPTED);
constexpr std::int32_t kNotPermitted =
    static_cast<std::int32_t>(wire::GatewayResult::NOT_PERMITTED);
constexpr std::size_t kMostResultsHeld = 4'096;
/// `(uid_t)-1` is no uid.
constexpr std::uint64_t kMostUid = 0xFFFF'FFFEU;
constexpr std::string_view kSpace = " \t\r";

void fit_lines(std::string& text, std::size_t room) {
    constexpr std::size_t kWord = 64; // "... N more lines\n"
    if (text.size() <= room || room <= kWord) {
        if (text.size() > room) {
            text.resize(room);
        }
        return;
    }
    const std::size_t keep = room - kWord;
    const std::size_t line = text.rfind('\n', keep - 1);
    const std::size_t cut = line == std::string::npos ? keep : line + 1;
    const auto more = std::count(text.begin() + static_cast<std::ptrdiff_t>(cut), text.end(), '\n')
                      + (text.back() == '\n' ? 0 : 1);
    text.resize(cut);
    text += "... " + std::to_string(more) + " more lines\n";
}

std::optional<gid_t> group_id(const std::string& name) {
    std::vector<char> buffer(16'384);
    group entry{};
    group* found = nullptr;
    if (::getgrnam_r(name.c_str(), &entry, buffer.data(), buffer.size(), &found) == 0
        && found != nullptr) {
        return found->gr_gid;
    }
    std::uint32_t number = 0;
    const char* const end = name.data() + name.size();
    if (const auto [at, error] = std::from_chars(name.data(), end, number);
        !name.empty() && error == std::errc{} && at == end) {
        return static_cast<gid_t>(number);
    }
    return std::nullopt;
}

std::optional<std::size_t> money_index(wire::AdminAction action) {
    switch (action) {
    case wire::AdminAction::ADJUST_BALANCE:
    case wire::AdminAction::ADJUST_BALANCE_NOWAIT:
        return 0;
    case wire::AdminAction::PAY_INSURANCE:
        return 1;
    case wire::AdminAction::WITHDRAW_HOLD:
        return 2;
    case wire::AdminAction::WITHDRAW_SETTLE:
        return 3;
    case wire::AdminAction::WITHDRAW_CANCEL:
        return 4;
    case wire::AdminAction::SET_ACCOUNT_CLASS:
        return 5;
    case wire::AdminAction::KILL:
        return 6;
    default:
        return std::nullopt;
    }
}

/// Held from going back across a promotion, as the gateway's stamps are.
std::int64_t wall_ns() {
    return core::wall_clock_ns();
}

std::string_view name_of(wire::AdminAction action) {
    switch (action) {
    case wire::AdminAction::HALT_SYMBOL:
        return "halt_symbol";
    case wire::AdminAction::RESUME_SYMBOL:
        return "resume_symbol";
    case wire::AdminAction::CLOSE_SYMBOL:
        return "close_symbol";
    case wire::AdminAction::MOVE_SYMBOL:
        return "move_symbol";
    case wire::AdminAction::CANCEL_SYMBOL_ORDERS:
        return "cancel_symbol_orders";
    case wire::AdminAction::SET_MARK_PRICE:
        return "set_mark_price";
    case wire::AdminAction::SETTLE_SYMBOL:
        return "settle_symbol";
    case wire::AdminAction::FUNDING:
        return "funding";
    case wire::AdminAction::PAY_INSURANCE:
        return "pay_insurance";
    case wire::AdminAction::LIQUIDATE:
        return "liquidate";
    case wire::AdminAction::DELEVERAGE:
        return "deleverage";
    case wire::AdminAction::ADD_ACCOUNT:
        return "add_account";
    case wire::AdminAction::SUSPEND_ACCOUNT:
        return "suspend_account";
    case wire::AdminAction::RESUME_ACCOUNT:
        return "resume_account";
    case wire::AdminAction::SET_ACCOUNT_CLASS:
        return "set_account_class";
    case wire::AdminAction::ADJUST_BALANCE:
        return "adjust_balance";
    case wire::AdminAction::KILL:
        return "kill";
    case wire::AdminAction::CANCEL_ACCOUNT_ORDERS:
        return "cancel_account_orders";
    case wire::AdminAction::SNAPSHOT:
        return "snapshot";
    case wire::AdminAction::SET:
        return "set";
    case wire::AdminAction::BALANCE:
        return "balance";
    case wire::AdminAction::SESSIONS:
        return "sessions";
    case wire::AdminAction::KICK:
        return "kick";
    case wire::AdminAction::RELOAD_SESSIONS:
        return "reload_sessions";
    case wire::AdminAction::PROBE:
        return "probe";
    case wire::AdminAction::SWITCHOVER:
        return "switchover";
    case wire::AdminAction::WITHDRAW_HOLD:
        return "withdraw_hold";
    case wire::AdminAction::WITHDRAW_SETTLE:
        return "withdraw_settle";
    case wire::AdminAction::WITHDRAW_CANCEL:
        return "withdraw_cancel";
    case wire::AdminAction::ADJUST_BALANCE_NOWAIT:
        return "adjust_balance_nowait";
    case wire::AdminAction::AWAIT_RESULT:
        return "await_result";
    case wire::AdminAction::END_OF_DAY:
        return "end_of_day";
    case wire::AdminAction::AUCTION_START:
        return "auction_start";
    case wire::AdminAction::UNCROSS:
        return "uncross";
    case wire::AdminAction::VOLATILITY_HALT:
        return "volatility_halt";
    case wire::AdminAction::RELOAD_REFERENCE:
        return "reload_reference";
    case wire::AdminAction::DELIST_SYMBOL:
        return "delist_symbol";
    case wire::AdminAction::HALT_ALL:
        return "halt_all";
    case wire::AdminAction::RESUME_ALL:
        return "resume_all";
    }
    return "unknown";
}

} // namespace

OperatorsFile parse_operators(std::string_view text) {
    OperatorsFile file;
    std::map<std::uint32_t, std::size_t> ids;
    std::map<std::int64_t, std::size_t> uids;
    std::size_t number = 0;
    for (std::size_t at = 0; at <= text.size();) {
        const std::size_t end = std::min(text.find('\n', at), text.size());
        std::string_view line = text.substr(at, end - at);
        at = end + 1;
        ++number;
        line = line.substr(0, line.find('#'));
        const auto word = [&line]() -> std::string_view {
            const std::size_t begin = std::min(line.find_first_not_of(kSpace), line.size());
            const std::size_t stop = std::min(line.find_first_of(kSpace, begin), line.size());
            const std::string_view taken = line.substr(begin, stop - begin);
            line = line.substr(stop);
            return taken;
        };
        const std::string_view uid_text = word();
        if (uid_text.empty()) {
            continue;
        }
        const std::string_view id_text = word();
        const std::size_t name_at = std::min(line.find_first_not_of(kSpace), line.size());
        const std::size_t name_end = line.find_last_not_of(kSpace);
        const std::string_view name = name_end == std::string_view::npos
                                          ? std::string_view{}
                                          : line.substr(name_at, name_end + 1 - name_at);
        const std::string where = "line " + std::to_string(number) + ": ";
        const auto digits = [](std::string_view decimal, std::uint64_t& value) {
            const char* const stop = decimal.data() + decimal.size();
            const auto [past, error] = std::from_chars(decimal.data(), stop, value);
            return !decimal.empty() && error == std::errc{} && past == stop;
        };
        std::uint64_t uid = 0;
        std::uint64_t id = 0;
        if (!digits(uid_text, uid) || uid > kMostUid) {
            file.errors.push_back(where + "not a uid: " + std::string{uid_text});
            continue;
        }
        if (id_text.empty()) {
            file.errors.push_back(where + "uid " + std::string{uid_text}
                                  + " has no operator id: `uid operator_id [name]`");
            continue;
        }
        if (!digits(id_text, id) || id == 0 || id > 0xFFFF'FFFFU) {
            file.errors.push_back(
                where + "not an operator id from 1 to 4294967295: " + std::string{id_text});
            continue;
        }
        const auto key = static_cast<std::int64_t>(uid);
        if (const auto [seen, fresh] = uids.emplace(key, number); !fresh) {
            file.errors.push_back(where + "uid " + std::to_string(uid) + " is listed on line "
                                  + std::to_string(seen->second) + " too");
            continue;
        }
        if (const auto [seen, fresh] = ids.emplace(static_cast<std::uint32_t>(id), number);
            !fresh) {
            file.errors.push_back(where + "operator id " + std::to_string(id)
                                  + " is listed on line " + std::to_string(seen->second)
                                  + " too: one operator, one uid");
            continue;
        }
        file.by_uid[key] =
            Operator{.id = static_cast<std::uint32_t>(id), .name = std::string{name}};
    }
    if (file.by_uid.empty() && file.errors.empty()) {
        file.errors.emplace_back("lists no operator: nobody could use the admin socket");
    }
    return file;
}

OperatorsFile read_operators(const std::string& path) {
    struct stat status{};
    if (::stat(path.c_str(), &status) != 0) {
        return OperatorsFile{.by_uid = {},
                             .errors = {path + ": cannot be read: " + std::strerror(errno)}};
    }
    if (!S_ISREG(status.st_mode)) {
        return OperatorsFile{.by_uid = {}, .errors = {path + ": not a file"}};
    }
    std::ifstream in{path, std::ios::binary};
    std::ostringstream text;
    text << in.rdbuf();
    if (!in.good() && !in.eof()) {
        return OperatorsFile{.by_uid = {}, .errors = {path + ": cannot be read"}};
    }
    OperatorsFile file = parse_operators(text.str());
    for (std::string& error : file.errors) {
        error = path + ": " + error;
    }
    if ((status.st_mode & (S_IWGRP | S_IWOTH)) != 0) {
        file.errors.push_back(path + ": its group or others may write it; chmod go-w");
    }
    return file;
}

AdminServer::AdminServer(std::string path,
                         core::PipelinedExchangeCore& core,
                         LifecycleLog& log,
                         Snapshot snapshot)
    : path_{std::move(path)},
      core_{&core},
      log_{&log},
      snapshot_{std::move(snapshot)},
      next_cookie_{static_cast<std::uint32_t>(wall_ns() / 1'000'000)} {}

void AdminServer::on(wire::AdminAction action, Action handler) {
    actions_[action] = std::move(handler);
}

AdminServer::~AdminServer() {
    stop();
}

std::vector<OrderCommand> AdminServer::commands_of(const wire::AdminRequest& request,
                                                   std::int64_t timestamp) {
    std::vector<OrderCommand> out;
    const auto command = [&](OrderCommandType type) -> OrderCommand& {
        OrderCommand& cmd = out.emplace_back();
        cmd.command = type;
        cmd.timestamp = timestamp;
        return cmd;
    };
    const auto status = [&](core::SymbolStatus to) {
        OrderCommand& cmd = command(OrderCommandType::SET_SYMBOL_STATUS);
        cmd.symbol = request.symbol;
        cmd.size = core::to_code(to);
    };
    switch (request.action) {
    case wire::AdminAction::HALT_SYMBOL:
        status(core::SymbolStatus::HALTED);
        break;
    case wire::AdminAction::RESUME_SYMBOL:
        status(core::SymbolStatus::TRADING);
        break;
    case wire::AdminAction::CLOSE_SYMBOL:
        status(core::SymbolStatus::CLOSED);
        break;
    case wire::AdminAction::MOVE_SYMBOL:
        command(OrderCommandType::MOVE_SYMBOL).symbol = request.symbol;
        out.back().size = request.value;
        break;
    case wire::AdminAction::CANCEL_SYMBOL_ORDERS:
        command(OrderCommandType::CANCEL_SYMBOL_ORDERS).symbol = request.symbol;
        break;
    case wire::AdminAction::END_OF_DAY:
        command(OrderCommandType::END_OF_DAY).symbol = request.symbol;
        out.back().size = request.value == 1 ? 1 : 0;
        break;
    case wire::AdminAction::ADD_ACCOUNT:
        command(OrderCommandType::ADD_USER).uid = request.uid;
        break;
    case wire::AdminAction::SUSPEND_ACCOUNT:
        command(OrderCommandType::SUSPEND_USER).uid = request.uid;
        break;
    case wire::AdminAction::RESUME_ACCOUNT:
        command(OrderCommandType::RESUME_USER).uid = request.uid;
        break;
    case wire::AdminAction::SET_ACCOUNT_CLASS:
        command(OrderCommandType::SET_ACCOUNT_CLASS).uid = request.uid;
        out.back().size = request.value;
        break;
    case wire::AdminAction::ADJUST_BALANCE:
    case wire::AdminAction::ADJUST_BALANCE_NOWAIT: {
        if (request.transaction <= 0) {
            break; // the transaction number makes an adjustment apply once
        }
        OrderCommand& cmd = command(OrderCommandType::BALANCE_ADJUSTMENT);
        cmd.uid = request.uid;
        cmd.symbol = request.currency;
        cmd.price = request.value;
        cmd.order_id = request.transaction;
        cmd.order_type =
            static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::ADJUSTMENT));
        break;
    }
    case wire::AdminAction::KILL:
        // Class first, then the cancel: an order sequenced between the two is refused by the class;
        // the other way round it would rest.
        if (request.value <= 0) {
            break;
        }
        command(OrderCommandType::SET_ACCOUNT_CLASS).uid = request.uid;
        out.back().size = request.value;
        command(OrderCommandType::CANCEL_ACCOUNT_ORDERS).uid = request.uid;
        break;
    case wire::AdminAction::CANCEL_ACCOUNT_ORDERS:
        command(OrderCommandType::CANCEL_ACCOUNT_ORDERS).uid = request.uid;
        break;
    case wire::AdminAction::SET_MARK_PRICE:
    case wire::AdminAction::SETTLE_SYMBOL: {
        OrderCommand& cmd = command(request.action == wire::AdminAction::SET_MARK_PRICE
                                        ? OrderCommandType::SET_MARK_PRICE
                                        : OrderCommandType::SETTLE_SYMBOL);
        cmd.symbol = request.symbol;
        cmd.price = request.value;
        break;
    }
    case wire::AdminAction::FUNDING: {
        OrderCommand& cmd = command(OrderCommandType::FUNDING);
        cmd.symbol = request.symbol;
        cmd.price = request.value;
        cmd.order_id = request.transaction;
        break;
    }
    case wire::AdminAction::PAY_INSURANCE: {
        if (request.transaction <= 0) {
            break; // as an adjustment, its number makes it apply once
        }
        OrderCommand& cmd = command(OrderCommandType::BALANCE_ADJUSTMENT);
        cmd.symbol = request.currency;
        cmd.price = request.value;
        cmd.order_id = request.transaction;
        cmd.order_type =
            static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::INSURANCE));
        break;
    }
    case wire::AdminAction::LIQUIDATE: {
        OrderCommand& cmd = command(OrderCommandType::LIQUIDATE);
        cmd.uid = request.uid;
        cmd.symbol = request.symbol;
        cmd.price = request.value;
        break;
    }
    case wire::AdminAction::DELEVERAGE: {
        OrderCommand& cmd = command(OrderCommandType::DELEVERAGE);
        cmd.uid = request.uid;
        cmd.symbol = request.symbol;
        cmd.order_id = request.value;
        break;
    }
    // A withdrawal's id makes each step apply once, as an adjustment's transaction does.
    case wire::AdminAction::WITHDRAW_HOLD: {
        if (request.transaction <= 0 || request.value <= 0) {
            break;
        }
        OrderCommand& cmd = command(OrderCommandType::WITHDRAW_HOLD);
        cmd.uid = request.uid;
        cmd.symbol = request.currency;
        cmd.price = request.value;
        cmd.order_id = request.transaction;
        break;
    }
    case wire::AdminAction::WITHDRAW_SETTLE:
    case wire::AdminAction::WITHDRAW_CANCEL: {
        if (request.transaction <= 0) {
            break;
        }
        OrderCommand& cmd = command(request.action == wire::AdminAction::WITHDRAW_SETTLE
                                        ? OrderCommandType::WITHDRAW_SETTLE
                                        : OrderCommandType::WITHDRAW_CANCEL);
        cmd.uid = request.uid;
        cmd.order_id = request.transaction;
        break;
    }
    case wire::AdminAction::SNAPSHOT:
    case wire::AdminAction::SET:
    case wire::AdminAction::BALANCE:
    case wire::AdminAction::SESSIONS:
    case wire::AdminAction::KICK:
    case wire::AdminAction::RELOAD_SESSIONS:
    case wire::AdminAction::PROBE:
    case wire::AdminAction::SWITCHOVER:
    case wire::AdminAction::AWAIT_RESULT:
        break;
    case wire::AdminAction::RELOAD_REFERENCE:
    case wire::AdminAction::HALT_ALL:
    case wire::AdminAction::RESUME_ALL:
        break; // the node's: their commands depend on what it holds
    case wire::AdminAction::AUCTION_START:
        status(core::SymbolStatus::AUCTION);
        break;
    case wire::AdminAction::UNCROSS: {
        if (request.value != 0 && request.value != 1) {
            break;
        }
        OrderCommand& cmd = command(OrderCommandType::UNCROSS);
        cmd.symbol = request.symbol;
        cmd.size = core::to_code(request.value == 0 ? core::SymbolStatus::TRADING
                                                    : core::SymbolStatus::AUCTION);
        break;
    }
    case wire::AdminAction::VOLATILITY_HALT: {
        constexpr std::int64_t kMaxSeconds = 86'400;
        if (request.value < 0 || request.value > 10'000 || request.transaction < 0
            || request.transaction > kMaxSeconds || request.uid < 0 || request.uid > kMaxSeconds) {
            break;
        }
        OrderCommand& cmd = command(OrderCommandType::SET_VOLATILITY_HALT);
        cmd.symbol = request.symbol;
        cmd.price = request.value;
        cmd.size = request.transaction * 1'000'000'000;
        cmd.order_id = request.uid * 1'000'000'000;
        break;
    }
    case wire::AdminAction::DELIST_SYMBOL:
        // Halted for good first, so that nothing new rests while the orders go.
        status(core::SymbolStatus::DELISTED);
        command(OrderCommandType::CANCEL_SYMBOL_ORDERS).symbol = request.symbol;
        break;
    }
    return out;
}

std::string AdminServer::totals_text(const core::TotalCurrencyBalanceReport& report) {
    std::string out;
    const auto part = [](const std::map<std::int32_t, std::int64_t>& parts, std::int32_t currency) {
        const auto found = parts.find(currency);
        return std::to_string(found == parts.end() ? 0 : found->second);
    };
    for (const std::int32_t currency : report.currencies()) {
        out += "currency " + std::to_string(currency) + ": accounts "
               + part(report.account_balances, currency) + " orders "
               + part(report.orders_balances, currency) + " positions "
               + part(report.positions_value, currency) + " fees " + part(report.fees, currency)
               + " adjustments " + part(report.adjustments, currency) + " suspends "
               + part(report.suspends, currency) + " insurance " + part(report.insurance, currency)
               + " withdrawals held " + part(report.withdrawal_holds, currency) + " imbalance "
               + std::to_string(report.imbalance(currency)) + "\n";
    }
    out += report.identity_holds() ? "the sums hold\n" : "THE SUMS DO NOT HOLD\n";
    return out;
}

std::string AdminServer::account_text(const core::SingleUserReport& report) {
    std::string out = "account " + std::to_string(report.uid) + " "
                      + std::string{core::name(report.status)} + "\n";
    for (const auto& [currency, amount] : report.balances) {
        out += "balance " + std::to_string(currency) + ": " + std::to_string(amount) + "\n";
    }
    for (const core::SymbolPositionRecord& position : report.positions) {
        out += "position " + std::to_string(position.symbol) + ": "
               + std::string{core::name(position.direction)} + " "
               + std::to_string(position.open_volume) + " open price sum "
               + std::to_string(position.open_price_sum) + " profit "
               + std::to_string(position.profit) + "\n";
    }
    for (const core::PendingWithdrawal& hold : report.withdrawals) {
        out += "withdrawal " + std::to_string(hold.id) + ": held " + std::to_string(hold.amount)
               + " of " + std::to_string(hold.currency) + "\n";
    }
    for (const auto& [symbol, orders] : report.orders) {
        for (const core::Order& order : orders) {
            out += "order " + std::to_string(symbol) + " " + std::to_string(order.order_id) + ": "
                   + std::string{core::name(order.action)} + " " + std::to_string(order.size)
                   + " at " + std::to_string(order.price) + " filled "
                   + std::to_string(order.filled) + "\n";
        }
    }
    fit_lines(out, kMostAnswer);
    return out;
}

std::pair<std::int32_t, std::string> AdminServer::balance(std::int64_t uid) {
    if (uid == 0) {
        const std::optional<core::TotalCurrencyBalanceReport> report =
            core_->total_balance_report();
        if (!report.has_value()) {
            return {kNotServing, "the core did not answer"};
        }
        return {kSuccess, totals_text(*report)};
    }
    const std::optional<core::SingleUserReport> report = core_->single_user_report(uid);
    if (!report.has_value()) {
        return {kNotServing, "the core did not answer"};
    }
    if (!report->found) {
        return {static_cast<std::int32_t>(CommandResultCode::USER_MGMT_USER_NOT_FOUND),
                "no account " + std::to_string(uid)};
    }
    return {kSuccess, account_text(*report)};
}

bool AdminServer::start(std::string& error) {
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    if (path_.size() >= sizeof(address.sun_path)) {
        error = "admin socket: the path is too long for a Unix socket: " + path_;
        return false;
    }
    std::memcpy(address.sun_path, path_.c_str(), path_.size() + 1);
    listen_fd_ = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listen_fd_ < 0) {
        error = std::string{"admin socket: "} + std::strerror(errno);
        return false;
    }
    std::optional<gid_t> gid;
    if (!socket_group_.empty()) {
        gid = group_id(socket_group_);
        if (!gid.has_value()) {
            error = "admin socket: admin.socket_group: no group " + socket_group_;
            ::close(listen_fd_);
            listen_fd_ = -1;
            return false;
        }
    }
    ::unlink(path_.c_str());
    // Made 0600 from the start: nobody else may connect between bind and chmod.
    const mode_t was = ::umask(0177);
    const int bound =
        ::bind(listen_fd_, reinterpret_cast<const sockaddr*>(&address), sizeof(address));
    ::umask(was);
    if (bound == 0 && gid.has_value()) {
        // Group and mode before `listen`: a socket that does not listen refuses connects.
        if (::chown(path_.c_str(), static_cast<uid_t>(-1), *gid) != 0
            || ::chmod(path_.c_str(), 0660) != 0) {
            error = "admin socket: cannot give " + path_ + " to group " + socket_group_
                    + " (admin.socket_group; the node must be a member): " + std::strerror(errno);
            ::close(listen_fd_);
            listen_fd_ = -1;
            ::unlink(path_.c_str());
            return false;
        }
        // Its members reach the socket only through a folder they may search.
        struct stat folder{};
        const std::string parent = std::filesystem::path{path_}.parent_path().string();
        if (::stat(parent.empty() ? "." : parent.c_str(), &folder) == 0
            && (folder.st_mode & S_IXOTH) == 0
            && (folder.st_gid != *gid || (folder.st_mode & S_IXGRP) == 0)) {
            log_->event("admin_socket_unreachable",
                        {{"socket", path_},
                         {"group", socket_group_},
                         {"why", "the group may not search the socket's folder; chmod g+x it "
                                 "and give it to the group"}});
        }
    }
    if (bound != 0 || ::listen(listen_fd_, 4) != 0) {
        error = "admin socket: cannot listen on " + path_ + ": " + std::strerror(errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }
    running_.store(true);
    thread_ = std::thread{[this] { run(); }};
    return true;
}

void AdminServer::stop() {
    {
        // Under the lock, so that a wait for an answer cannot miss it.
        const std::lock_guard lock{mutex_};
        running_.store(false);
    }
    answered_.notify_all();
    if (thread_.joinable()) {
        thread_.join();
    }
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
        ::unlink(path_.c_str());
    }
}

void AdminServer::on_result(const OrderCommand& cmd) {
    {
        const std::lock_guard lock{mutex_};
        results_[cmd.user_cookie] = static_cast<std::int32_t>(cmd.result_code);
        // Results nobody came back for: the oldest go first, which have the highest cookies.
        while (results_.size() > kMostResultsHeld) {
            results_.erase(std::prev(results_.end()));
        }
    }
    answered_.notify_all();
}

std::int64_t AdminServer::submit(OrderCommand& cmd) {
    cmd.user_cookie = next_cookie();
    stamp(cmd);
    return core_->submit_service(cmd);
}

void AdminServer::stamp(OrderCommand& cmd) const noexcept {
    if (operator_ != 0) {
        core::set_command_operator(cmd, operator_);
    }
}

std::vector<std::int32_t> AdminServer::run_commands(const std::vector<OrderCommand>& commands,
                                                    std::optional<Unanswered>* unanswered) {
    std::vector<std::int32_t> results;
    std::int32_t transfer = 0;
    for (OrderCommand cmd : commands) {
        bool applies = true;
        if (cmd.command == OrderCommandType::BINARY_DATA_COMMAND) {
            if (transfer == 0) {
                transfer = next_cookie();
            }
            cmd.user_cookie = transfer;
            applies = cmd.symbol == -1;
            if (applies) {
                transfer = 0; // the last frame
            }
        } else {
            cmd.user_cookie = next_cookie();
        }
        stamp(cmd);
        if (unanswered == nullptr) {
            const std::int32_t result = submit_and_wait(cmd);
            results.push_back(result);
            if (result != kSuccess && result != kAccepted) {
                break;
            }
            continue;
        }
        const std::int64_t sequence = core_->submit_service(cmd);
        if (sequence < 0) {
            results.push_back(kNotServing);
            break;
        }
        const std::optional<std::int32_t> answered =
            await_until(cmd.user_cookie, std::chrono::steady_clock::now() + kAnswerWait);
        if (!answered.has_value()) {
            // Sequenced but unanswered: it may still apply, so it is not refused.
            Unanswered gone{.index = results.size(), .sequence = sequence, .applies = applies};
            if (applies && running_.load()) {
                keep_ticket(cmd.user_cookie);
                gone.ticket = cmd.user_cookie;
            }
            *unanswered = gone;
            results.push_back(kAccepted);
            break;
        }
        results.push_back(*answered);
        if (*answered != kSuccess && *answered != kAccepted) {
            break;
        }
    }
    return results;
}

std::int32_t AdminServer::submit_and_wait(const OrderCommand& cmd) {
    if (core_->submit_service(cmd) < 0) {
        return kNotServing;
    }
    return await(cmd.user_cookie, kAnswerWait);
}

std::int32_t AdminServer::await(std::int32_t cookie, std::chrono::milliseconds wait) {
    std::unique_lock lock{mutex_};
    if (!answered_.wait_for(lock, wait,
                            [&] { return results_.contains(cookie) || !running_.load(); })) {
        return kNotServing;
    }
    const auto found = results_.find(cookie);
    if (found == results_.end()) {
        return kNotServing;
    }
    const std::int32_t result = found->second;
    results_.erase(found);
    return result;
}

std::pair<std::int32_t, std::string> AdminServer::submit_only(const wire::AdminRequest& request) {
    std::vector<OrderCommand> commands = commands_of(request, wall_ns());
    if (commands.size() != 1) {
        return {kField, "a field is out of its range for " + std::string{name_of(request.action)}};
    }
    OrderCommand& cmd = commands.front();
    const std::int64_t sequence = submit(cmd);
    if (sequence < 0) {
        return {kNotServing, "the core did not take it"};
    }
    keep_ticket(cmd.user_cookie);
    // The ticket outlives no restart; the transaction number makes a retry safe.
    return {kAccepted, "sequence " + std::to_string(sequence) + " ticket "
                           + std::to_string(cmd.user_cookie) + "\n"};
}

std::pair<std::int32_t, std::string> AdminServer::await_ticket(const wire::AdminRequest& request) {
    const auto ticket = static_cast<std::int32_t>(request.value);
    if (request.value >= 0 || request.value < INT32_MIN || !tickets_.contains(ticket)) {
        return {kField, "no such ticket"};
    }
    const std::int64_t wait_ms = std::clamp<std::int64_t>(request.transaction, 0, 10'000);
    std::int32_t result = kAccepted;
    {
        std::unique_lock lock{mutex_};
        answered_.wait_for(lock, std::chrono::milliseconds{wait_ms},
                           [&] { return results_.contains(ticket) || !running_.load(); });
        if (const auto found = results_.find(ticket); found != results_.end()) {
            result = found->second;
            results_.erase(found);
        }
    }
    if (result == kAccepted) {
        return {kAccepted, "not answered yet\n"};
    }
    tickets_.erase(ticket);
    return {result, std::string{wire::result_name(result)} + "\n"};
}

std::pair<std::int32_t, std::string> AdminServer::handle(const wire::AdminRequest& request,
                                                         std::string_view text) {
    if (request.action == wire::AdminAction::SNAPSHOT) {
        return snapshot_ ? snapshot_() : std::pair{kNotServing, std::string{"no snapshots here"}};
    }
    if (const auto found = actions_.find(request.action); found != actions_.end()) {
        return found->second(request, text);
    }
    if (request.action == wire::AdminAction::SET || request.action == wire::AdminAction::SESSIONS
        || request.action == wire::AdminAction::KICK
        || request.action == wire::AdminAction::RELOAD_SESSIONS
        || request.action == wire::AdminAction::PROBE
        || request.action == wire::AdminAction::SWITCHOVER
        || request.action == wire::AdminAction::RELOAD_REFERENCE
        || request.action == wire::AdminAction::HALT_ALL
        || request.action == wire::AdminAction::RESUME_ALL) {
        return {kNotServing, std::string{name_of(request.action)} + ": not on this node"};
    }
    if (request.action == wire::AdminAction::BALANCE) {
        return balance(request.uid);
    }
    if (request.action == wire::AdminAction::ADJUST_BALANCE
        || request.action == wire::AdminAction::ADJUST_BALANCE_NOWAIT) {
        const std::int64_t limit = adjust_limit_.load();
        if (limit > 0 && (request.value > limit || request.value < -limit)) {
            return {static_cast<std::int32_t>(wire::GatewayResult::NOT_PERMITTED),
                    "adjust-balance: " + std::to_string(request.value)
                        + " is more than admin.adjust_limit, " + std::to_string(limit)
                        + ", either way"};
        }
    }
    if (request.action == wire::AdminAction::ADJUST_BALANCE_NOWAIT) {
        return submit_only(request);
    }
    if (request.action == wire::AdminAction::AWAIT_RESULT) {
        return await_ticket(request);
    }
    std::vector<OrderCommand> commands = commands_of(request, wall_ns());
    if (commands.empty()) {
        return {kField, "a field is out of its range for " + std::string{name_of(request.action)}};
    }
    // Every command goes in at once: the sequence keeps their order, as waiting for each did.
    std::vector<std::int64_t> sequences;
    for (OrderCommand& cmd : commands) {
        const std::int64_t sequence = submit(cmd);
        if (sequence < 0) {
            break;
        }
        sequences.push_back(sequence);
    }
    const auto deadline = std::chrono::steady_clock::now() + kAnswerWait;
    std::string said;
    std::int32_t result = kSuccess;
    for (std::size_t i = 0; i < commands.size(); ++i) {
        const OrderCommand& cmd = commands[i];
        const std::string command{core::name(cmd.command)};
        std::int32_t one = kNotServing;
        if (i >= sequences.size()) {
            said += command + ": not sent, the core did not take it\n";
        } else if (const std::optional<std::int32_t> answered =
                       await_until(cmd.user_cookie, deadline)) {
            one = *answered;
            said += command + ": " + std::string{wire::result_name(one)} + "\n";
        } else {
            one = kAccepted;
            const std::string at = "sequence " + std::to_string(sequences[i]);
            if (running_.load()) {
                keep_ticket(cmd.user_cookie);
                said += command + ": ACCEPTED, not answered within "
                        + std::to_string(kAnswerWait.count()) + " s: " + at + " ticket "
                        + std::to_string(cmd.user_cookie) + "\n";
            } else {
                said +=
                    command + ": ACCEPTED, the node is stopping before its answer: " + at + "\n";
            }
        }
        if (one != kSuccess && result == kSuccess) {
            result = one;
        }
    }
    return {result, said};
}

void AdminServer::keep_ticket(std::int32_t cookie) {
    tickets_.insert(cookie);
    while (tickets_.size() > kMostResultsHeld) {
        tickets_.erase(std::prev(tickets_.end())); // cookies count down: the oldest is the largest
    }
}

std::optional<std::int32_t> AdminServer::await_until(
    std::int32_t cookie,
    std::chrono::steady_clock::time_point deadline) {
    std::unique_lock lock{mutex_};
    answered_.wait_until(lock, deadline,
                         [&] { return results_.contains(cookie) || !running_.load(); });
    const auto found = results_.find(cookie);
    if (found == results_.end()) {
        return std::nullopt;
    }
    const std::int32_t result = found->second;
    results_.erase(found);
    return result;
}

void AdminServer::run() {
    std::vector<pollfd> polled;
    while (running_.load()) {
        drop_overdue_clients();
        polled.clear();
        polled.push_back(pollfd{.fd = listen_fd_, .events = POLLIN, .revents = 0});
        for (const auto& [fd, unused] : clients_) {
            polled.push_back(pollfd{.fd = fd, .events = POLLIN, .revents = 0});
        }
        if (::poll(polled.data(), polled.size(), 100) <= 0) {
            continue;
        }
        if ((polled[0].revents & POLLIN) != 0) {
            accept_client();
        }
        for (std::size_t i = 1; i < polled.size(); ++i) {
            if (polled[i].revents == 0) {
                continue;
            }
            const int fd = polled[i].fd;
            const auto at = clients_.find(fd);
            if (at == clients_.end()) {
                continue;
            }
            Client& client = at->second;
            std::vector<std::byte>& in = client.in;
            std::array<std::byte, 4'096> chunk{};
            const ssize_t got = ::recv(fd, chunk.data(), chunk.size(), 0);
            if (got <= 0) {
                ::close(fd);
                clients_.erase(at);
                continue;
            }
            in.insert(in.end(), chunk.begin(), chunk.begin() + got);
            bool closing = false;
            while (!closing) {
                const wire::Next next = wire::next_frame(in);
                if (next.kind == wire::Next::Kind::MORE) {
                    break;
                }
                const auto frame = std::span<const std::byte>{in}.first(
                    next.kind == wire::Next::Kind::FRAME ? next.length : 0);
                const auto request = wire::as_with_text<wire::AdminRequest>(frame);
                std::pair<std::int32_t, std::string> answer;
                std::uint64_t number = 0;
                if (next.kind != wire::Next::Kind::FRAME || !request) {
                    answer = {static_cast<std::int32_t>(wire::GatewayResult::MALFORMED),
                              "not a request"};
                    closing = true;
                } else {
                    number = request->head.request;
                    if (std::optional<std::pair<std::int32_t, std::string>> refused =
                            admit(client, request->head)) {
                        answer = std::move(*refused);
                        // Not an operator: nothing it sends will be taken.
                        closing = !client.who.has_value();
                    } else {
                        answer = handle(request->head, request->text);
                        count(request->head, answer.first);
                    }
                    log(client, request->head, request->text, answer.first);
                }
                fit_lines(answer.second, kMostAnswer);
                if (!send_answer(fd, number, answer.first, answer.second)) {
                    log_->event(
                        "admin_client_dropped",
                        {{"why", running_.load() ? "it closed, or did not take its answer within "
                                                   "admin.client_timeout_ms"
                                                 : "the node is stopping"},
                         {"peer_uid", client.uid},
                         {"peer_pid", static_cast<std::int64_t>(client.pid)}});
                    closing = true;
                }
                client.since = std::chrono::steady_clock::now();
                if (!closing) {
                    in.erase(in.begin(), in.begin() + next.length);
                }
            }
            if (closing) {
                ::close(fd);
                clients_.erase(fd);
            }
        }
    }
    for (const auto& [fd, unused] : clients_) {
        ::close(fd);
    }
    clients_.clear();
}

void AdminServer::accept_client() {
    const int fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC);
    if (fd < 0) {
        return;
    }
    // The kernel's word on who connected, which a request's own fields cannot be.
    Client client;
    client.since = std::chrono::steady_clock::now();
    ucred peer{};
    socklen_t length = sizeof(peer);
    if (::getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &length) == 0) {
        client.pid = peer.pid;
        client.uid = static_cast<std::int64_t>(peer.uid);
    }
    if (clients_.size() >= kMostClients) {
        // Each is answered in turn by one thread: more would only wait.
        log_->event("admin_connection_refused",
                    {{"why", "the channel holds its most connections already"},
                     {"connections", static_cast<std::int64_t>(clients_.size())},
                     {"peer_uid", client.uid},
                     {"peer_pid", static_cast<std::int64_t>(client.pid)}});
        ::close(fd);
        return;
    }
    if (operators_.has_value()) {
        if (const auto found = operators_->find(client.uid); found != operators_->end()) {
            client.who = found->second;
        } else {
            log_->event(
                "admin_not_operator",
                {{"peer_uid", client.uid}, {"peer_pid", static_cast<std::int64_t>(client.pid)}});
        }
    }
    clients_[fd] = std::move(client);
}

void AdminServer::drop_overdue_clients() {
    const auto now = std::chrono::steady_clock::now();
    const std::chrono::milliseconds bound{client_timeout_ms_.load()};
    for (auto at = clients_.begin(); at != clients_.end();) {
        if (now - at->second.since <= bound) {
            ++at;
            continue;
        }
        log_->event("admin_client_dropped",
                    {{"why", "no whole request within admin.client_timeout_ms"},
                     {"peer_uid", at->second.uid},
                     {"peer_pid", static_cast<std::int64_t>(at->second.pid)}});
        ::close(at->first);
        at = clients_.erase(at);
    }
}

bool AdminServer::send_answer(int fd,
                              std::uint64_t request,
                              std::int32_t result,
                              std::string_view text) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds{client_timeout_ms_.load()};
    std::size_t at = 0;
    do {
        std::size_t take = std::min(text.size() - at, wire::kMaxAdminText);
        if (at + take < text.size()) {
            const std::size_t line = text.rfind('\n', at + take - 1);
            if (line != std::string_view::npos && line >= at) {
                take = line + 1 - at;
            }
        }
        const bool more = at + take < text.size();
        std::vector<std::byte> out(sizeof(wire::Header) + sizeof(wire::AdminResult) + take);
        wire::put_with_text(out.data(),
                            wire::AdminResult{.request = request,
                                              .result = result,
                                              .flags = more ? wire::kAdminMore : wire::kAdminLast},
                            text.substr(at, take));
        if (!send_all(fd, out, deadline)) {
            return false;
        }
        at += take;
    } while (at < text.size());
    return true;
}

bool AdminServer::send_all(int fd,
                           std::span<const std::byte> bytes,
                           std::chrono::steady_clock::time_point deadline) const {
    std::size_t sent = 0;
    while (sent < bytes.size()) {
        const ssize_t n =
            ::send(fd, bytes.data() + sent, bytes.size() - sent, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n > 0) {
            sent += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0 && errno != EAGAIN) { // EWOULDBLOCK is EAGAIN on Linux
            return false;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline || !running_.load()) {
            return false;
        }
        const std::int64_t left =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
        pollfd room{.fd = fd, .events = POLLOUT, .revents = 0};
        static_cast<void>(
            ::poll(&room, 1, static_cast<int>(std::clamp<std::int64_t>(left, 1, 100))));
    }
    return true;
}

std::optional<std::pair<std::int32_t, std::string>> AdminServer::admit(
    const Client& client,
    const wire::AdminRequest& request) {
    operator_ = 0;
    if (!operators_.has_value()) {
        operator_ = request.operator_id;
        return std::nullopt;
    }
    if (!client.who.has_value()) {
        return std::pair{kNotPermitted, "not an operator: uid " + std::to_string(client.uid)
                                            + " is not in admin.operators"};
    }
    if (request.operator_id != 0 && request.operator_id != client.who->id) {
        return std::pair{kNotPermitted, "not an operator: operator_id "
                                            + std::to_string(request.operator_id) + " is not uid "
                                            + std::to_string(client.uid) + "'s, which is "
                                            + std::to_string(client.who->id)};
    }
    operator_ = client.who->id;
    return std::nullopt;
}

void AdminServer::count(const wire::AdminRequest& request, std::int32_t result) noexcept {
    if (result != kSuccess && result != kAccepted) {
        return;
    }
    if (const std::optional<std::size_t> index = money_index(request.action)) {
        money_[*index].fetch_add(1, std::memory_order_relaxed);
    }
}

std::string AdminServer::metrics_text() const {
    std::string out =
        "# HELP oeme_admin_money_actions_total Money-moving admin requests taken (SUCCESS or "
        "ACCEPTED), by action.\n"
        "# TYPE oeme_admin_money_actions_total counter\n";
    for (std::size_t i = 0; i < kMoneyActions.size(); ++i) {
        out += "oeme_admin_money_actions_total{action=\"" + std::string{kMoneyActions[i]} + "\"} "
               + std::to_string(money_[i].load(std::memory_order_relaxed)) + '\n';
    }
    return out;
}

void AdminServer::log(const Client& client,
                      const wire::AdminRequest& request,
                      std::string_view text,
                      std::int32_t result) {
    // Every field, whatever the action reads: the line is the record of who did what.
    const std::string_view name =
        client.who.has_value() ? std::string_view{client.who->name} : std::string_view{};
    log_->event("admin", {{"action", name_of(request.action)},
                          {"result", wire::result_name(result)},
                          {"operator", static_cast<std::int64_t>(operator_)},
                          {"operator_asked", static_cast<std::int64_t>(request.operator_id)},
                          {"operator_name", name},
                          {"peer_uid", client.uid},
                          {"peer_pid", static_cast<std::int64_t>(client.pid)},
                          {"request", static_cast<std::int64_t>(request.request)},
                          {"symbol", static_cast<std::int64_t>(request.symbol)},
                          {"uid", request.uid},
                          {"currency", static_cast<std::int64_t>(request.currency)},
                          {"value", request.value},
                          {"transaction", request.transaction},
                          {"text", text}});
}

} // namespace oeme::app
