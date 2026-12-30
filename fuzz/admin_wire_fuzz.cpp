// SPDX-License-Identifier: Apache-2.0

#include "wire_fuzz_support.hpp"

#include "oeme/app/live_settings.hpp"
#include "oeme/config/node_config.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/wire/admin.hpp"
#include "oeme/wire/frame.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace {

using namespace oeme::wire;
using oeme::fuzz::broken;
using oeme::fuzz::Input;

constexpr const char* kTarget = "admin_wire_fuzz";

template <class M>
void round_trip(std::span<const std::byte> frame) {
    const auto decoded = as_with_text<M>(frame);
    if (!decoded.has_value()) {
        return;
    }
    if (decoded->text.size() != decoded->head.text_length) {
        broken(kTarget, "a frame's text is not as long as its head says");
    }
    std::vector<std::byte> again(sizeof(Header) + sizeof(M) + decoded->text.size());
    const std::size_t wrote = put_with_text(again.data(), decoded->head, decoded->text);
    if (wrote != frame.size() || !oeme::fuzz::same_but_flags(again, frame)) {
        broken(kTarget, "a frame that decoded does not encode back to its bytes");
    }
}

void setting(std::string_view text) {
    constexpr auto kSuccess = static_cast<std::int32_t>(oeme::core::CommandResultCode::SUCCESS);
    oeme::config::NodeConfig live{};
    const oeme::app::SettingChange first = oeme::app::change_setting(live, text);
    if (first.path.empty()) {
        return;
    }
    if (first.result != kSuccess) {
        broken(kTarget, "a setting reported changed with a result that is not success");
    }
    if (oeme::app::change_setting(live, text).result != kSuccess) {
        broken(kTarget, "a setting the node took once it refuses the second time");
    }
}

void check_frame(std::span<const std::byte> frame) {
    round_trip<AdminRequest>(frame);
    round_trip<AdminResult>(frame);
    if (const auto request = as_with_text<AdminRequest>(frame);
        request.has_value() && request->head.action == AdminAction::SET) {
        setting(request->text);
    }
}

void stream(std::span<const std::byte> body) {
    Input cuts{body};
    oeme::fuzz::same_in_pieces(kTarget, body, cuts);
    for (const std::vector<std::byte>& frame : oeme::fuzz::frames_of(body).frames) {
        check_frame(frame);
    }
}

void built(std::span<const std::byte> body) {
    Input in{body};
    AdminRequest head{};
    head.request = in.take(8);
    head.action = static_cast<AdminAction>(in.take(1) % 32);
    head.symbol = static_cast<std::int32_t>(in.take(4));
    head.uid = static_cast<std::int64_t>(in.take(8));
    head.value = static_cast<std::int64_t>(in.take(8));
    const std::span<const std::byte> rest = in.bytes(std::min(in.left(), kMaxAdminText));
    const std::string_view text{reinterpret_cast<const char*>(rest.data()), rest.size()};
    std::vector<std::byte> frame(sizeof(Header) + sizeof(AdminRequest) + text.size());
    static_cast<void>(put_with_text(frame.data(), head, text));
    const auto decoded = as_with_text<AdminRequest>(frame);
    if (!decoded.has_value() || decoded->text != text || decoded->head.request != head.request
        || decoded->head.action != head.action || decoded->head.uid != head.uid) {
        broken(kTarget, "a request built well-formed did not decode as built");
    }
    check_frame(frame);
    setting(text);
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0) {
        return 0;
    }
    const std::span<const std::byte> body{reinterpret_cast<const std::byte*>(data) + 1, size - 1};
    if (data[0] % 2 == 0) {
        stream(body);
    } else {
        built(body);
    }
    return 0;
}
