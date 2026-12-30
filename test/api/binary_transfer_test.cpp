// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/binary_transfer.hpp"

#include "oeme/core/common/compression.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::core {
namespace {

std::vector<std::byte> bytes_of(std::string_view text) {
    std::vector<std::byte> out;
    out.reserve(text.size());
    for (const char c : text) {
        out.push_back(static_cast<std::byte>(c));
    }
    return out;
}

std::vector<std::byte> incompressible(std::size_t size, std::uint64_t seed) {
    std::mt19937_64 rng{seed};
    std::vector<std::byte> out;
    out.reserve(size);
    while (out.size() < size) {
        const std::uint64_t word = rng();
        for (int i = 0; i < 8 && out.size() < size; ++i) {
            out.push_back(static_cast<std::byte>((word >> (i * 8)) & 0xFFU));
        }
    }
    return out;
}

TEST(Bytes, RoundTripsEveryWidth) {
    BytesWriter writer;
    writer.write_i8(-1);
    writer.write_i32(-2'000'000'000);
    writer.write_i64(-9'000'000'000'000'000'000LL);

    BytesReader reader{writer.bytes()};
    EXPECT_EQ(reader.read_i8(), -1);
    EXPECT_EQ(reader.read_i32(), -2'000'000'000);
    EXPECT_EQ(reader.read_i64(), -9'000'000'000'000'000'000LL);
    EXPECT_TRUE(reader.exhausted());
}

TEST(Bytes, IsBigEndian) {
    BytesWriter writer;
    writer.write_i32(0x01020304);
    ASSERT_EQ(writer.size(), 4U);
    EXPECT_EQ(writer.bytes()[0], std::byte{0x01}) << "most significant byte first";
    EXPECT_EQ(writer.bytes()[3], std::byte{0x04});
}

TEST(Bytes, ShortReadsReturnNothingRatherThanGarbage) {
    BytesWriter writer;
    writer.write_i8(7);

    BytesReader reader{writer.bytes()};
    EXPECT_FALSE(reader.read_i32().has_value());
    EXPECT_FALSE(reader.read_i64().has_value());
    EXPECT_EQ(reader.read_i8(), 7) << "and the position did not move";
}

TEST(BinaryTransfer, PacksAndUnpacksAPayload) {
    const std::vector<std::byte> payload = bytes_of("ADD_SYMBOLS payload");

    const std::vector<std::int64_t> words = pack_payload(payload);
    EXPECT_EQ(words.size() % kWordsPerFrame, 0U) << "padded to a whole number of frames";

    const auto restored = unpack_payload(words);
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(*restored, payload);
}

TEST(BinaryTransfer, TheLengthLivesInTheHighHalfOfTheFirstWord) {
    const std::vector<std::byte> payload = bytes_of("0123456789");
    const std::vector<std::int64_t> words = pack_payload(payload);

    ASSERT_FALSE(words.empty());
    EXPECT_EQ(expected_bytes(words[0]), 10);
}

TEST(BinaryTransfer, AnEmptyPayloadRoundTrips) {
    const std::vector<std::int64_t> words = pack_payload({});
    EXPECT_EQ(words.size(), kWordsPerFrame) << "still one whole frame";
    EXPECT_EQ(expected_bytes(words[0]), 0);

    const auto restored = unpack_payload(words);
    ASSERT_TRUE(restored.has_value());
    EXPECT_TRUE(restored->empty());
}

TEST(BinaryTransfer, PaddingDoesNotLeakIntoThePayload) {
    const std::vector<std::byte> payload = bytes_of("x");
    const auto restored = unpack_payload(pack_payload(payload));
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(restored->size(), 1U);
}

TEST(BinaryTransfer, PayloadsSpanningManyFramesSurvive) {
    std::vector<std::byte> payload;
    for (int i = 0; i < 500; ++i) {
        payload.push_back(static_cast<std::byte>(i & 0xFF));
    }

    const std::vector<std::int64_t> words = pack_payload(payload);
    EXPECT_GT(words.size(), 5 * kWordsPerFrame);

    const auto restored = unpack_payload(words);
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(*restored, payload);
}

TEST(BinaryTransfer, ATransferClaimingMoreThanItCarriesIsRefused) {
    std::vector<std::int64_t> words = pack_payload(bytes_of("short"));
    words[0] = (std::int64_t{1'000'000} << 32) | (words[0] & 0xFFFF'FFFF);

    EXPECT_FALSE(unpack_payload(words).has_value());
}

TEST(BinaryTransfer, NoWordsAtAllIsRefused) {
    EXPECT_FALSE(unpack_payload({}).has_value());
}

TEST(BinaryTransfer, SplitsIntoWholeFramesAndFlagsTheLast) {
    const std::vector<std::int64_t> words = pack_payload(bytes_of(std::string(200, 'a')));
    const std::vector<BinaryFrame> frames = split_into_frames(words);

    ASSERT_FALSE(frames.empty());
    EXPECT_EQ(frames.size(), words.size() / kWordsPerFrame);

    for (std::size_t i = 0; i + 1 < frames.size(); ++i) {
        EXPECT_FALSE(frames[i].last) << "frame " << i;
    }
    EXPECT_TRUE(frames.back().last);
}

TEST(BinaryTransfer, TheBodyIsActuallyCompressed) {
    const std::vector<std::byte> structured = bytes_of(std::string(2'000, 'z'));
    const std::vector<std::byte> random = incompressible(2'000, 0x51E);

    const std::size_t structured_frames = split_into_frames(pack_payload(structured)).size();
    const std::size_t random_frames = split_into_frames(pack_payload(random)).size();

    EXPECT_LT(structured_frames, random_frames)
        << structured_frames << " frames against " << random_frames;
    EXPECT_EQ(structured_frames, 1U) << "two thousand identical bytes should fit in one frame";

    EXPECT_EQ(*unpack_payload(pack_payload(structured)), structured);
    EXPECT_EQ(*unpack_payload(pack_payload(random)), random);
}

TEST(BinaryTransfer, TheBodyTakesTheHighCompressor) {
    std::mt19937_64 rng{0x7EA};
    std::string text;
    while (text.size() < 400'000) {
        text += "token" + std::to_string(rng() % 64) + " ";
    }
    const std::vector<std::byte> payload = bytes_of(text);
    const std::vector<std::int64_t> words = pack_payload(payload);

    const std::size_t high = compress_block(payload, CompressionLevel::HIGH).size();
    const std::size_t fast = compress_block(payload, CompressionLevel::FAST).size();

    constexpr std::size_t bytes_per_frame = kWordsPerFrame * 8;
    const std::size_t high_frames = (4 + high + bytes_per_frame - 1) / bytes_per_frame;
    const std::size_t fast_frames = (4 + fast + bytes_per_frame - 1) / bytes_per_frame;
    ASSERT_NE(high_frames, fast_frames)
        << "both levels pack into " << high_frames << " frames (" << high << " bytes against "
        << fast << "); use a payload where they differ";

    EXPECT_EQ(words.size() / kWordsPerFrame, high_frames)
        << "the body is not what the high compressor produces";
}

TEST(BinaryTransfer, TheLengthIsTheOriginalOneNotTheCompressedOne) {
    const std::vector<std::byte> payload = bytes_of(std::string(2'000, 'k'));
    const std::vector<std::int64_t> words = pack_payload(payload);

    EXPECT_EQ(expected_bytes(words[0]), 2'000);
}

TEST(BinaryTransfer, ATamperedBodyNeverComesBackAsTheOriginal) {
    const std::vector<std::byte> payload = incompressible(300, 0x7A3);
    const std::vector<std::int64_t> original = pack_payload(payload);
    ASSERT_TRUE(unpack_payload(original).has_value());

    const std::size_t body_words = payload.size() / 8 - 1;
    ASSERT_LT(body_words, original.size());

    for (std::size_t word = 1; word <= body_words; ++word) {
        std::vector<std::int64_t> tampered = original;
        tampered[word] ^= 0x0F0F'0F0F'0F0F'0F0FLL;

        const auto back = unpack_payload(tampered);
        if (back.has_value()) {
            EXPECT_NE(*back, payload) << "word " << word << " was altered and nothing changed";
        }
    }
}

TEST(BinaryTransfer, ABodyThatCannotYieldItsClaimedLengthIsRefused) {
    const std::vector<std::byte> payload = incompressible(300, 0x4C1);
    const std::vector<std::int64_t> original = pack_payload(payload);
    ASSERT_GT(original.size(), kWordsPerFrame);

    for (std::size_t keep : {original.size() / 2, original.size() / 4, kWordsPerFrame}) {
        const std::vector<std::int64_t> cut{original.begin(),
                                            original.begin() + static_cast<std::ptrdiff_t>(keep)};
        EXPECT_FALSE(unpack_payload(cut).has_value()) << "kept " << keep << " words";
    }
}

TEST(BinaryTransfer, TheTailBeyondTheBodyIsNotCovered) {
    const std::vector<std::byte> payload = bytes_of(std::string(30, 'a'));
    std::vector<std::int64_t> words = pack_payload(payload);
    ASSERT_EQ(words.size(), kWordsPerFrame) << "the payload should fit in one frame with room over";

    words.back() ^= 0x0F0F'0F0F'0F0F'0F0FLL;

    const auto back = unpack_payload(words);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(*back, payload);
}

TEST(BinaryTransfer, ALargePayloadSurvivesManyFrames) {
    const std::vector<std::byte> payload = incompressible(50'000, 0xB16);
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(payload));
    ASSERT_GT(frames.size(), 100U);

    BinaryTransferAssembler assembler;
    std::optional<std::vector<std::byte>> completed;
    for (const BinaryFrame& frame : frames) {
        completed = assembler.accept(11, frame.words, frame.last);
    }
    ASSERT_TRUE(completed.has_value());
    EXPECT_EQ(*completed, payload);
    EXPECT_EQ(assembler.in_flight(), 0U);
}

TEST(BinaryAssembler, ReturnsThePayloadOnlyOnTheLastFrame) {
    const std::vector<std::byte> payload = incompressible(150, 0x2E5);
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(payload));
    ASSERT_GT(frames.size(), 1U);

    BinaryTransferAssembler assembler;
    for (std::size_t i = 0; i + 1 < frames.size(); ++i) {
        EXPECT_FALSE(assembler.accept(7, frames[i].words, frames[i].last).has_value());
        EXPECT_EQ(assembler.in_flight(), 1U) << "part-way through";
    }

    const auto completed = assembler.accept(7, frames.back().words, true);
    ASSERT_TRUE(completed.has_value());
    EXPECT_EQ(*completed, payload);
    EXPECT_EQ(assembler.in_flight(), 0U) << "and the record is released";
}

TEST(BinaryAssembler, KeepsConcurrentTransfersApart) {
    const std::vector<std::byte> first = incompressible(100, 0xA11);
    const std::vector<std::byte> second = incompressible(100, 0xB22);

    const std::vector<BinaryFrame> a = split_into_frames(pack_payload(first));
    const std::vector<BinaryFrame> b = split_into_frames(pack_payload(second));
    ASSERT_EQ(a.size(), b.size());
    ASSERT_GT(a.size(), 1U);

    BinaryTransferAssembler assembler;
    std::optional<std::vector<std::byte>> done_a;
    std::optional<std::vector<std::byte>> done_b;

    for (std::size_t i = 0; i < a.size(); ++i) {
        const auto ra = assembler.accept(1, a[i].words, a[i].last);
        const auto rb = assembler.accept(2, b[i].words, b[i].last);
        if (ra.has_value()) {
            done_a = ra;
        }
        if (rb.has_value()) {
            done_b = rb;
        }
    }

    ASSERT_TRUE(done_a.has_value());
    ASSERT_TRUE(done_b.has_value());
    EXPECT_EQ(*done_a, first);
    EXPECT_EQ(*done_b, second);
    EXPECT_EQ(assembler.in_flight(), 0U);
}

TEST(BinaryAssembler, ASingleFrameTransferCompletesImmediately) {
    const std::vector<std::byte> payload = bytes_of("tiny");
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(payload));
    ASSERT_EQ(frames.size(), 1U);

    BinaryTransferAssembler assembler;
    const auto completed = assembler.accept(3, frames[0].words, true);
    ASSERT_TRUE(completed.has_value());
    EXPECT_EQ(*completed, payload);
}

TEST(BinaryAssembler, StateHashSeesTransfersInFlight) {
    const std::vector<BinaryFrame> frames =
        split_into_frames(pack_payload(incompressible(150, 0x9E9)));
    ASSERT_GT(frames.size(), 1U);

    BinaryTransferAssembler assembler;
    const StateHash empty = assembler.state_hash();

    EXPECT_FALSE(assembler.accept(9, frames[0].words, false).has_value());
    EXPECT_NE(assembler.state_hash(), empty) << "a transfer in flight is state";

    for (std::size_t i = 1; i < frames.size(); ++i) {
        static_cast<void>(assembler.accept(9, frames[i].words, frames[i].last));
    }
    EXPECT_EQ(assembler.state_hash(), empty) << "and it is gone once complete";
}

TEST(BinaryAssembler, ResetDropsEverythingInFlight) {
    const std::vector<BinaryFrame> frames =
        split_into_frames(pack_payload(bytes_of(std::string(150, 'w'))));
    BinaryTransferAssembler assembler;
    static_cast<void>(assembler.accept(4, frames[0].words, false));
    ASSERT_EQ(assembler.in_flight(), 1U);

    assembler.reset();
    EXPECT_EQ(assembler.in_flight(), 0U);
    EXPECT_EQ(assembler.state_hash(), BinaryTransferAssembler{}.state_hash());
}

TEST(BinaryAssembler, UnderOneTheFirstFrameOfAnotherTransferDropsTheUnfinishedOne) {
    const std::vector<std::byte> first = incompressible(150, 0xC31);
    const std::vector<std::byte> second = incompressible(150, 0xD42);
    const std::vector<BinaryFrame> a = split_into_frames(pack_payload(first));
    const std::vector<BinaryFrame> b = split_into_frames(pack_payload(second));
    ASSERT_GT(a.size(), 2U);
    ASSERT_GT(b.size(), 1U);

    BinaryTransferAssembler assembler{BinaryTransferAssembler::Transfers::ONE};
    EXPECT_FALSE(assembler.accept(1, a[0].words, false).has_value());
    EXPECT_FALSE(assembler.accept(1, a[1].words, false).has_value());
    EXPECT_EQ(assembler.in_flight(), 1U) << "a transfer's own frames go on";
    EXPECT_FALSE(assembler.accept(2, b[0].words, false).has_value());
    EXPECT_EQ(assembler.in_flight(), 1U) << "transfer 1 was not dropped";

    BinaryTransferAssembler alone{BinaryTransferAssembler::Transfers::ONE};
    static_cast<void>(alone.accept(2, b[0].words, false));
    EXPECT_EQ(assembler.state_hash(), alone.state_hash()) << "transfer 1 is still in the state";

    std::optional<std::vector<std::byte>> done;
    for (std::size_t i = 1; i < b.size(); ++i) {
        done = assembler.accept(2, b[i].words, b[i].last);
    }
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(*done, second);
    EXPECT_EQ(assembler.in_flight(), 0U);
    EXPECT_EQ(assembler.state_hash(), BinaryTransferAssembler{}.state_hash());

    EXPECT_FALSE(assembler.accept(1, a[2].words, false).has_value());
    BinaryTransferAssembler restarted{BinaryTransferAssembler::Transfers::ONE};
    static_cast<void>(restarted.accept(1, a[2].words, false));
    EXPECT_EQ(assembler.in_flight(), 1U);
    EXPECT_EQ(assembler.state_hash(), restarted.state_hash()) << "transfer 1 was kept after all";
}

TEST(BinaryAssembler, UnderManyInterleavedTransfersAreBothKept) {
    const std::vector<BinaryFrame> a = split_into_frames(pack_payload(incompressible(150, 0xE53)));
    const std::vector<BinaryFrame> b = split_into_frames(pack_payload(incompressible(150, 0xF64)));
    ASSERT_GT(a.size(), 1U);
    ASSERT_GT(b.size(), 1U);
    const auto held = [&](BinaryTransferAssembler assembler) {
        static_cast<void>(assembler.accept(1, a[0].words, false));
        static_cast<void>(assembler.accept(2, b[0].words, false));
        return assembler.in_flight();
    };
    EXPECT_EQ(held(BinaryTransferAssembler{}), 2U);
    EXPECT_EQ(held(BinaryTransferAssembler{BinaryTransferAssembler::Transfers::MANY}), 2U);
}

} // namespace
} // namespace oeme::core
