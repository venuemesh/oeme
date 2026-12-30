// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/sha256.hpp"

#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

namespace oeme::core {
namespace {

std::span<const std::byte> bytes(std::string_view text) {
    return std::as_bytes(std::span{text.data(), text.size()});
}

std::string hex(std::span<const std::byte> digest) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string out;
    for (const std::byte b : digest) {
        out += kDigits[std::to_integer<unsigned>(b) >> 4];
        out += kDigits[std::to_integer<unsigned>(b) & 0xFU];
    }
    return out;
}

// FIPS 180-4's examples (NIST's SHA-256 example values).
TEST(Sha256, TheStandardsExamplesHashToTheirDigests) {
    EXPECT_EQ(hex(Sha256::of(bytes(""))),
              "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    EXPECT_EQ(hex(Sha256::of(bytes("abc"))),
              "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    EXPECT_EQ(hex(Sha256::of(bytes("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"))),
              "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
    const std::string million(1'000'000, 'a');
    EXPECT_EQ(hex(Sha256::of(bytes(million))),
              "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
}

TEST(Sha256, AMessageFedInPiecesHashesAsWhole) {
    const std::string text(200, 'x');
    const Sha256::Digest whole = Sha256::of(bytes(text));
    for (const std::size_t cut : {0U, 1U, 55U, 56U, 63U, 64U, 65U, 127U, 199U}) {
        Sha256 pieces;
        pieces.update(bytes(std::string_view{text}.substr(0, cut)));
        pieces.update({});
        pieces.update(bytes(std::string_view{text}.substr(cut)));
        EXPECT_EQ(hex(pieces.finish()), hex(whole)) << cut;
    }
}

// RFC 4231's test cases 1, 2 and 6.
TEST(Sha256, HmacMatchesTheRfcsTestCases) {
    const std::vector<std::byte> twenty(20, std::byte{0x0b});
    EXPECT_EQ(hex(hmac_sha256(twenty, {bytes("Hi There")})),
              "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7");
    EXPECT_EQ(hex(hmac_sha256(bytes("Jefe"), {bytes("what do ya want "), bytes("for nothing?")})),
              "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
    const std::vector<std::byte> long_key(131, std::byte{0xaa});
    EXPECT_EQ(hex(hmac_sha256(long_key,
                              {bytes("Test Using Larger Than Block-Size Key - Hash Key First")})),
              "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
}

TEST(Sha256, DigestsDifferingAnywhereAreNotTheSame) {
    const Sha256::Digest a = Sha256::of(bytes("a"));
    EXPECT_TRUE(same_digest(a, a));
    for (std::size_t i = 0; i < a.size(); ++i) {
        Sha256::Digest b = a;
        b[i] ^= std::byte{0x01};
        EXPECT_FALSE(same_digest(a, b)) << i;
    }
    EXPECT_FALSE(same_digest(a, std::span{a}.first(31)));
}

} // namespace
} // namespace oeme::core
