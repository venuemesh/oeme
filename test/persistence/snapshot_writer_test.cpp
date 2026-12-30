// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/snapshot_writer.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

namespace oeme::core {
namespace {

constexpr std::int64_t kId = 41;
constexpr std::int64_t kSequence = 9'000;
constexpr std::int64_t kTimestamp = 1'700'000'000'000;

std::vector<std::byte> bytes_of(std::string_view text) {
    std::vector<std::byte> out;
    for (const char c : text) {
        out.push_back(static_cast<std::byte>(c));
    }
    return out;
}

class RefusingStore final : public SnapshotStorage {
public:
    std::optional<SnapshotModule> refuse;
    MemorySnapshotStorage inner;

    [[nodiscard]] bool store(std::int64_t snapshot_id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override {
        if (refuse == module) {
            ++refused;
            return false;
        }
        return inner.store(snapshot_id, sequence, timestamp, module, instance, body);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override {
        return inner.load(snapshot_id, module, instance);
    }
    [[nodiscard]] bool exists(std::int64_t snapshot_id,
                              SnapshotModule module,
                              std::int32_t instance) override {
        return inner.exists(snapshot_id, module, instance);
    }
    [[nodiscard]] bool start_journal(std::int64_t snapshot_id) override {
        return inner.start_journal(snapshot_id);
    }
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override {
        return inner.append_journal(block);
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(
        std::int64_t snapshot_id) override {
        return inner.read_journal(snapshot_id);
    }
    [[nodiscard]] bool discard_journal(std::int64_t snapshot_id) override {
        return inner.discard_journal(snapshot_id);
    }

    std::size_t refused = 0;
};

bool capture(SnapshotWriter& writer,
             std::int64_t snapshot_id,
             SnapshotModule module,
             std::int32_t instance,
             std::string_view text) {
    return writer.capture(snapshot_id, kSequence, kTimestamp, module, instance,
                          [text](BytesWriter& body) { body.write_bytes(bytes_of(text)); });
}

void capture_every_part(SnapshotWriter& writer, std::int64_t snapshot_id) {
    ASSERT_TRUE(capture(writer, snapshot_id, SnapshotModule::SESSIONS, 0, "sequences"));
    ASSERT_TRUE(capture(writer, snapshot_id, SnapshotModule::RISK_ENGINE, 0, "risk"));
    ASSERT_TRUE(capture(writer, snapshot_id, SnapshotModule::MATCHING_ENGINE, 0, "books"));
    ASSERT_TRUE(capture(writer, snapshot_id, SnapshotModule::SESSIONS, 1, "outcomes"));
}

constexpr std::size_t kEveryPart = 4;

TEST(SnapshotWriter, StoresEveryPartThenTheDescriptorLast) {
    SnapshotWriter writer;
    MemorySnapshotStorage store;
    writer.begin(kId);
    ASSERT_NO_FATAL_FAILURE(capture_every_part(writer, kId));
    ASSERT_TRUE(writer.seal(kId, kSequence, kTimestamp, bytes_of("descriptor")));
    EXPECT_TRUE(store.log().empty()) << "nothing is stored before `write`";

    const SnapshotWriter::Outcome outcome = writer.write(store, kEveryPart);
    EXPECT_TRUE(outcome.whole);
    EXPECT_FALSE(outcome.refused.has_value());
    EXPECT_EQ(outcome.parts, kEveryPart) << "the descriptor is not counted";

    const std::vector<MemorySnapshotStorage::LogEntry> log = store.log();
    ASSERT_EQ(log.size(), kEveryPart + 1);
    EXPECT_EQ(log.back().module, SnapshotModule::DESCRIPTOR) << "the descriptor goes last";
    for (const MemorySnapshotStorage::LogEntry& entry : log) {
        EXPECT_EQ(entry.snapshot_id, kId);
        EXPECT_EQ(entry.sequence, kSequence) << "each part at the sequence it was captured at";
        EXPECT_EQ(entry.timestamp, kTimestamp);
    }
    EXPECT_EQ(store.load(kId, SnapshotModule::RISK_ENGINE, 0), bytes_of("risk"));
    EXPECT_EQ(store.load(kId, SnapshotModule::MATCHING_ENGINE, 0), bytes_of("books"));
    EXPECT_EQ(store.load(kId, SnapshotModule::SESSIONS, 0), bytes_of("sequences"));
    EXPECT_EQ(store.load(kId, SnapshotModule::SESSIONS, 1), bytes_of("outcomes"));
    EXPECT_EQ(store.load(kId, SnapshotModule::DESCRIPTOR, 0), bytes_of("descriptor"));
}

TEST(SnapshotWriter, TheOutcomeHasTheLongestCapture) {
    for (const bool slowest_last : {true, false}) {
        SnapshotWriter writer;
        MemorySnapshotStorage store;
        writer.begin(kId);
        const std::pair<std::int32_t, std::uint64_t> quick{0, 300U};
        const std::pair<std::int32_t, std::uint64_t> slow{1, 7'000U};
        for (const auto& [instance, nanos] :
             slowest_last ? std::vector{quick, slow} : std::vector{slow, quick}) {
            ASSERT_TRUE(writer.submit(SnapshotPart{.snapshot_id = kId,
                                                   .sequence = kSequence,
                                                   .timestamp = kTimestamp,
                                                   .module = SnapshotModule::RISK_ENGINE,
                                                   .instance = instance,
                                                   .body = bytes_of("r"),
                                                   .capture_nanos = nanos}));
        }
        ASSERT_TRUE(writer.seal(kId, kSequence, kTimestamp, bytes_of("d")));
        const SnapshotWriter::Outcome outcome = writer.write(store, 2);
        EXPECT_TRUE(outcome.whole) << slowest_last;
        EXPECT_EQ(outcome.capture_nanos, 7'000U)
            << "the slowest stage, not the sum nor the last; slowest last " << slowest_last;
    }
}

TEST(SnapshotWriter, WritesNoDescriptorWhenAPartIsRefused) {
    for (const SnapshotModule refused :
         {SnapshotModule::RISK_ENGINE, SnapshotModule::MATCHING_ENGINE, SnapshotModule::SESSIONS}) {
        SnapshotWriter writer;
        RefusingStore store;
        store.refuse = refused;
        writer.begin(kId);
        ASSERT_NO_FATAL_FAILURE(capture_every_part(writer, kId));
        ASSERT_TRUE(writer.seal(kId, kSequence, kTimestamp, bytes_of("descriptor")));

        const SnapshotWriter::Outcome outcome = writer.write(store, kEveryPart);
        EXPECT_FALSE(outcome.whole) << static_cast<int>(refused);
        EXPECT_EQ(outcome.refused, refused);
        EXPECT_FALSE(store.inner.exists(kId, SnapshotModule::DESCRIPTOR, 0))
            << "a snapshot with a part refused was made whole, " << static_cast<int>(refused);
        EXPECT_EQ(store.refused, 1U) << "nothing more is tried once one part is refused";
    }

    SnapshotWriter writer;
    RefusingStore store;
    store.refuse = SnapshotModule::DESCRIPTOR;
    writer.begin(kId);
    ASSERT_NO_FATAL_FAILURE(capture_every_part(writer, kId));
    ASSERT_TRUE(writer.seal(kId, kSequence, kTimestamp, bytes_of("descriptor")));
    const SnapshotWriter::Outcome outcome = writer.write(store, kEveryPart);
    EXPECT_FALSE(outcome.whole);
    EXPECT_EQ(outcome.refused, SnapshotModule::DESCRIPTOR);
    EXPECT_EQ(store.inner.snapshot_count(), kEveryPart);
}

TEST(SnapshotWriter, WritesNoDescriptorWithoutTheSealOrWithAPartMissing) {
    {
        SnapshotWriter writer;
        MemorySnapshotStorage store;
        writer.begin(kId);
        ASSERT_NO_FATAL_FAILURE(capture_every_part(writer, kId));
        const SnapshotWriter::Outcome outcome = writer.write(store, kEveryPart);
        EXPECT_FALSE(outcome.whole);
        EXPECT_FALSE(outcome.refused.has_value()) << "nothing was refused";
        EXPECT_FALSE(store.exists(kId, SnapshotModule::DESCRIPTOR, 0));
        EXPECT_TRUE(store.exists(kId, SnapshotModule::RISK_ENGINE, 0))
            << "the parts are stored as a failed snapshot's always were; nothing loads them";
    }
    {
        SnapshotWriter writer;
        MemorySnapshotStorage store;
        writer.begin(kId);
        ASSERT_TRUE(capture(writer, kId, SnapshotModule::SESSIONS, 0, "sequences"));
        ASSERT_TRUE(capture(writer, kId, SnapshotModule::RISK_ENGINE, 0, "risk"));
        ASSERT_TRUE(capture(writer, kId, SnapshotModule::SESSIONS, 1, "outcomes"));
        ASSERT_TRUE(writer.seal(kId, kSequence, kTimestamp, bytes_of("descriptor")));
        const SnapshotWriter::Outcome outcome = writer.write(store, kEveryPart);
        EXPECT_FALSE(outcome.whole);
        EXPECT_EQ(outcome.parts, kEveryPart - 1);
        EXPECT_FALSE(store.exists(kId, SnapshotModule::DESCRIPTOR, 0))
            << "a snapshot without its matching half was made whole";
    }
}

TEST(SnapshotWriter, RefusesAPartOfAnotherSnapshotOrAfterAbandon) {
    SnapshotWriter writer;
    MemorySnapshotStorage store;
    EXPECT_FALSE(capture(writer, kId, SnapshotModule::RISK_ENGINE, 0, "risk"))
        << "no snapshot was begun";
    EXPECT_FALSE(writer.seal(kId, kSequence, kTimestamp, bytes_of("descriptor")));

    writer.begin(kId);
    EXPECT_FALSE(capture(writer, kId + 1, SnapshotModule::RISK_ENGINE, 0, "another's"));
    EXPECT_FALSE(writer.seal(kId - 1, kSequence, kTimestamp, bytes_of("another's")));
    ASSERT_TRUE(writer.seal(kId, kSequence, kTimestamp, bytes_of("descriptor")));
    EXPECT_FALSE(writer.seal(kId, kSequence, kTimestamp, bytes_of("again")))
        << "one descriptor a snapshot";

    writer.abandon();
    EXPECT_FALSE(capture(writer, kId, SnapshotModule::RISK_ENGINE, 0, "late"))
        << "a part that comes after the snapshot was given up";
    EXPECT_FALSE(writer.seal(kId, kSequence, kTimestamp, bytes_of("late")));
    const SnapshotWriter::Outcome abandoned = writer.write(store, 0);
    EXPECT_FALSE(abandoned.whole);
    EXPECT_EQ(abandoned.parts, 0U);
    EXPECT_EQ(store.snapshot_count(), 0U) << "what was handed over before is forgotten";

    writer.begin(kId + 2);
    ASSERT_NO_FATAL_FAILURE(capture_every_part(writer, kId + 2));
    ASSERT_TRUE(writer.seal(kId + 2, kSequence, kTimestamp, bytes_of("descriptor")));
    ASSERT_TRUE(writer.write(store, kEveryPart).whole);
    EXPECT_FALSE(capture(writer, kId + 2, SnapshotModule::RISK_ENGINE, 1, "stray"));

    writer.begin(kId + 3);
    ASSERT_TRUE(capture(writer, kId + 3, SnapshotModule::RISK_ENGINE, 0, "left"));
    writer.begin(kId + 4);
    ASSERT_NO_FATAL_FAILURE(capture_every_part(writer, kId + 4));
    ASSERT_TRUE(writer.seal(kId + 4, kSequence, kTimestamp, bytes_of("descriptor")));
    const SnapshotWriter::Outcome next = writer.write(store, kEveryPart);
    EXPECT_TRUE(next.whole);
    EXPECT_EQ(next.parts, kEveryPart);
    EXPECT_FALSE(store.exists(kId + 3, SnapshotModule::RISK_ENGINE, 0));
}

TEST(SnapshotWriter, ReusesAPartsBufferForTheNextSnapshot) {
    SnapshotWriter writer;
    MemorySnapshotStorage store;
    const std::vector<std::byte> big(64 * 1024, std::byte{0x33});

    writer.begin(1);
    ASSERT_TRUE(writer.capture(1, kSequence, kTimestamp, SnapshotModule::MATCHING_ENGINE, 0,
                               [&big](BytesWriter& body) { body.write_bytes(big); }));
    ASSERT_TRUE(writer.seal(1, kSequence, kTimestamp, bytes_of("descriptor")));
    ASSERT_TRUE(writer.write(store, 1).whole);

    writer.begin(2);
    std::size_t same_capacity = 0;
    std::size_t same_size = 1;
    ASSERT_TRUE(writer.capture(2, kSequence + 10, kTimestamp, SnapshotModule::MATCHING_ENGINE, 0,
                               [&](BytesWriter& body) {
                                   same_capacity = body.bytes().capacity();
                                   same_size = body.size();
                                   body.write_bytes(bytes_of("small"));
                               }));
    EXPECT_GE(same_capacity, big.size()) << "the last snapshot's memory";
    EXPECT_EQ(same_size, 0U) << "emptied: nothing of the last snapshot is written again";
    std::size_t other_capacity = 1;
    ASSERT_TRUE(writer.capture(2, kSequence + 10, kTimestamp, SnapshotModule::MATCHING_ENGINE, 1,
                               [&](BytesWriter& body) {
                                   other_capacity = body.bytes().capacity();
                                   body.write_bytes(bytes_of("other"));
                               }));
    EXPECT_LT(other_capacity, big.size()) << "another part's memory is its own";
    ASSERT_TRUE(writer.seal(2, kSequence + 10, kTimestamp, bytes_of("descriptor")));
    ASSERT_TRUE(writer.write(store, 2).whole);

    EXPECT_EQ(store.load(2, SnapshotModule::MATCHING_ENGINE, 0), bytes_of("small"))
        << "the reused buffer holds this snapshot's bytes alone";
    EXPECT_EQ(store.load(2, SnapshotModule::MATCHING_ENGINE, 1), bytes_of("other"));
    EXPECT_EQ(store.load(1, SnapshotModule::MATCHING_ENGINE, 0), big) << "the first is as stored";
}

} // namespace
} // namespace oeme::core
