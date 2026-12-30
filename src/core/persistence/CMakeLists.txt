# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(persistence
    SOURCES
        archive.cpp
        snapshot.cpp
        snapshot_writer.cpp
        storage.cpp
        journal.cpp
        journal_flusher.cpp
    HEADERS
        archive.hpp
        journal.hpp
        journal_flusher.hpp
        snapshot.hpp
        snapshot_writer.hpp
        storage.hpp
    DEPENDS
        oeme::book
        oeme::disruptor
    # SnapshotStorage's key function (../CMakeLists.txt says why).
    RTTI_SOURCES
        storage.cpp)
