# SPDX-License-Identifier: Apache-2.0
oeme_add_test(snapshot_test snapshot_test.cpp)
oeme_add_test(snapshot_writer_test snapshot_writer_test.cpp)
oeme_add_test(journal_test journal_test.cpp)
oeme_add_test(file_storage_test file_storage_test.cpp)
oeme_add_test(journal_flusher_test journal_flusher_test.cpp)
oeme_add_test(persistence_test
    persistence_test.cpp
    persistence_journal_test.cpp
    persistence_crash_test.cpp
    futures_crash_test.cpp)
oeme_add_test(format_test format_test.cpp)
target_compile_definitions(format_test PRIVATE OEME_FORMAT_DATA="${PROJECT_SOURCE_DIR}/test/data/formats")
oeme_add_test(archive_test archive_test.cpp)
oeme_add_test(failpoint_storage_test failpoint_storage_test.cpp)
