# SPDX-License-Identifier: Apache-2.0
oeme_add_test(toolchain_test toolchain_test.cpp)
oeme_add_test(platform_test platform_test.cpp)
oeme_add_test(flat_map_test flat_map_test.cpp)
oeme_add_test(latency_histogram_test latency_histogram_test.cpp)
oeme_add_test(live_histogram_test live_histogram_test.cpp)
oeme_add_test(compression_test compression_test.cpp)
oeme_add_test(sha256_test sha256_test.cpp)
oeme_add_test(bytes_test bytes_test.cpp)
oeme_add_test(failpoint_test failpoint_test.cpp)
# A binary of its own: a process reads the failpoint environment variable once.
oeme_add_test(failpoint_env_test failpoint_env_test.cpp)
