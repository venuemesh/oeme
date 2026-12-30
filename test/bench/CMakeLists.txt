# SPDX-License-Identifier: Apache-2.0
oeme_add_test(venue_workload_test venue_workload_test.cpp)
target_include_directories(venue_workload_test PRIVATE ${PROJECT_SOURCE_DIR}/bench)

if(TARGET oeme_bench_options OR OEME_BUILD_BENCH)
    oeme_add_test(bench_options_test bench_options_test.cpp)
    target_link_libraries(bench_options_test PRIVATE oeme_bench_options)
    target_compile_definitions(bench_options_test
        PRIVATE OEME_BENCH_SETTINGS_TABLE="${PROJECT_SOURCE_DIR}/bench/settings.md"
                OEME_BENCH_SCENARIOS="${PROJECT_SOURCE_DIR}/bench/scenarios")
endif()

if(TARGET oeme_bench_tape OR OEME_BUILD_BENCH)
    oeme_add_test(tape_test tape_test.cpp)
    target_link_libraries(tape_test PRIVATE oeme_bench_tape)
endif()
