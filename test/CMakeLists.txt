# SPDX-License-Identifier: Apache-2.0
include(FetchContent)

# GoogleTest v1.18.0, pinned by commit. One source checkout for every configuration, but the
# build stays per tree: sanitizer and plain configurations must not share objects.
FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        063de7e9578f82b369302001269680b4b1553359
    GIT_SHALLOW    FALSE
    SOURCE_DIR     "${OEME_DEPS_DIR}/googletest-src"
    SUBBUILD_DIR   "${OEME_DEPS_DIR}/googletest-subbuild"
    BINARY_DIR     "${CMAKE_BINARY_DIR}/_deps/googletest-build"
    SYSTEM)

set(BUILD_GMOCK   ON  CACHE BOOL "" FORCE)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)

FetchContent_MakeAvailable(googletest)

include(GoogleTest)

set(oeme_slow_tests
    order_book_cross_test order_book_cross_keyed_test price_ladder_test persistence_test journal_test replication_test
    replication_timing_test network_fault_test)

# They assert on wall-clock time: beside a full `ctest -j` they measure the load, not the code.
set(oeme_timing_tests replication_timing_test frame_link_test sequence_barrier_test)

# A TIMEOUT property overrides `ctest --timeout` (the mutation runner's shorter limit), so only
# these get one, under sanitizers; the rest keep the presets' 300 s default.
set(oeme_long_tests
    persistence_test order_book_cross_test order_book_cross_keyed_test pipelined_core_test
    sequence_barrier_test venue_workload_test affinity_test)
set(oeme_long_test_timeout 900)

function(oeme_add_test name)
    add_executable(${name} ${ARGN})
    target_link_libraries(${name}
        PRIVATE
            oeme::core
            oeme::project_warnings
            GTest::gtest_main)
    target_include_directories(${name} PRIVATE ${PROJECT_SOURCE_DIR}/test)

    cmake_path(GET CMAKE_CURRENT_SOURCE_DIR FILENAME area)
    set(labels ${area})
    set(serial FALSE)
    if(name IN_LIST oeme_slow_tests)
        list(APPEND labels slow)
    endif()
    if(name IN_LIST oeme_timing_tests)
        list(APPEND labels timing)
        set(serial TRUE)
    endif()
    set(limit)
    if(name IN_LIST oeme_long_tests AND (OEME_ENABLE_SANITIZERS OR OEME_ENABLE_TSAN))
        set(limit TIMEOUT ${oeme_long_test_timeout})
    endif()
    # Escaped, or set_tests_properties reads the second label as a property name.
    string(REPLACE ";" "\\;" labels "${labels}")
    gtest_discover_tests(${name} PROPERTIES LABELS "${labels}" RUN_SERIAL ${serial} ${limit})
endfunction()

# Before the areas: their tests link its library.
add_subdirectory(support)

foreach(area IN ITEMS common model disruptor book persistence api risk matching engine
                      marketdata replication pipeline node config app gateway journal system bench)
    add_subdirectory(${area})
endforeach()
if(TARGET oeme_dpdk)
    add_subdirectory(dpdk)
endif()
