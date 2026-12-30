# SPDX-License-Identifier: Apache-2.0
cmake_minimum_required(VERSION 3.28)

project(oeme
        VERSION 0.1.0
        DESCRIPTION "OEME, the Open Exchange Matching Engine: an exchange core in C++"
        # C for LZ4 alone.
        LANGUAGES CXX C)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# No C++20 modules here; the scan pass would only slow every compile.
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_LIST_DIR}/cmake")

# -pthread, not only -lpthread: the atomics and the sanitizer runtimes need it.
set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

option(OEME_BUILD_TESTS       "Build the test suite"                              ON)
option(OEME_BUILD_BENCH      "Build the benchmark harness"                       ON)
option(OEME_ENABLE_LTO        "Link-time optimisation in optimised builds"        ON)
option(OEME_ENABLE_SANITIZERS "Address and undefined-behaviour sanitizers"        OFF)
option(OEME_ENABLE_TSAN       "ThreadSanitizer (mutually exclusive with the above)" OFF)
option(OEME_WARNINGS_AS_ERRORS "Treat warnings as errors"                         ON)
option(OEME_BUILD_FUZZERS     "libFuzzer targets (clang); otherwise driven by ctest" OFF)
option(OEME_DPDK             "The replication link over DPDK"                     OFF)
option(OEME_ENABLE_COVERAGE   "Source-based coverage (clang), for tools/coverage"  OFF)
option(OEME_INSTALL           "Install rules and the exchange package"            ${PROJECT_IS_TOP_LEVEL})
option(OEME_DEBUG_INFO        "Optimised builds keep debug information, to split off" OFF)

if(CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo|MinSizeRel)$")
    set(_exchange_hardening_default ON)
else()
    set(_exchange_hardening_default OFF)
endif()
option(OEME_HARDENING          "Compiler and linker hardening in optimised builds" ${_exchange_hardening_default})
option(OEME_HARDENING_STACK_PROTECTOR "Hardening: -fstack-protector-strong"     ON)
option(OEME_HARDENING_FORTIFY  "Hardening: -D_FORTIFY_SOURCE=3 (2 before g++ 12)" ON)
option(OEME_HARDENING_STACK_CLASH "Hardening: -fstack-clash-protection"         ON)
option(OEME_HARDENING_CF_PROTECTION "Hardening: -fcf-protection=full (x86)"     ON)
set(OEME_HARDENING_PIE "DEFAULT" CACHE STRING
    "Hardening: a position-independent executable: DEFAULT (the toolchain's), ON or OFF")
set_property(CACHE OEME_HARDENING_PIE PROPERTY STRINGS DEFAULT ON OFF)

if(CMAKE_BUILD_TYPE STREQUAL "Debug")
    set(_exchange_failpoints_default ON)
else()
    set(_exchange_failpoints_default OFF)
endif()
option(OEME_FAILPOINTS         "Failpoints on the write paths, for fault tests"   ${_exchange_failpoints_default})

if(OEME_ENABLE_SANITIZERS AND OEME_ENABLE_TSAN)
    message(FATAL_ERROR "OEME_ENABLE_SANITIZERS and OEME_ENABLE_TSAN cannot be combined")
endif()

include(ProjectSettings)
include(Dependencies)

if(OEME_BUILD_FUZZERS)
    # Hooks everywhere: libFuzzer steers by the core's coverage; only the targets link its main.
    add_compile_options(-fsanitize=fuzzer-no-link)
endif()

if(OEME_ENABLE_COVERAGE)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        message(FATAL_ERROR "OEME_ENABLE_COVERAGE needs clang")
    endif()
    # Atomic: shards run the same code at once, and a lost increment shows a run branch as unrun.
    add_compile_options(-fprofile-instr-generate -fcoverage-mapping -fprofile-update=atomic)
    add_link_options(-fprofile-instr-generate)
endif()

add_subdirectory(src)

if(OEME_BUILD_TESTS)
    enable_testing()
    add_subdirectory(test)
    add_subdirectory(fuzz)
endif()

if(OEME_BUILD_BENCH)
    add_subdirectory(bench)
endif()

message(STATUS "OEME ${PROJECT_VERSION}")
message(STATUS "  compiler    ${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
message(STATUS "  build type  ${CMAKE_BUILD_TYPE}")
message(STATUS "  lto         ${OEME_ENABLE_LTO}")
message(STATUS "  pgo         ${OEME_PGO}")
message(STATUS "  debug info  ${OEME_DEBUG_INFO}")
message(STATUS "  hardening   ${OEME_HARDENING_ACTIVE}")
message(STATUS "  failpoints  ${OEME_FAILPOINTS}")
message(STATUS "  sanitizers  ${OEME_ENABLE_SANITIZERS}")
message(STATUS "  tsan        ${OEME_ENABLE_TSAN}")
