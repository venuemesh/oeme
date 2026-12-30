# SPDX-License-Identifier: Apache-2.0
add_library(oeme_bench_options STATIC options.cpp scenario.cpp)
target_include_directories(oeme_bench_options PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(oeme_bench_options
    PUBLIC oeme::config oeme::core
    PRIVATE oeme::project_warnings)

add_library(oeme_bench_tape STATIC tape.cpp)
target_include_directories(oeme_bench_tape PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(oeme_bench_tape
    PUBLIC oeme::core
    PRIVATE oeme::project_warnings)
oeme_apply_lto(oeme_bench_tape)

add_executable(oeme_bench main.cpp)

target_link_libraries(oeme_bench
    PRIVATE
        oeme_bench_options
        oeme_bench_tape
        oeme::core
        oeme::project_warnings)

target_include_directories(oeme_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})

# Read at configure time only; bench/scripts/pgo.sh configures afresh for every build.
execute_process(
    COMMAND git describe --always --dirty --abbrev=12
    WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
    OUTPUT_VARIABLE oeme_bench_revision
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET)
if(NOT oeme_bench_revision)
    set(oeme_bench_revision "unknown")
endif()
string(TOUPPER "${CMAKE_BUILD_TYPE}" oeme_bench_type)
set(oeme_bench_flags
    "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_${oeme_bench_type}} ${CMAKE_EXE_LINKER_FLAGS} PGO=${OEME_PGO}")
string(STRIP "${oeme_bench_flags}" oeme_bench_flags)
target_compile_definitions(oeme_bench PRIVATE
    OEME_BENCH_REVISION="${oeme_bench_revision}"
    OEME_BENCH_FLAGS="${oeme_bench_flags}")

oeme_apply_lto(oeme_bench)

if(TARGET oeme_dpdk)
    target_link_libraries(oeme_bench PRIVATE oeme::dpdk)
    target_compile_definitions(oeme_bench PRIVATE OEME_BENCH_DPDK=1)
endif()

add_executable(oeme_failover failover.cpp)
target_link_libraries(oeme_failover
    PRIVATE
        oeme::app
        oeme_bench_options
        oeme::project_warnings)

add_library(oeme_load STATIC load.cpp)
target_include_directories(oeme_load PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(oeme_load
    PUBLIC oeme_bench_options
    PRIVATE oeme::client oeme::gateway oeme::project_warnings)
add_executable(oeme-load load_main.cpp)
target_link_libraries(oeme-load PRIVATE oeme_load oeme::project_warnings)
