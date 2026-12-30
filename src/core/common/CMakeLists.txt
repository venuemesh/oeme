# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(common
    SOURCES
        compression.cpp
        build_info.cpp
        failpoint.cpp
        release.cpp
        sha256.cpp
        wall_clock.cpp
    HEADERS
        build_info.hpp
        bytes.hpp
        compression.hpp
        crc32.hpp
        failpoint.hpp
        flat_map.hpp
        latency_histogram.hpp
        live_histogram.hpp
        platform.hpp
        release.hpp
        sha256.hpp
        tick_rate.hpp
        wall_clock.hpp)

target_link_libraries(oeme_common PRIVATE lz4_static)

# PUBLIC: every module and test must agree on whether failpoints are compiled in.
if(OEME_FAILPOINTS)
    target_compile_definitions(oeme_common PUBLIC OEME_FAILPOINTS=1)
endif()

target_compile_definitions(oeme_common
    PRIVATE
        OEME_LTO_ACTIVE=$<BOOL:${OEME_LTO_ACTIVE}>
        OEME_WRAPV_ACTIVE=$<BOOL:${OEME_WRAPV_ACTIVE}>)

# The commit is written at every build (cmake/GitCommit.cmake), so a new one needs no configure.
set(OEME_GIT_COMMIT "" CACHE STRING "The commit to name in --version where the tree has no git")
if(CMAKE_BUILD_TYPE)
    set(OEME_BUILD_TYPE_NAME "${CMAKE_BUILD_TYPE}")
else()
    set(OEME_BUILD_TYPE_NAME "none")
endif()
set(_release_generated ${CMAKE_CURRENT_BINARY_DIR}/generated)
configure_file(release_config.hpp.in ${_release_generated}/release_config.hpp @ONLY)
add_custom_target(oeme_git_commit
    COMMAND ${CMAKE_COMMAND} -DSOURCE_DIR=${PROJECT_SOURCE_DIR}
            -DOUTPUT=${_release_generated}/git_commit.hpp
            -DOVERRIDE=${OEME_GIT_COMMIT}
            -P ${PROJECT_SOURCE_DIR}/cmake/GitCommit.cmake
    BYPRODUCTS ${_release_generated}/git_commit.hpp
    VERBATIM)
add_dependencies(oeme_common oeme_git_commit)
target_include_directories(oeme_common PRIVATE ${_release_generated})
