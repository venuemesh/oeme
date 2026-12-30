# SPDX-License-Identifier: Apache-2.0

include(FetchContent)

# Sources only: build trees stay per configuration, sanitizer builds must not share objects.
set(OEME_DEPS_DIR "${CMAKE_SOURCE_DIR}/build/_deps-shared"
    CACHE PATH "Where third-party sources are checked out, shared across configurations")

# LZ4 v1.10.0.
set(LZ4_BUILD_CLI        OFF CACHE BOOL "" FORCE)
set(LZ4_BUILD_LEGACY_LZ4C OFF CACHE BOOL "" FORCE)
set(LZ4_BUNDLED_MODE     ON  CACHE BOOL "" FORCE)
set(BUILD_STATIC_LIBS    ON  CACHE BOOL "" FORCE)
set(BUILD_SHARED_LIBS    OFF CACHE BOOL "" FORCE)

FetchContent_Declare(
    lz4
    GIT_REPOSITORY https://github.com/lz4/lz4.git
    GIT_TAG        ebb370ca83af193212df4dcbadcc5d87bc0de2f0
    GIT_SHALLOW    FALSE
    SOURCE_DIR     "${OEME_DEPS_DIR}/lz4-src"
    SUBBUILD_DIR   "${OEME_DEPS_DIR}/lz4-subbuild"
    BINARY_DIR     "${CMAKE_BINARY_DIR}/_deps/lz4-build"
    SOURCE_SUBDIR  build/cmake
    SYSTEM)

FetchContent_MakeAvailable(lz4)

# Sanitized too: the blocks LZ4 reads and writes are our memory.
if(TARGET lz4_static)
    target_link_libraries(lz4_static PRIVATE oeme::sanitizers)
endif()

# toml++ v3.4.0.
FetchContent_Declare(
    tomlplusplus
    GIT_REPOSITORY https://github.com/marzer/tomlplusplus.git
    GIT_TAG        30172438cee64926dc41fdd9c11fb3ba5b2ba9de
    GIT_SHALLOW    FALSE
    SOURCE_DIR     "${OEME_DEPS_DIR}/tomlplusplus-src"
    SUBBUILD_DIR   "${OEME_DEPS_DIR}/tomlplusplus-subbuild"
    BINARY_DIR     "${CMAKE_BINARY_DIR}/_deps/tomlplusplus-build"
    SYSTEM)

FetchContent_MakeAvailable(tomlplusplus)
