# SPDX-License-Identifier: Apache-2.0

find_package(PkgConfig REQUIRED)
pkg_check_modules(DPDK REQUIRED libdpdk)

add_library(oeme_dpdk_sdk INTERFACE)
add_library(oeme::dpdk_sdk ALIAS oeme_dpdk_sdk)
target_include_directories(oeme_dpdk_sdk SYSTEM INTERFACE ${DPDK_STATIC_INCLUDE_DIRS})
target_compile_options(oeme_dpdk_sdk INTERFACE ${DPDK_STATIC_CFLAGS_OTHER})
# The static flags: DPDK's drivers register from constructors, so the link must take them whole.
target_link_libraries(oeme_dpdk_sdk INTERFACE ${DPDK_STATIC_LDFLAGS})

add_library(oeme_dpdk)
add_library(oeme::dpdk ALIAS oeme_dpdk)

target_sources(oeme_dpdk PRIVATE dpdk_frame_port.cpp)
target_include_directories(oeme_dpdk PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
# PRIVATE: DPDK's -march and headers must not reach oeme_bench's compiles.
target_link_libraries(oeme_dpdk
    PUBLIC
        oeme::replication
    PRIVATE
        oeme::dpdk_sdk
        oeme::project_warnings)
# The frame port's typeinfo is the core's, and so is the RTTI it needs.
target_compile_options(oeme_dpdk PRIVATE -frtti)
