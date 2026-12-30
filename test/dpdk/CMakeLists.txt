# SPDX-License-Identifier: Apache-2.0
oeme_add_test(dpdk_test dpdk_test.cpp)
target_link_libraries(dpdk_test PRIVATE oeme::dpdk oeme::dpdk_sdk)
