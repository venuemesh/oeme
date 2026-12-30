# SPDX-License-Identifier: Apache-2.0
find_package(Threads REQUIRED)
add_library(oeme_test_support STATIC fault_proxy.cpp)
target_include_directories(oeme_test_support PUBLIC ${PROJECT_SOURCE_DIR}/test)
target_link_libraries(oeme_test_support
    PRIVATE
        oeme::project_warnings
    PUBLIC
        oeme::sanitizers
        Threads::Threads)

oeme_add_test(fault_proxy_test fault_proxy_test.cpp)
target_link_libraries(fault_proxy_test PRIVATE oeme_test_support)
