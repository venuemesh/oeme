# SPDX-License-Identifier: Apache-2.0
oeme_add_test(gateway_test gateway_test.cpp gateway_node_test.cpp proxy_header_test.cpp feed_test.cpp
    gateway_harness_test.cpp client_test.cpp)
target_link_libraries(gateway_test PRIVATE oeme::app oeme::gateway oeme::client)
if(TARGET oeme-config)
    add_dependencies(gateway_test oeme-config)
    target_compile_definitions(gateway_test
        PRIVATE OEME_CONFIG_BINARY="$<TARGET_FILE:oeme-config>")
endif()

if(TARGET oeme_bench_options OR OEME_BUILD_BENCH)
    oeme_add_test(load_test load_test.cpp)
    target_link_libraries(load_test PRIVATE oeme_load oeme::app)
    target_compile_definitions(load_test
        PRIVATE OEME_BENCH_SCENARIOS="${PROJECT_SOURCE_DIR}/bench/scenarios")
endif()
