# SPDX-License-Identifier: Apache-2.0
oeme_add_test(node_test node_test.cpp)
target_link_libraries(node_test PRIVATE oeme::app oeme::client)
target_compile_definitions(node_test PRIVATE OEME_DEPLOY_DIR="${PROJECT_SOURCE_DIR}/deploy")

oeme_add_test(futures_desk_test futures_desk_test.cpp)
target_link_libraries(futures_desk_test PRIVATE oeme::app)

oeme_add_test(admin_test admin_test.cpp)
target_link_libraries(admin_test PRIVATE oeme::app oeme::client)

oeme_add_test(operations_test operations_test.cpp)
target_link_libraries(operations_test PRIVATE oeme::app)

oeme_add_test(network_fault_test network_fault_test.cpp)
target_link_libraries(network_fault_test PRIVATE oeme::app oeme::client oeme_test_support)

oeme_add_test(clock_skew_test clock_skew_test.cpp)
target_link_libraries(clock_skew_test PRIVATE oeme::app oeme::client)

oeme_add_test(futures_failover_test futures_failover_test.cpp)
target_link_libraries(futures_failover_test PRIVATE oeme::app)
