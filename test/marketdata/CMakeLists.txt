# SPDX-License-Identifier: Apache-2.0
oeme_add_test(market_data_engine_test market_data_engine_test.cpp)
target_include_directories(market_data_engine_test PRIVATE ${PROJECT_SOURCE_DIR}/bench)
