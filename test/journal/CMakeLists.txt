# SPDX-License-Identifier: Apache-2.0
oeme_add_test(journal_tool_test journal_tool_test.cpp)
target_link_libraries(journal_tool_test PRIVATE oeme::journal_tool oeme::app)
