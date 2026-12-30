# SPDX-License-Identifier: Apache-2.0
# Not under sanitizers: allocation_probe.cpp replaces the global operator new, as ASan does, and
# the binary would quietly run unchecked.
if(NOT OEME_ENABLE_SANITIZERS AND NOT OEME_ENABLE_TSAN)
    oeme_add_test(allocation_test allocation_test.cpp ${PROJECT_SOURCE_DIR}/test/support/allocation_probe.cpp)
    target_include_directories(allocation_test PRIVATE ${PROJECT_SOURCE_DIR}/bench)
    # So that backtrace_symbols names the allocating function rather than an address.
    target_link_options(allocation_test PRIVATE -rdynamic)
endif()

find_package(Python3 COMPONENTS Interpreter)
# bench/ is added after test/, so its target is not known yet here: the option says it will be.
if(Python3_Interpreter_FOUND AND OEME_BUILD_BENCH AND TARGET oeme-node AND TARGET oeme-config)
    add_test(NAME failover_e2e
             COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/failover_e2e.py
                     --node $<TARGET_FILE:oeme-node>
                     --config $<TARGET_FILE:oeme-config>
                     --load $<TARGET_FILE:oeme-load>)
    set_tests_properties(failover_e2e PROPERTIES LABELS "system;slow" RUN_SERIAL TRUE TIMEOUT 600)
endif()

if(Python3_Interpreter_FOUND)
    add_test(NAME soak_check
             COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/soak_check_test.py
                     --script ${PROJECT_SOURCE_DIR}/bench/scripts/soak-check.py)
    set_tests_properties(soak_check PROPERTIES LABELS "system" TIMEOUT 120)
endif()

if(Python3_Interpreter_FOUND)
    add_test(NAME sbom
             COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/sbom_test.py
                     --script ${PROJECT_SOURCE_DIR}/tools/release/sbom.py)
    set_tests_properties(sbom PROPERTIES LABELS "system" TIMEOUT 60)
endif()

if(Python3_Interpreter_FOUND AND TARGET oeme-node)
    add_test(NAME node_check
             COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/node_check_test.py
                     --node $<TARGET_FILE:oeme-node>)
    set_tests_properties(node_check PROPERTIES LABELS "system" TIMEOUT 60)
endif()
