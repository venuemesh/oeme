# SPDX-License-Identifier: Apache-2.0
set(oeme_fuzz_targets book_differential_fuzz decode_fuzz command_fuzz
    snapshot_read_fuzz replication_decode_fuzz journal_read_fuzz
    order_entry_fuzz proxy_header_fuzz feed_wire_fuzz admin_wire_fuzz
    replication_message_fuzz gateway_session_fuzz)

set(oeme_fuzz_libraries_order_entry_fuzz oeme::wire)
set(oeme_fuzz_libraries_proxy_header_fuzz oeme::gateway)
set(oeme_fuzz_libraries_feed_wire_fuzz oeme::wire)
set(oeme_fuzz_libraries_admin_wire_fuzz oeme::app)
set(oeme_fuzz_libraries_replication_message_fuzz oeme::wire)
set(oeme_fuzz_libraries_gateway_session_fuzz oeme::gateway)

foreach(target IN LISTS oeme_fuzz_targets)
    if(OEME_BUILD_FUZZERS)
        add_executable(${target} ${target}.cpp)
        target_compile_options(${target} PRIVATE -fsanitize=fuzzer)
        target_link_options(${target} PRIVATE -fsanitize=fuzzer)
    else()
        add_executable(${target} ${target}.cpp fuzz_driver.cpp)
    endif()
    target_link_libraries(${target} PRIVATE oeme::core ${oeme_fuzz_libraries_${target}}
                                            oeme::project_warnings)
endforeach()

if(NOT OEME_BUILD_FUZZERS)
    set(oeme_fuzz_random_book_differential_fuzz 4000)
    set(oeme_fuzz_random_decode_fuzz 20000)
    set(oeme_fuzz_random_command_fuzz 2000)
    set(oeme_fuzz_random_snapshot_read_fuzz 20000)
    set(oeme_fuzz_random_replication_decode_fuzz 20000)
    set(oeme_fuzz_random_journal_read_fuzz 2000)
    set(oeme_fuzz_random_order_entry_fuzz 20000)
    set(oeme_fuzz_random_proxy_header_fuzz 20000)
    set(oeme_fuzz_random_feed_wire_fuzz 20000)
    set(oeme_fuzz_random_admin_wire_fuzz 5000)
    set(oeme_fuzz_random_replication_message_fuzz 20000)
    set(oeme_fuzz_random_gateway_session_fuzz 2000)
    foreach(target IN LISTS oeme_fuzz_targets)
        string(REGEX REPLACE "_fuzz$" "" name ${target})
        file(GLOB regressions CONFIGURE_DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/regressions/${name}/*)
        file(GLOB seeds CONFIGURE_DEPENDS ${PROJECT_SOURCE_DIR}/test/fuzz/corpus/${name}/*)
        add_test(NAME ${target}
                 COMMAND ${target} --random ${oeme_fuzz_random_${target}} --seed 1
                         ${regressions} ${seeds})
    endforeach()
    # Abort on a sanitizer finding, so that the driver names the input that caused it.
    set_tests_properties(${oeme_fuzz_targets} PROPERTIES
        ENVIRONMENT "ASAN_OPTIONS=abort_on_error=1;UBSAN_OPTIONS=abort_on_error=1:print_stacktrace=1")
    # Under sanitizers these two outlast the presets' 300 s limit (command_fuzz up to ~650 s).
    if(OEME_ENABLE_SANITIZERS OR OEME_ENABLE_TSAN)
        set_tests_properties(command_fuzz PROPERTIES TIMEOUT 1500)
        set_tests_properties(book_differential_fuzz PROPERTIES TIMEOUT 900)
    endif()
endif()
