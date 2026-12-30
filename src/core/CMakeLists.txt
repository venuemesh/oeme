# SPDX-License-Identifier: Apache-2.0

function(oeme_add_core_module name)
    cmake_parse_arguments(PARSE_ARGV 1 arg "" "" "SOURCES;HEADERS;DEPENDS;RTTI_SOURCES")
    set(target oeme_${name})
    add_library(${target})
    add_library(oeme::${name} ALIAS ${target})

    list(TRANSFORM arg_HEADERS PREPEND include/oeme/core/${name}/)

    # HEADERS is what gets installed; the compiler never notices a header missing from it.
    file(GLOB_RECURSE present RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}
         CONFIGURE_DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/include/*.hpp)
    list(REMOVE_ITEM present ${arg_HEADERS})
    if(present)
        message(FATAL_ERROR "oeme_${name}: headers not in its HEADERS list: ${present}")
    endif()
    target_sources(${target}
        PRIVATE ${arg_SOURCES}
        PUBLIC
            FILE_SET HEADERS
            BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include
            FILES ${arg_HEADERS})

    target_link_libraries(${target}
        PUBLIC
            ${arg_DEPENDS}
            # PUBLIC: sanitizers must match across every object in the binary.
            oeme::sanitizers
            # PUBLIC: whatever compiles the core's inline code must wrap overflow the same way.
            oeme::wrapv
            Threads::Threads
        PRIVATE
            oeme::project_warnings
            # PRIVATE: -fno-rtti must not reach consumers; the tests need RTTI for GoogleTest.
            oeme::core_options)

    # Typeinfo is emitted only where the key function is; without -frtti there, UBSan's vptr check
    # fails to link. Per-source options come after interface ones, so this -frtti wins.
    if(arg_RTTI_SOURCES)
        set_source_files_properties(${arg_RTTI_SOURCES} PROPERTIES COMPILE_OPTIONS -frtti)
    endif()

    oeme_apply_lto(${target})
endfunction()

# Bottom to top: each module depends only on modules above it in this list.
set(oeme_core_modules
    common model disruptor book persistence api risk matching engine marketdata
    replication pipeline node)

foreach(module IN LISTS oeme_core_modules)
    add_subdirectory(${module})
endforeach()

add_library(oeme_core INTERFACE)
add_library(oeme::core ALIAS oeme_core)
# Top to bottom on the link line: the linker reads static libraries once, in order.
list(TRANSFORM oeme_core_modules PREPEND oeme:: OUTPUT_VARIABLE oeme_core_targets)
list(REVERSE oeme_core_targets)
target_link_libraries(oeme_core INTERFACE ${oeme_core_targets})

set(oeme_core_modules ${oeme_core_modules} PARENT_SCOPE)
