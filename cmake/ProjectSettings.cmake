# SPDX-License-Identifier: Apache-2.0

include(CheckIPOSupported)

add_library(oeme_project_warnings INTERFACE)
add_library(oeme::project_warnings ALIAS oeme_project_warnings)

set(_warnings
    -Wall
    -Wextra
    -Wpedantic
    -Wshadow
    -Wnon-virtual-dtor
    -Wold-style-cast
    -Wcast-align
    -Wcast-qual
    -Wunused
    -Woverloaded-virtual
    -Wconversion
    -Wsign-conversion
    -Wdouble-promotion
    -Wfloat-equal
    -Wformat=2
    -Wimplicit-fallthrough)

# -Wdouble-promotion, -Wfloat-equal: no floating point in the core, determinism depends on it.

if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    list(APPEND _warnings
        -Wmisleading-indentation
        -Wduplicated-cond
        -Wduplicated-branches
        -Wlogical-op
        -Wuseless-cast)
endif()

if(OEME_WARNINGS_AS_ERRORS)
    list(APPEND _warnings -Werror)
endif()

target_compile_options(oeme_project_warnings INTERFACE ${_warnings})

add_library(oeme_core_options INTERFACE)
add_library(oeme::core_options ALIAS oeme_core_options)

# Core only: the tests keep RTTI, GoogleTest's matchers use it.
target_compile_options(oeme_core_options INTERFACE -fno-rtti)

# Core only: at -O3 g++ reports false null dereferences through inlined gtest ASSERT_*, and a
# test's own -Wno-null-dereference loses, since CMake puts interface options after the target's.
target_compile_options(oeme_core_options INTERFACE -Wnull-dereference)

# Wrapping overflow everywhere but the sanitizer build, where UBSan must still see it. Its own
# target, linked PUBLIC: inline core code compiled into other targets needs the same rule.
add_library(oeme_wrapv INTERFACE)
add_library(oeme::wrapv ALIAS oeme_wrapv)
if(OEME_ENABLE_SANITIZERS)
    set(OEME_WRAPV_ACTIVE OFF)
else()
    set(OEME_WRAPV_ACTIVE ON)
    target_compile_options(oeme_wrapv INTERFACE -fwrapv)
endif()

add_library(oeme_sanitizers INTERFACE)
add_library(oeme::sanitizers ALIAS oeme_sanitizers)

if(OEME_ENABLE_SANITIZERS)
    target_compile_options(oeme_sanitizers INTERFACE
        -fsanitize=address,undefined
        -fno-omit-frame-pointer
        -fno-sanitize-recover=all)
    target_link_options(oeme_sanitizers INTERFACE
        -fsanitize=address,undefined)
endif()

if(OEME_ENABLE_TSAN)
    target_compile_options(oeme_sanitizers INTERFACE
        -fsanitize=thread
        -fno-omit-frame-pointer)
    target_link_options(oeme_sanitizers INTERFACE
        -fsanitize=thread)
endif()

# -g emits no different instructions; release images keep the symbols beside the stripped binary.
if(OEME_DEBUG_INFO)
    add_compile_options(-g)
endif()

# Not with sanitizers: ASan's interceptors and _FORTIFY_SOURCE's checked calls wrap the same calls.
set(OEME_HARDENING_ACTIVE OFF)
if(OEME_HARDENING
   AND CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo|MinSizeRel)$"
   AND NOT OEME_ENABLE_SANITIZERS AND NOT OEME_ENABLE_TSAN AND NOT OEME_BUILD_FUZZERS)
    include(CheckCXXCompilerFlag)
    include(CheckLinkerFlag)
    set(OEME_HARDENING_ACTIVE ON)
    set(_hardening "")

    if(OEME_HARDENING_STACK_PROTECTOR)
        list(APPEND _hardening -fstack-protector-strong)
    endif()

    if(OEME_HARDENING_FORTIFY)
        # -U first: Ubuntu's compilers predefine a level, and redefining it warns (an error here).
        if((CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 12)
           OR (CMAKE_CXX_COMPILER_ID MATCHES "Clang" AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 9))
            set(OEME_FORTIFY_LEVEL 3)
        else()
            set(OEME_FORTIFY_LEVEL 2)
        endif()
        list(APPEND _hardening -U_FORTIFY_SOURCE -D_FORTIFY_SOURCE=${OEME_FORTIFY_LEVEL})
    endif()

    if(OEME_HARDENING_STACK_CLASH)
        check_cxx_compiler_flag(-fstack-clash-protection OEME_HAS_STACK_CLASH)
        if(OEME_HAS_STACK_CLASH)
            list(APPEND _hardening -fstack-clash-protection)
        endif()
    endif()

    if(OEME_HARDENING_CF_PROTECTION AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64|i.86)$")
        list(APPEND _hardening -fcf-protection=full)
    endif()

    add_compile_options(${_hardening})

    check_linker_flag(CXX "LINKER:-z,relro,-z,now" OEME_HAS_RELRO_NOW)
    if(OEME_HAS_RELRO_NOW)
        add_link_options("LINKER:-z,relro,-z,now")
    endif()

    if(OEME_HARDENING_PIE STREQUAL "ON")
        include(CheckPIESupported)
        check_pie_supported()
        set(CMAKE_POSITION_INDEPENDENT_CODE ON)
    elseif(OEME_HARDENING_PIE STREQUAL "OFF")
        set(CMAKE_POSITION_INDEPENDENT_CODE OFF)
        add_compile_options(-fno-pie)
        add_link_options(-no-pie)
    elseif(NOT OEME_HARDENING_PIE STREQUAL "DEFAULT")
        message(FATAL_ERROR "OEME_HARDENING_PIE is DEFAULT, ON or OFF, not ${OEME_HARDENING_PIE}")
    endif()
endif()

set(OEME_LTO_ACTIVE OFF)

if(OEME_ENABLE_LTO AND CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo|MinSizeRel)$")
    check_ipo_supported(RESULT _ipo_ok OUTPUT _ipo_why)
    if(_ipo_ok)
        set(OEME_LTO_ACTIVE ON)

        # clang LTO objects are bitcode: GNU ld needs the LLVMgold plugin, which the image lacks.
        if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            find_program(OEME_LLD NAMES ld.lld-19 ld.lld)
            if(OEME_LLD)
                add_link_options(-fuse-ld=lld)
            else()
                message(WARNING "clang LTO without lld: static libraries will not link")
            endif()
        endif()
    else()
        message(WARNING "LTO requested but unavailable: ${_ipo_why}")
    endif()
endif()

set(OEME_PGO "OFF" CACHE STRING "Profile-guided optimisation: OFF, GENERATE or USE")
set_property(CACHE OEME_PGO PROPERTY STRINGS OFF GENERATE USE)
set(OEME_PGO_PROFILE "" CACHE FILEPATH
    "clang: the merged .profdata OEME_PGO=USE builds from; g++: the folder the counts go to and come from")

if(NOT OEME_PGO STREQUAL "OFF" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    if(OEME_PGO_PROFILE STREQUAL "")
        message(FATAL_ERROR "OEME_PGO with g++ needs OEME_PGO_PROFILE, the folder for the counts")
    endif()
    if(OEME_PGO STREQUAL "GENERATE")
        # Atomic counters: the stages run on their own threads, and torn counts mislead USE.
        add_compile_options(-fprofile-generate=${OEME_PGO_PROFILE} -fprofile-update=atomic
                            -fprofile-prefix-path=${CMAKE_BINARY_DIR})
        add_link_options(-fprofile-generate=${OEME_PGO_PROFILE})
    elseif(OEME_PGO STREQUAL "USE")
        if(NOT IS_DIRECTORY "${OEME_PGO_PROFILE}")
            message(FATAL_ERROR "OEME_PGO=USE with g++ needs OEME_PGO_PROFILE, a folder of .gcda")
        endif()
        # Partial training: code the training never ran is optimised as usual, not for size.
        add_compile_options(-fprofile-use=${OEME_PGO_PROFILE} -fprofile-partial-training
                            -fprofile-prefix-path=${CMAKE_BINARY_DIR} -Wno-missing-profile)
    else()
        message(FATAL_ERROR "OEME_PGO is OFF, GENERATE or USE, not ${OEME_PGO}")
    endif()
elseif(NOT OEME_PGO STREQUAL "OFF")
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        message(FATAL_ERROR "OEME_PGO is wired for clang's and g++'s profiles only")
    endif()
    if(OEME_PGO STREQUAL "GENERATE")
        add_compile_options(-fprofile-instr-generate)
        add_link_options(-fprofile-instr-generate)
    elseif(OEME_PGO STREQUAL "USE")
        if(NOT EXISTS "${OEME_PGO_PROFILE}")
            message(FATAL_ERROR "OEME_PGO=USE needs OEME_PGO_PROFILE, a merged .profdata")
        endif()
        # A profile from slightly different code is still mostly right; neither case is an error.
        add_compile_options(-fprofile-instr-use=${OEME_PGO_PROFILE}
                            -Wno-profile-instr-unprofiled
                            -Wno-profile-instr-out-of-date)
    else()
        message(FATAL_ERROR "OEME_PGO is OFF, GENERATE or USE, not ${OEME_PGO}")
    endif()
endif()

# Per target, not global, so a target can opt out where a profile shows LTO hurts it.
function(oeme_apply_lto target)
    if(OEME_LTO_ACTIVE)
        set_property(TARGET ${target} PROPERTY INTERPROCEDURAL_OPTIMIZATION ON)
    endif()
endfunction()
