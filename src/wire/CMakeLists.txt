# SPDX-License-Identifier: Apache-2.0

add_library(oeme_wire)
add_library(oeme::wire ALIAS oeme_wire)

target_sources(oeme_wire
    PRIVATE
        login_proof.cpp
        result_names.cpp
    PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include
        FILES
            include/oeme/wire/frame.hpp
            include/oeme/wire/order_entry.hpp
            include/oeme/wire/feed.hpp
            include/oeme/wire/admin.hpp)

target_link_libraries(oeme_wire PRIVATE oeme::common oeme::project_warnings)
