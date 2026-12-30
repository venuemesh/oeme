# SPDX-License-Identifier: Apache-2.0

add_library(oeme_gateway)
add_library(oeme::gateway ALIAS oeme_gateway)

target_sources(oeme_gateway
    PRIVATE
        sessions.cpp
        trade_history.cpp
        answer_queue.cpp
        dispatch.cpp
        gateway.cpp
        feed.cpp
        proxy_header.cpp
    PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include
        FILES
            include/oeme/gateway/sessions.hpp
            include/oeme/gateway/trade_history.hpp
            include/oeme/gateway/router.hpp
            include/oeme/gateway/dispatch.hpp
            include/oeme/gateway/answer_queue.hpp
            include/oeme/gateway/gateway.hpp
            include/oeme/gateway/gateway_harness.hpp
            include/oeme/gateway/feed.hpp
            include/oeme/gateway/proxy_header.hpp)

target_link_libraries(oeme_gateway
    PUBLIC
        oeme::core
        oeme::wire
    PRIVATE
        oeme::project_warnings)
