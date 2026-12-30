# SPDX-License-Identifier: Apache-2.0

add_library(oeme_client)
add_library(oeme::client ALIAS oeme_client)

target_sources(oeme_client
    PRIVATE
        client.cpp
    PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include
        FILES
            include/oeme/client/client.hpp
            include/oeme/client/order_ids.hpp)

target_link_libraries(oeme_client
    PUBLIC
        oeme::wire
    PRIVATE
        oeme::project_warnings)

add_executable(oeme-client oeme_client.cpp)
target_link_libraries(oeme-client PRIVATE oeme::client oeme::project_warnings)
if(OEME_INSTALL)
    include(GNUInstallDirs)
    install(TARGETS oeme-client RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}")
endif()
