# SPDX-License-Identifier: Apache-2.0

add_library(oeme_config)
add_library(oeme::config ALIAS oeme_config)

target_sources(oeme_config
    PRIVATE
        table.cpp
        document.cpp
        settings.cpp
        config_file.cpp
        reference.cpp
        profile.cpp
    PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include
        FILES
            include/oeme/config/table.hpp
            include/oeme/config/row_builders.hpp
            include/oeme/config/document.hpp
            include/oeme/config/node_config.hpp
            include/oeme/config/settings.hpp
            include/oeme/config/config_file.hpp
            include/oeme/config/reference.hpp
            include/oeme/config/profile.hpp)

target_link_libraries(oeme_config
    PUBLIC
        oeme::core
    PRIVATE
        tomlplusplus::tomlplusplus
        oeme::project_warnings)

add_executable(oeme-config oeme_config.cpp)
target_link_libraries(oeme-config PRIVATE oeme::config oeme::client oeme::project_warnings)
if(OEME_INSTALL)
    include(GNUInstallDirs)
    install(TARGETS oeme-config RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}")
endif()
