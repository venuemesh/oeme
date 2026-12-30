# SPDX-License-Identifier: Apache-2.0

add_library(oeme_app)
add_library(oeme::app ALIAS oeme_app)

target_sources(oeme_app
    PRIVATE
        admin.cpp
        futures_desk.cpp
        host_check.cpp
        lifecycle_log.cpp
        live_settings.cpp
        systemd.cpp
        witness.cpp
        node.cpp
    PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include
        FILES
            include/oeme/app/admin.hpp
            include/oeme/app/futures_desk.hpp
            include/oeme/app/host_check.hpp
            include/oeme/app/lifecycle_log.hpp
            include/oeme/app/live_settings.hpp
            include/oeme/app/systemd.hpp
            include/oeme/app/witness.hpp
            include/oeme/app/node.hpp)

target_link_libraries(oeme_app
    PUBLIC
        oeme::config
        oeme::gateway
        oeme::core
    PRIVATE
        oeme::project_warnings)

add_executable(oeme-node oeme_node.cpp)
target_link_libraries(oeme-node PRIVATE oeme::app oeme::project_warnings)
if(OEME_INSTALL)
    include(GNUInstallDirs)
    install(TARGETS oeme-node RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}")
    install(FILES "${PROJECT_SOURCE_DIR}/deploy/node/oeme-node.service"
            DESTINATION "${CMAKE_INSTALL_DATADIR}/oeme/systemd")
    install(PROGRAMS "${PROJECT_SOURCE_DIR}/deploy/node/archive-copy.sh"
                     "${PROJECT_SOURCE_DIR}/deploy/node/restore.sh"
            DESTINATION "${CMAKE_INSTALL_DATADIR}/oeme/scripts")
    install(DIRECTORY "${PROJECT_SOURCE_DIR}/deploy/config/"
            DESTINATION "${CMAKE_INSTALL_DATADIR}/oeme/config")
endif()
