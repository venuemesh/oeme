# SPDX-License-Identifier: Apache-2.0

add_library(oeme_journal_tool)
add_library(oeme::journal_tool ALIAS oeme_journal_tool)

target_sources(oeme_journal_tool
    PRIVATE
        journal_tool.cpp
    PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include
        FILES
            include/oeme/journal/journal_tool.hpp)

target_link_libraries(oeme_journal_tool
    PUBLIC
        oeme::core
    PRIVATE
        oeme::config
        oeme::project_warnings)

add_executable(oeme-journal oeme_journal.cpp)
target_link_libraries(oeme-journal PRIVATE oeme::journal_tool oeme::project_warnings)
if(OEME_INSTALL)
    include(GNUInstallDirs)
    install(TARGETS oeme-journal RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}")
endif()
