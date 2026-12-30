# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(api
    SOURCES
        binary_commands.cpp
        binary_transfer.cpp
        money_check.cpp
        reports.cpp
    HEADERS
        binary_commands.hpp
        binary_transfer.hpp
        money_check.hpp
        reports.hpp
    DEPENDS
        oeme::model)
