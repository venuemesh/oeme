# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(matching
    SOURCES
        matching_engine_router.cpp
    HEADERS
        matching_engine_router.hpp
        move_restrictions.hpp
    DEPENDS
        oeme::api
        oeme::book
        oeme::persistence)
