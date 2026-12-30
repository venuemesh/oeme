# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(risk
    SOURCES
        risk_engine.cpp
        user_profile_service.cpp
        user_profile_store.cpp
        symbol_specification_provider.cpp
    HEADERS
        risk_engine.hpp
        symbol_specification_provider.hpp
        user_profile_service.hpp
        user_profile_store.hpp
    DEPENDS
        oeme::api
        oeme::persistence)
