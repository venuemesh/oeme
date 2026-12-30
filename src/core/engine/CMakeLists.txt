# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(engine
    SOURCES
        exchange_core.cpp
        config_fingerprint.cpp
    HEADERS
        config_fingerprint.hpp
        exchange_core.hpp
    DEPENDS
        oeme::risk
        oeme::matching)
