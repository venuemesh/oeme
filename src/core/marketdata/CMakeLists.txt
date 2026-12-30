# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(marketdata
    SOURCES
        feed_id_map.cpp
        market_data_engine.cpp
        market_data_journal.cpp
    HEADERS
        feed_id_map.hpp
        market_data_engine.hpp
        market_data_journal.hpp
    DEPENDS
        oeme::model)
