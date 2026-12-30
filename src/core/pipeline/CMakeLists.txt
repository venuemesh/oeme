# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(pipeline
    SOURCES
        client_sessions.cpp
        pipelined_exchange_core.cpp
        core_clock.cpp
    HEADERS
        client_sessions.hpp
        core_clock.hpp
        core_counters.hpp
        event_return_queue.hpp
        pipeline_stages.hpp
        pipelined_exchange_core.hpp
        stage_trace.hpp
    DEPENDS
        oeme::engine
        oeme::replication)
