# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(node
    SOURCES
        standby.cpp
        metrics.cpp
        metrics_server.cpp
        jitter_monitor.cpp
        stall_watch.cpp
    HEADERS
        jitter_monitor.hpp
        metrics.hpp
        metrics_server.hpp
        stall_watch.hpp
        standby.hpp
    DEPENDS
        oeme::pipeline)

