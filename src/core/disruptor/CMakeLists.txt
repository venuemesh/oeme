# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(disruptor
    SOURCES
        sequencer.cpp
        sequence_barrier.cpp
    HEADERS
        ring_buffer.hpp
        sequence.hpp
        sequence_barrier.hpp
        sequencer.hpp
        wait_monitor.hpp
    DEPENDS
        oeme::model)
