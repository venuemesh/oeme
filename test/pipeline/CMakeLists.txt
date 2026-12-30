# SPDX-License-Identifier: Apache-2.0
oeme_add_test(event_return_queue_test event_return_queue_test.cpp)
oeme_add_test(pipeline_stages_test pipeline_stages_test.cpp)
oeme_add_test(pipelined_core_test
    pipelined_core_test.cpp
    pipelined_core_failure_test.cpp
    pipelined_core_margin_test.cpp)
oeme_add_test(shard_sequence_test shard_sequence_test.cpp)
oeme_add_test(stage_trace_test stage_trace_test.cpp)
oeme_add_test(core_counters_test core_counters_test.cpp)
oeme_add_test(core_clock_test core_clock_test.cpp)
oeme_add_test(client_sessions_test client_sessions_test.cpp)
oeme_add_test(affinity_test affinity_test.cpp)
