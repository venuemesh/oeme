# SPDX-License-Identifier: Apache-2.0
oeme_add_test(replication_test
    replication_test.cpp
    replication_standby_test.cpp
    replication_link_test.cpp
    replication_snapshot_test.cpp
    replication_catchup_test.cpp
    replication_failover_test.cpp
    replication_auth_test.cpp)
oeme_add_test(replication_timing_test replication_timing_test.cpp)
oeme_add_test(frame_link_test frame_link_test.cpp)
