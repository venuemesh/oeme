# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(replication
    SOURCES
        replication.cpp
        replicator.cpp
        frame_link.cpp
        peer_auth.cpp
        seed.cpp
        shipper.cpp
    HEADERS
        frame_link.hpp
        peer_auth.hpp
        replication.hpp
        replication_clock.hpp
        replicator.hpp
        seed.hpp
        shipper.hpp
    DEPENDS
        oeme::api
        oeme::persistence
    # The key functions of the link, the endpoint and the frame port (../CMakeLists.txt says why).
    RTTI_SOURCES
        replication.cpp
        frame_link.cpp)
