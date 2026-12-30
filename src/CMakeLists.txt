# SPDX-License-Identifier: Apache-2.0
add_subdirectory(core)
add_subdirectory(config)
add_subdirectory(wire)
add_subdirectory(gateway)
add_subdirectory(client)
add_subdirectory(app)
add_subdirectory(journal)
if(OEME_DPDK)
    add_subdirectory(dpdk)
endif()

# Last: every library it installs must exist by now.
if(OEME_INSTALL)
    include(Install)
endif()
