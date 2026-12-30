#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# dpdk-port.sh take|give IF PCI -- move a NIC port to vfio-pci for DPDK, or give it back to r8169.
# As root, e.g. dpdk-port.sh take enp3s0 0000:03:00.0; give also removes a killed process's pages.
set -u
IF=$2
PCI=$3
if [ "$1" = take ]; then
    echo 512 > /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages
    modprobe vfio-pci
    nmcli dev set "$IF" managed no 2>/dev/null
    ip link set "$IF" down 2>/dev/null
    dpdk-devbind.py --force -b vfio-pci "$PCI" >/dev/null
    dpdk-devbind.py -s | grep "$PCI" | head -1
else
    dpdk-devbind.py -u "$PCI" 2>/dev/null
    dpdk-devbind.py -b r8169 "$PCI" 2>/dev/null
    sleep 2
    nmcli dev set "$IF" managed yes 2>/dev/null
    nmcli -w 15 dev connect "$IF" >/dev/null 2>&1
    rm -f /dev/hugepages/rtemap_*
    echo 0 > /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages
    sleep 2
    ip -br addr show "$IF"
fi
