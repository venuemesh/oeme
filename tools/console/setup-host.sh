#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Once per bench host, what the scenario console needs. Run on the host itself, as the
# user who runs the benchmarks (passwordless sudo); deploy.sh runs it over ssh.
#
#   setup-host.sh console    host 1: Docker and compose for Prometheus and Grafana, the console's
#                            unit, the soak unit, an ssh key for the two-host scripts
#   setup-host.sh peer       host 2: the node exporter
#
set -euo pipefail

pin() {
    sudo mkdir -p "/etc/systemd/system/$1.d"
    printf '[Service]\nCPUAffinity=0-7\n' | sudo tee "/etc/systemd/system/$1.d/cpus.conf" > /dev/null
}

install_packages() {
    local missing=()
    for p in "$@"; do
        dpkg -s "$p" > /dev/null 2>&1 || missing+=("$p")
    done
    if [ ${#missing[@]} -gt 0 ]; then
        sudo apt-get update -qq
        sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends "${missing[@]}"
    fi
}

case ${1:-} in
console)
    install_packages docker.io docker-compose-v2 nvme-cli python3
    pin docker.service
    pin containerd.service
    sudo systemctl daemon-reload
    sudo systemctl restart containerd docker
    sudo usermod -aG docker "$(id -un)"
    here=$(cd "$(dirname "$0")" && pwd)
    sudo install -m 0644 "$here/oeme-console@.service" /etc/systemd/system/oeme-console@.service
    "$here/../../bench/scripts/soak.sh" install
    sudo systemctl daemon-reload
    mkdir -p ~/console/bin ~/console/runs ~/console/scenarios
    if [ ! -f ~/.ssh/id_ed25519 ]; then
        ssh-keygen -q -t ed25519 -N '' -C "oeme-console@$(hostname)" -f ~/.ssh/id_ed25519
    fi
    echo "public key: $(cat ~/.ssh/id_ed25519.pub)"
    echo "the console listens on 127.0.0.1; open it through ssh -L 8088:127.0.0.1:8088 $(id -un)@$(hostname)"
    ;;
peer)
    install_packages prometheus-node-exporter nvme-cli
    pin prometheus-node-exporter.service
    # Not 9100: the node's replication port, which a standby takes on promotion (d-day.sh, e2e.sh).
    sudo sed -i 's|^ARGS=.*|ARGS="--web.listen-address=:9110"|' /etc/default/prometheus-node-exporter
    sudo systemctl daemon-reload
    sudo systemctl enable --now prometheus-node-exporter
    sudo systemctl restart prometheus-node-exporter
    mkdir -p ~/console/bin
    ;;
*)
    sed -n '4,10p' "$0"
    exit 2
    ;;
esac
echo "set up: $1"
