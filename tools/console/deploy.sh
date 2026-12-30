#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Deploys the console, the binaries (BUILD, default build/pgo-use), scripts and observability to
# the bench hosts: deploy.sh [setup]. Env: H1, H2 (user@address), D2 (host 2's direct link), KEY.
set -euo pipefail
H1=${H1:?set H1: the ssh target of host 1, as user@address}
H2=${H2:?set H2: the ssh target of host 2, as user@address}
D2=${D2:?set D2: host 2 on the direct link}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
BUILD=${BUILD:-build/pgo-use}
SSH=(-i "$KEY" -o BatchMode=yes)
on1() { ssh -n "${SSH[@]}" "$H1" "$@"; }
on2() { ssh -n "${SSH[@]}" "$H2" "$@"; }
PROGRAMS=(oeme_bench oeme-node oeme-config oeme-load oeme_failover)
PARTS=(bench/scripts bench/scenarios deploy/observability tools/console)

if [ "${1:-}" = setup ]; then
    for part in tools/console bench/scripts; do
        tar -c "$part" | ssh "${SSH[@]}" "$H1" "mkdir -p console/tree && tar -x -C console/tree"
    done
    tar -c tools/console | ssh "${SSH[@]}" "$H2" "mkdir -p console/tree && tar -x -C console/tree"
    on1 "console/tree/tools/console/setup-host.sh console"
    on2 "console/tree/tools/console/setup-host.sh peer"
    # Host 1's key on both hosts (itself too: the scripts reach host 1 by ssh as well).
    pub=$(on1 "cat ~/.ssh/id_ed25519.pub")
    for on in on1 on2; do
        $on "grep -qxF '$pub' ~/.ssh/authorized_keys 2>/dev/null || echo '$pub' >> ~/.ssh/authorized_keys"
    done
    for target in "$H1" "$H2"; do
        on1 "ssh -n -i ~/.ssh/id_ed25519 -o BatchMode=yes -o StrictHostKeyChecking=accept-new $target true"
    done
    echo "set up. Now copy tools/console/console.example.toml to ~/console/console.toml on host 1,"
    echo "give it the hosts' addresses, and run tools/console/deploy.sh."
    exit 0
fi

for on in on1 on2; do
    if $on "pgrep -x oeme-node > /dev/null || pgrep -x oeme_bench > /dev/null"; then
        echo "a node or a benchmark runs on $($on hostname): deploy later"
        exit 1
    fi
done

files=()
for p in "${PROGRAMS[@]}"; do
    f=$(find "$BUILD" -type f -name "$p" 2> /dev/null | head -1)
    [ -n "$f" ] || { echo "no $p in $BUILD"; exit 1; }
    files+=("$f")
done
# By name, as they lie in console/bin.
for f in "${files[@]}"; do
    echo "$(sha256sum < "$f" | cut -d' ' -f1)  $(basename "$f")"
done > build/console-binaries.sha256
for host in "$H1" "$H2"; do
    ssh -n "${SSH[@]}" "$host" "mkdir -p console/bin"
    scp -q "${SSH[@]}" "${files[@]}" build/console-binaries.sha256 "$host:console/bin/"
    # From a workstation whose files carry no mode (Windows), the copies arrive not executable.
    ssh -n "${SSH[@]}" "$host" "cd console/bin && chmod +x ${PROGRAMS[*]} && sha256sum -c --quiet console-binaries.sha256"
    # The two-host scripts run their programs from DIR/bin: the console's binaries.
    ssh -n "${SSH[@]}" "$host" 'for d in dday e2e; do mkdir -p $d; \
        if [ -d $d/bin ] && [ ! -L $d/bin ]; then mv $d/bin $d/bin.old-$(date +%Y%m%d%H%M%S); fi; \
        ln -sfn ~/console/bin $d/bin; done'
done

# The tree in place: Prometheus's container has its folder mounted, so it is not replaced.
# Not a .env of the workstation's: host 1 keeps its own Grafana password.
tar -c --exclude=deploy/observability/.env "${PARTS[@]}" | ssh "${SSH[@]}" "$H1" "mkdir -p console/tree && tar -x -C console/tree"
on1 "cd console/tree/deploy/observability/prometheus/targets && echo '[]' > oeme.yml && \
    printf -- '- targets: [node-exporter:9100]\n  labels: {host: host 1}\n' > node.yml && \
    printf -- '- targets: [$D2:9110]\n  labels: {host: host 2}\n' > node-bench.yml"
if ! on1 "[ -f console/console.toml ]"; then
    echo "host 1 has no ~/console/console.toml: copy tools/console/console.example.toml there and edit it"
    exit 1
fi
# Grafana reads the password from the environment only when it makes its database, so an older
# one is reset to it. Prometheus runs without the lifecycle API: SIGHUP reloads it.
ssh "${SSH[@]}" "$H1" bash -s << 'REMOTE'
set -euo pipefail
cd console/tree/deploy/observability
made=0
if ! grep -q '^GRAFANA_ADMIN_PASSWORD=.' .env 2> /dev/null; then
    (umask 077; python3 -c 'import secrets; print("GRAFANA_ADMIN_PASSWORD=" + secrets.token_urlsafe(24))' > .env)
    made=1
fi
COMPOSE=(docker compose -f docker-compose.yml -f ../../tools/console/compose.bench.yml --profile host)
"${COMPOSE[@]}" up -d
sleep 2
"${COMPOSE[@]}" kill -s SIGHUP prometheus > /dev/null
if [ "$made" = 1 ]; then
    sleep 5
    "${COMPOSE[@]}" exec -T grafana grafana cli admin reset-admin-password \
        "$(sed -n 's/^GRAFANA_ADMIN_PASSWORD=//p' .env)" > /dev/null
    echo "Grafana: user admin, the password in ~/console/tree/deploy/observability/.env on host 1"
fi
REMOTE
on1 "sudo systemctl enable oeme-console@\$(id -un) > /dev/null 2>&1; sudo systemctl restart oeme-console@\$(id -un)"
port=$(on1 "python3 -c 'import tomllib,os; c=tomllib.load(open(os.path.expanduser(\"~/console/console.toml\"),\"rb\"))[\"console\"]; print(c.get(\"port\", 8088))'")
echo "the console (bench only, no authentication), through an SSH tunnel:"
echo "  ssh -i $KEY -L $port:127.0.0.1:$port -L 3000:127.0.0.1:3000 $H1"
echo "  then http://127.0.0.1:$port/ (Grafana at http://127.0.0.1:3000)"
