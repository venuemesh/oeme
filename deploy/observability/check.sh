#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Checks the configuration without bringing it up: promtool, the rules' tests, the metric names,
# the compose file, and that the dashboard is what make_dashboard.py makes.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

# Docker Desktop on Windows wants a Windows path for a bind mount; Git Bash gives a
# POSIX one, and would rewrite the container's paths too.
if command -v cygpath >/dev/null 2>&1; then
  PROM_DIR="$(cygpath -w "$HERE/prometheus")"
else
  PROM_DIR="$HERE/prometheus"
fi
export MSYS_NO_PATHCONV=1

PROMETHEUS_IMAGE="$(sed -n 's/^ *image: *\(prom\/prometheus:[^ ]*\).*/\1/p' docker-compose.yml)"

echo "== promtool: configuration"
docker run --rm --entrypoint promtool --volume "${PROM_DIR}:/etc/prometheus:ro" "$PROMETHEUS_IMAGE" \
  check config /etc/prometheus/prometheus.yml

echo "== promtool: rules"
docker run --rm --entrypoint sh --volume "${PROM_DIR}:/etc/prometheus:ro" "$PROMETHEUS_IMAGE" \
  -c 'promtool check rules /etc/prometheus/rules/*.yml'

echo "== promtool: the rules' unit tests"
docker run --rm --entrypoint sh --volume "${PROM_DIR}:/etc/prometheus:ro" "$PROMETHEUS_IMAGE" \
  -c 'promtool test rules /etc/prometheus/tests/*.test.yml'

echo "== metric names the rules and the dashboard use, against the node's sources"
METRIC_PYTHON=""
for candidate in python3 python; do
  if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c "" >/dev/null 2>&1; then
    METRIC_PYTHON="$candidate"
    break
  fi
done
if [ -n "$METRIC_PYTHON" ]; then
  "$METRIC_PYTHON" ../../tools/ci/metric_names.py
else
  echo "  skipped: no Python"
fi

echo "== amtool: Alertmanager's configuration"
ALERTMANAGER_IMAGE="$(sed -n 's/^ *image: *\(prom\/alertmanager:[^ ]*\).*/\1/p' docker-compose.yml)"
docker run --rm --entrypoint amtool --volume "${PROM_DIR}:/etc/prometheus:ro" "$ALERTMANAGER_IMAGE" \
  check-config /etc/prometheus/alertmanager.yml

echo "== docker compose"
# Grafana's password is required to start, not to check the file: a stand-in when none is set.
GRAFANA_ADMIN_PASSWORD="${GRAFANA_ADMIN_PASSWORD:-not-needed-to-check}" \
  docker compose --profile host config --quiet && echo "  ok"

echo "== dashboard"
# The first Python that runs: on Windows `python3` may be a shortcut to the Store.
PYTHON=""
for candidate in python3 python; do
  if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c "" >/dev/null 2>&1; then
    PYTHON="$candidate"
    break
  fi
done
if [ -z "$PYTHON" ]; then
  echo "  no Python to make the dashboard with" >&2
  exit 1
fi
before="$(cat grafana/dashboards/oeme.json)"
"$PYTHON" grafana/make_dashboard.py >/dev/null
if [ "$before" != "$(cat grafana/dashboards/oeme.json)" ]; then
  echo "  grafana/dashboards/oeme.json was not what make_dashboard.py makes; it is now -- commit it" >&2
  exit 1
fi
echo "  ok"
