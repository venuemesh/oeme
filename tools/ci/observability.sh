#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Checks the alerts and dashboards against the node's metric names and, with promtool on PATH
# (the dev image has none), the rules and their unit tests. Run: tools/ci/observability.sh
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PROM="${ROOT}/deploy/observability/prometheus"
failed=0

echo "== metric names"
python3 "${ROOT}/tools/ci/metric_names.py" || failed=1

echo "== promtool"
if command -v promtool > /dev/null 2>&1; then
    promtool check rules "${PROM}"/rules/*.yml || failed=1
    promtool test rules "${PROM}"/tests/*.test.yml || failed=1
else
    echo "  skipped: no promtool on PATH. deploy/observability/check.sh runs the rules' unit tests"
    echo "  in Prometheus's image; or put promtool on PATH."
fi

exit "$failed"
