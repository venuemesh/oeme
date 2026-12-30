#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The image's health check: /livez on metrics.address/port of HEALTHCHECK_CONFIG must answer 200.
# HEALTHCHECK_ADDRESS and HEALTHCHECK_PORT, set, are asked instead of the file's values.
set -uo pipefail

config="${HEALTHCHECK_CONFIG:-/etc/oeme/node.toml}"
address="${HEALTHCHECK_ADDRESS:-}"
port="${HEALTHCHECK_PORT:-}"
if [[ -z "$address" || -z "$port" ]]; then
    if ! printed=$(oeme-config print "$config" 2>&1); then
        echo "healthcheck: $config: $printed" >&2
        exit 1
    fi
    section=
    file_address=
    file_port=
    while IFS= read -r line; do
        case "$line" in
            '['*']') section=$line ;;
            'address = '*) if [[ "$section" == '[metrics]' ]]; then file_address=${line#address = }; fi ;;
            'port = '*) if [[ "$section" == '[metrics]' ]]; then file_port=${line#port = }; fi ;;
        esac
    done <<< "$printed"
    file_address=${file_address//\"/}
    address=${address:-$file_address}
    port=${port:-$file_port}
fi
if [[ -z "$address" || "$address" == 0.0.0.0 ]]; then
    address=127.0.0.1
fi
if [[ -z "$port" || "$port" == 0 ]]; then
    echo "healthcheck: metrics.port is 0, so the node serves no /livez: run it with --no-healthcheck" >&2
    exit 1
fi

# Bash's /dev/tcp, so the image needs nothing installed for the check.
exec 3<>"/dev/tcp/${address}/${port}" || exit 1
printf 'GET /livez HTTP/1.0\r\n\r\n' >&3 || exit 1
read -r -t 2 status <&3 || exit 1
[[ "$status" == 'HTTP/1.1 200'* ]]
