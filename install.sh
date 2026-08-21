#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SERVICE_FILE="$SCRIPT_DIR/hermes-router.service"
TARGET="/etc/systemd/system/hermes-router.service"

if [ "$(id -u)" -ne 0 ]; then
    echo "Error: run as root (sudo bash install.sh)" >&2
    exit 1
fi

cp "$SERVICE_FILE" "$TARGET"
systemctl daemon-reload
systemctl enable hermes-router.service
systemctl start hermes-router.service
echo "hermes-router.service installed and started"
