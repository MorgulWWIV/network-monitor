#!/bin/bash
set -euo pipefail
read -r -p 'Remove the network-monitor systemd service? Data and configuration will remain. [y/N] ' answer
[[ $answer == y || $answer == Y ]] || exit 0
sudo systemctl disable --now network-monitor.service
sudo rm -f /etc/systemd/system/network-monitor.service
sudo systemctl daemon-reload
