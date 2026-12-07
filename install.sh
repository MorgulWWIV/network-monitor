#!/bin/bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
DIR=$(pwd -P)
USER_NAME=$(id -un)
if [[ $EUID == 0 ]]; then echo 'Run as your regular user, not root.'; exit 1; fi
if [[ ! $DIR =~ ^/[a-zA-Z0-9_./-]+$ || ! $USER_NAME =~ ^[a-zA-Z0-9_-]+$ ]]; then echo 'Use a directory without spaces or special characters.'; exit 1; fi
command -v ping >/dev/null || { echo 'Install iputils-ping first.'; exit 1; }
/usr/bin/python3 -c 'import sys; assert sys.version_info >= (3,7), "Python 3.7+ required"'
/usr/bin/python3 -m py_compile network_monitor.py
if [[ ! -e devices.json ]]; then cp devices.example.json devices.json; fi
if [[ ! -e alerts.json ]]; then cp alerts.example.json alerts.json; fi
chmod 600 alerts.json
if [[ -e .gmail-app-password ]]; then chmod 600 .gmail-app-password; fi
if sudo test -e /etc/systemd/system/network-monitor.service; then
  read -r -p 'Existing network-monitor service found. Replace its definition? [y/N] ' answer
  [[ $answer == y || $answer == Y ]] || exit 1
fi
sed -e "s|@USER@|$USER_NAME|g" -e "s|@DIR@|$DIR|g" network-monitor.service | sudo tee /etc/systemd/system/network-monitor.service >/dev/null
sudo systemctl daemon-reload
sudo systemctl enable network-monitor
sudo systemctl restart network-monitor
sudo systemctl --no-pager status network-monitor
