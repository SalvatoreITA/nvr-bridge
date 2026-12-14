#!/usr/bin/env bash
# nvr-bridge installer · Salvatore Lentini · DomHouse.it
set -euo pipefail
cd "$(dirname "$0")"

[ "$(id -u)" -eq 0 ] || { echo "Esegui come root"; exit 1; }
DIR=/opt/nvr-bridge

if ! systemctl is-active --quiet nvr-bridge 2>/dev/null; then
  if ss -tlnp | grep -q ':25 '; then
    echo "ERRORE: la porta 25 e' gia' occupata:"
    ss -tlnp | grep ':25 '
    echo "Liberala (es. 'apt purge exim4*' o 'systemctl disable --now postfix') e rilancia."
    exit 1
  fi
fi

apt-get update -qq
apt-get install -y -qq python3-venv

install -d "$DIR" /var/lib/nvr-bridge
install -m 755 nvr_bridge.py "$DIR/"

[ -d "$DIR/venv" ] || python3 -m venv "$DIR/venv"
"$DIR/venv/bin/pip" install -q --upgrade pip
"$DIR/venv/bin/pip" install -q "aiosmtpd>=1.4" "paho-mqtt>=2.0"

if [ ! -f /etc/nvr-bridge.env ]; then
  install -m 600 nvr-bridge.env /etc/nvr-bridge.env
else
  echo "/etc/nvr-bridge.env esiste gia': non lo sovrascrivo"
fi

install -m 644 nvr-bridge.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable nvr-bridge >/dev/null
systemctl restart nvr-bridge
sleep 2
systemctl --no-pager --lines=15 status nvr-bridge
