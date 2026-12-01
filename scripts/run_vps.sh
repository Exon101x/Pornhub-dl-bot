#!/usr/bin/env bash
set -euo pipefail
INSTALL_DIR="${1:-/opt/Pornhub-dl-bot}"
SCRIPT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

if [[ $EUID -ne 0 ]]; then
  echo "Please run as root: sudo bash scripts/run_vps.sh"
  exit 1
fi

apt-get update && apt-get install -y python3 python3-venv python3-pip ffmpeg gcc libjpeg62-turbo-dev zlib1g-dev

if [[ "$SCRIPT_DIR" != "$INSTALL_DIR" ]]; then
  mkdir -p "$INSTALL_DIR"
  cp -r "$SCRIPT_DIR/." "$INSTALL_DIR/"
fi

cd "$INSTALL_DIR"
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt

if [[ ! -f .env ]]; then
  cp .env.example .env
  echo "Created $INSTALL_DIR/.env — edit it with your credentials before starting the service."
fi

sed "s|/opt/Pornhub-dl-bot|$INSTALL_DIR|g" scripts/pornhub-bot.service > /etc/systemd/system/pornhub-bot.service
systemctl daemon-reload
systemctl enable pornhub-bot
echo "Service installed. Edit $INSTALL_DIR/.env then run: sudo systemctl restart pornhub-bot"
