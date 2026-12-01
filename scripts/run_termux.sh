#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
pkg update -y && pkg install -y python ffmpeg libjpeg-turbo zlib || true
python3 run.py
