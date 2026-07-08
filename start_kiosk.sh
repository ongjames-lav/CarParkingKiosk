#!/bin/bash
# ============================================================
# SPAZE Kiosk Startup Script
# Run on the ARM device:   bash start_kiosk.sh
#
# First-time setup (run once on ARM device):
#   pip3 install gunicorn gevent
# ============================================================

cd "$(dirname "$0")"

# Check for gunicorn3 (Ubuntu package name) or gunicorn
if command -v gunicorn3 &> /dev/null; then
    echo "[kiosk] Starting with Gunicorn3 + Gevent (production mode)..."
    exec gunicorn3 --config gunicorn_config.py kiosk_server:app
elif command -v gunicorn &> /dev/null; then
    echo "[kiosk] Starting with Gunicorn + Gevent (production mode)..."
    exec gunicorn --config gunicorn_config.py kiosk_server:app
else
    echo "[kiosk] WARNING: gunicorn/gunicorn3 not found — using Flask dev server"
    echo "[kiosk] Install production server: sudo apt install -y python3-gevent gunicorn3"
    exec python3 kiosk_server.py
fi

