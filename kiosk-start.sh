#!/bin/bash
# Kiosk Server Startup Script (Optimized)
cd "$(dirname "$0")"

# Kill any existing instances (optional but safe)
pkill -f "python.*kiosk_server.py" 2>/dev/null

# Use Python to run the optimized server
echo "Starting Kiosk Server (Optimized)..."
python3 kiosk_server.py
