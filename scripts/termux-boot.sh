#!/data/data/com.termux/files/usr/bin/bash
# MeshBridge — Termux:Boot auto-start script
# Copy to ~/.termux/boot/meshbridge.sh to auto-start on device boot
#
# Requires: Termux:Boot app from F-Droid
# The bridge starts in background and logs to ~/.meshbridge/meshbridge.log

MESHBRIDGE_DIR="$HOME/meshbridge"
LOG="$HOME/.meshbridge/meshbridge.log"

mkdir -p "$HOME/.meshbridge"

echo "[$(date)] MeshBridge starting..." >> "$LOG"

cd "$MESHBRIDGE_DIR" 2>/dev/null || cd "$(dirname "$0")"

# Wait for BLE stack to be ready
sleep 10

# Start bridge in background
nohup python -m meshbridge >> "$LOG" 2>&1 &

echo "[$(date)] MeshBridge PID: $!" >> "$LOG"
