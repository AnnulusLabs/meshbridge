#!/data/data/com.termux/files/usr/bin/bash
# MeshBridge — Termux installer
# Installs dependencies for Meshtastic-to-Satellite bridge
set -e

echo "╔══════════════════════════════════════╗"
echo "║  MeshBridge Installer (Termux)       ║"
echo "╚══════════════════════════════════════╝"
echo ""

# Check we're in Termux
if [ ! -d "/data/data/com.termux" ]; then
    echo "ERROR: This script must be run in Termux."
    echo "Install Termux from F-Droid (NOT Google Play)."
    exit 1
fi

echo "[1/5] Updating packages..."
pkg update -y

echo "[2/5] Installing system deps..."
pkg install -y python termux-api bluetooth-utils

echo "[3/5] Granting permissions..."
# Termux:API needs these Android permissions
echo "Please grant the following permissions when prompted:"
echo "  - SMS (for satellite bridge)"
echo "  - Location (for position relay)"
echo "  - Bluetooth (for Meshtastic BLE)"
termux-setup-storage 2>/dev/null || true

echo "[4/5] Installing Python deps..."
pip install --upgrade pip
pip install bleak protobuf cryptography pyyaml

# Optional: meshtastic library for full protobuf support
echo "Installing meshtastic library (optional, improves decode)..."
pip install meshtastic 2>/dev/null || echo "  meshtastic package not available, using fallback decoder"

echo "[5/5] Setting up config..."
mkdir -p ~/.meshbridge
mkdir -p ~/.config/meshbridge

if [ ! -f config/meshbridge.yaml ]; then
    cp config/meshbridge.example.yaml config/meshbridge.yaml 2>/dev/null || true
fi

echo ""
echo "✓ Installation complete!"
echo ""
echo "Next steps:"
echo "  1. Edit config/meshbridge.yaml with your satellite contact numbers"
echo "  2. Power on your Meshtastic device"
echo "  3. Run: python -m meshbridge --scan    (find your device)"
echo "  4. Run: python -m meshbridge           (start bridging)"
echo ""
echo "For dry-run mode (no SMS sent): python -m meshbridge -v"
echo ""
