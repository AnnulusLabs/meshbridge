# MeshBridge — Meshtastic-to-Satellite Bridge

LoRa mesh → BLE → your phone → satellite uplink. Every node in range gets global reach.

## Architecture

```
┌──────────────┐    LoRa    ┌──────────────┐    LoRa    ┌──────────────┐
│  HyperWave   │◄──────────►│  Meshtastic  │◄──────────►│  LoRaWAN     │
│  Node        │            │  Node        │            │  Sensor      │
└──────────────┘            └──────┬───────┘            └──────────────┘
                                   │ BLE
                            ┌──────▼───────┐
                            │  MeshBridge  │
                            │  (your Fold) │
                            └──────┬───────┘
                                   │ Satellite SMS
                            ┌──────▼───────┐
                            │  T-Mobile    │
                            │  Starlink /  │
                            │  Verizon     │
                            │  Skylo       │
                            └──────┬───────┘
                                   │
                            ┌──────▼───────┐
                            │  Global      │
                            │  Reach       │
                            └──────────────┘
```

## Two Paths

### 1. Termux MVP (works today)

Python app running in Termux on your Samsung Fold. Uses `bleak` for BLE,
`termux-sms-send` for satellite-capable SMS. No Android Studio, no APK signing.

```bash
# Install
pkg install python termux-api bluetooth
pip install bleak protobuf cryptography

# Run
python -m meshbridge
```

### 2. Android App (full build)

Native Kotlin app with proper BLE service, notification UI, LoRaWAN gateway,
background operation. For eventual Play Store / F-Droid distribution.

## Termux Quick Start

```bash
git clone https://github.com/AnnulusLabs/meshbridge.git
cd meshbridge
chmod +x scripts/install.sh
./scripts/install.sh
cp config/meshbridge.example.yaml config/meshbridge.yaml
# Edit config with your settings
python -m meshbridge
```

## Features

- **Mesh-to-Sat Bridge**: Meshtastic text messages forwarded via satellite SMS
- **Sat-to-Mesh Bridge**: Incoming satellite SMS forwarded back to mesh
- **LoRaWAN Bridge**: LoRaWAN sensor packets parsed and relayed
- **Position Relay**: GPS positions from mesh nodes forwarded to emergency contacts
- **Store-and-Forward**: Messages queued when sat unavailable, sent on next pass
- **Encryption**: KERF-compatible X25519/ChaCha20 on the mesh side
- **MQTT Bridge**: Optional uplink to MQTT broker when wifi available (fallback)

## Config

```yaml
# meshbridge.yaml
bridge:
  mode: bidirectional          # mesh_to_sat | sat_to_mesh | bidirectional
  satellite_contacts:          # numbers that receive forwarded mesh messages
    - "+15551234567"
  emergency_contacts:          # numbers for SOS/position alerts
    - "+15559876543"
  queue_max: 100               # store-and-forward buffer size
  dedup_window_s: 300          # ignore duplicate messages within window

meshtastic:
  ble_address: null            # null = auto-discover first Meshtastic device
  channel: 0                   # primary channel
  encryption_key: null         # null = use device default

lorawan:
  enabled: false               # enable LoRaWAN packet parsing
  app_eui: null
  app_key: null

mqtt:
  enabled: false               # fallback when wifi available
  broker: "mqtt.example.com"
  topic_prefix: "meshbridge/"
```

## License

MIT — AnnulusLabs LLC

Built off-grid in Taos, New Mexico.
