"""Configuration loader for MeshBridge."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional

# Optional YAML — falls back to defaults if not installed
try:
    import yaml
    HAS_YAML = True
except ImportError:
    HAS_YAML = False


@dataclass
class BridgeConfig:
    mode: str = "bidirectional"
    satellite_contacts: List[str] = field(default_factory=list)
    emergency_contacts: List[str] = field(default_factory=list)
    queue_max: int = 100
    dedup_window_s: int = 300
    prefix_tag: str = "[MESH]"
    # Priority queue batch window — accumulate outbound messages for this
    # many seconds before flushing, so we can concatenate same-number
    # messages and reduce satellite air time.
    batch_window_s: float = 5.0


@dataclass
class GeigerConfig:
    enabled: bool = False
    port: str = "/dev/ttyUSB0"
    baud: int = 57600


@dataclass
class EcoFlowConfig:
    enabled: bool = False
    broadcast_port: int = 4000


@dataclass
class NanoVNAConfig:
    enabled: bool = False
    port: str = "/dev/ttyUSB1"
    baud: int = 115200
    spot_freq_mhz: float = 433.0


@dataclass
class SensorsConfig:
    enabled: bool = False
    interval_s: float = 300.0
    geiger: GeigerConfig = field(default_factory=GeigerConfig)
    ecoflow: EcoFlowConfig = field(default_factory=EcoFlowConfig)
    nanovna: NanoVNAConfig = field(default_factory=NanoVNAConfig)


@dataclass
class MeshtasticConfig:
    ble_address: Optional[str] = None
    channel: int = 0
    encryption_key: Optional[str] = None
    reconnect_interval_s: int = 10
    scan_timeout_s: int = 15


@dataclass
class LoRaWANConfig:
    enabled: bool = False
    app_eui: Optional[str] = None
    app_key: Optional[str] = None


@dataclass
class MQTTConfig:
    enabled: bool = False
    broker: str = "localhost"
    port: int = 1883
    topic_prefix: str = "meshbridge/"
    username: Optional[str] = None
    password: Optional[str] = None


@dataclass
class Config:
    bridge: BridgeConfig = field(default_factory=BridgeConfig)
    meshtastic: MeshtasticConfig = field(default_factory=MeshtasticConfig)
    lorawan: LoRaWANConfig = field(default_factory=LoRaWANConfig)
    mqtt: MQTTConfig = field(default_factory=MQTTConfig)
    sensors: SensorsConfig = field(default_factory=SensorsConfig)
    log_file: str = "meshbridge.log"
    verbose: bool = False


def _merge(dc, raw: dict):
    """Merge a dict into a dataclass, ignoring unknown keys."""
    if not raw:
        return
    for k, v in raw.items():
        k_safe = k.replace("-", "_")
        if hasattr(dc, k_safe):
            setattr(dc, k_safe, v)


def load_config(path: Optional[str] = None) -> Config:
    """Load config from YAML file, env vars, or defaults."""
    cfg = Config()

    # 1. File
    candidates = [
        path,
        os.environ.get("MESHBRIDGE_CONFIG"),
        "config/meshbridge.yaml",
        "meshbridge.yaml",
        str(Path.home() / ".config" / "meshbridge" / "meshbridge.yaml"),
    ]
    for p in candidates:
        if p and Path(p).exists() and HAS_YAML:
            with open(p, "r") as f:
                raw = yaml.safe_load(f) or {}
            _merge(cfg.bridge, raw.get("bridge"))
            _merge(cfg.meshtastic, raw.get("meshtastic"))
            _merge(cfg.lorawan, raw.get("lorawan"))
            _merge(cfg.mqtt, raw.get("mqtt"))

            # Sensors — nested sub-configs require individual merging
            sensors_raw = raw.get("sensors") or {}
            _merge(cfg.sensors, sensors_raw)
            _merge(cfg.sensors.geiger, sensors_raw.get("geiger"))
            _merge(cfg.sensors.ecoflow, sensors_raw.get("ecoflow"))
            _merge(cfg.sensors.nanovna, sensors_raw.get("nanovna"))

            if "log_file" in raw:
                cfg.log_file = raw["log_file"]
            if "verbose" in raw:
                cfg.verbose = raw["verbose"]
            break

    # 2. Env overrides
    if os.environ.get("MESHBRIDGE_BLE_ADDRESS"):
        cfg.meshtastic.ble_address = os.environ["MESHBRIDGE_BLE_ADDRESS"]
    if os.environ.get("MESHBRIDGE_SAT_CONTACTS"):
        cfg.bridge.satellite_contacts = os.environ["MESHBRIDGE_SAT_CONTACTS"].split(",")
    if os.environ.get("MESHBRIDGE_EMERGENCY"):
        cfg.bridge.emergency_contacts = os.environ["MESHBRIDGE_EMERGENCY"].split(",")
    if os.environ.get("MESHBRIDGE_VERBOSE"):
        cfg.verbose = True

    return cfg
