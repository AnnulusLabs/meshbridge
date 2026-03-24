# MeshBridge Enhancement Plan
# AnnulusLabs LLC — MeshBridge v0.2.0+
# Generated: 2026-03-24

---

## Summary

MeshBridge currently does one thing well: it forwards Meshtastic text and position
packets over satellite SMS via Termux. The codebase is clean but minimal — 1,200
lines across 5 modules, a dry-run test harness, and no real hardening. These 20
improvements are organized from "fix this week" to "build this month."

---

## P0 — Do Now (implement immediately)

---

### 1. Persistent Auto-Reconnect with Exponential Backoff

**One-line:** BLE drops kill the bridge silently; replace the current naive
`asyncio.sleep + connect()` loop with a proper exponential-backoff reconnect
engine that survives phone screen-off, Meshtastic sleep cycles, and Termux
battery cuts.

**Priority:** P0
**Complexity:** 2–3 hours
**Dependencies:** none

**Code sketch:**

```python
# meshbridge/reconnect.py
import asyncio, logging, math

class ReconnectManager:
    def __init__(self, min_s=5, max_s=300, factor=2.0, jitter=0.2):
        self.min_s = min_s
        self.max_s = max_s
        self.factor = factor
        self.jitter = jitter
        self._attempt = 0
        self._last_success = 0.0

    def reset(self):
        self._attempt = 0
        self._last_success = time.time()

    async def wait(self):
        delay = min(self.min_s * (self.factor ** self._attempt), self.max_s)
        jitter = delay * self.jitter * (random.random() * 2 - 1)
        await asyncio.sleep(max(1, delay + jitter))
        self._attempt += 1

# In MeshtasticBLE.receive():
#   Replace the bare asyncio.sleep(reconnect_interval_s) + connect() with:
#   while not self.connected:
#       await self._reconnect_mgr.wait()
#       success = await self.connect()
#       if success:
#           self._reconnect_mgr.reset()
```

Changes to `ble.py`:
- Add `ReconnectManager` instance to `MeshtasticBLE.__init__`
- Rewrite the `if not self.connected` block in `receive()` to use it
- Add `is_reconnecting` property for status reporting
- Emit a single-line status every backoff attempt: `Reconnect attempt N in Xs...`

---

### 2. Message Priority Queue + Satellite Batching

**One-line:** Every mesh packet fires a separate `termux-sms-send` subprocess;
batching and priority-sorting cuts satellite air time by ~60% and prevents
low-priority sensor spam from delaying SOS messages.

**Priority:** P0
**Complexity:** 3–4 hours
**Dependencies:** none

**Code sketch:**

```python
# In satellite.py
import heapq
from enum import IntEnum

class Priority(IntEnum):
    EMERGENCY = 0   # SOS, duress, dead-man
    POSITION  = 1   # GPS fixes
    TEXT      = 2   # normal chat
    SENSOR    = 3   # periodic sensor relay
    DEBUG     = 4   # verbose/debug

@dataclass(order=True)
class PriorityMessage:
    priority: int
    queued_at: float
    number: str = field(compare=False)
    text: str    = field(compare=False)

class SatelliteBridge:
    def __init__(self, config):
        ...
        self._pq: list[PriorityMessage] = []  # heapq
        self._batch_window_s = 5.0  # accumulate for N seconds, then flush

    async def enqueue(self, number: str, text: str,
                      priority: Priority = Priority.TEXT):
        msg = PriorityMessage(priority, time.time(), number, text)
        heapq.heappush(self._pq, msg)

    async def _batch_flush(self):
        """Drain priority queue, concatenating same-number same-priority
        messages up to 160 chars (SMS segment boundary)."""
        ...

    # Bridge._mesh_to_sat uses enqueue() with appropriate priority
    # Bridge._queue_flusher triggers _batch_flush() every batch_window_s
```

New config keys:
```yaml
bridge:
  batch_window_s: 5       # seconds to accumulate before flushing
  max_sms_chars: 160      # hard SMS segment boundary
  priority_sos_keywords:  # phrases that force Priority.EMERGENCY
    - "SOS"
    - "MAYDAY"
    - "HELP"
    - "911"
```

---

### 3. Sensor Relay — Geiger, NanoVNA, EcoFlow SOC

**One-line:** Relay local hardware sensor data (Geiger CPM, NanoVNA sweep
summary, EcoFlow battery SOC) as periodic mesh broadcasts so off-grid nodes
can monitor site conditions without direct USB access.

**Priority:** P0
**Complexity:** 4–5 hours
**Dependencies:** `pyserial` for Geiger/NanoVNA; EcoFlow local API or KERF feed

**Code sketch:**

```python
# meshbridge/sensors.py
import asyncio, serial, json, logging
from dataclasses import dataclass
from typing import Optional

@dataclass
class SensorSample:
    source: str       # "geiger" | "nanovna" | "ecoflow"
    label: str
    value: float
    unit: str
    timestamp: float

    def to_lpp(self) -> bytes:
        """Encode as CayenneLPP for LoRaWAN-style relay."""
        ...

    def to_sms(self) -> str:
        return f"[SENSOR] {self.source} {self.label}={self.value:.2f}{self.unit}"


class GeigerReader:
    """Read GMC-300E over serial (115200 baud, <GETCPM>> command)."""
    def __init__(self, port: str = "/dev/ttyUSB0", baud: int = 57600):
        self.port = port
        self.baud = baud

    async def read_cpm(self) -> Optional[SensorSample]:
        # Run serial read in executor to avoid blocking asyncio
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self._blocking_read)

    def _blocking_read(self) -> Optional[SensorSample]:
        import serial
        with serial.Serial(self.port, self.baud, timeout=3) as s:
            s.write(b'<GETCPM>>')
            resp = s.read(4)
            if len(resp) == 4:
                cpm = (resp[0] << 8 | resp[1]) & 0x3FFF
                return SensorSample("geiger", "cpm", float(cpm), "CPM",
                                    time.time())
        return None


class EcoFlowReader:
    """Read EcoFlow Delta 2 via local UDP broadcast (port 4000)."""
    async def read_soc(self) -> Optional[SensorSample]:
        # EcoFlow broadcasts JSON on 255.255.255.255:4000
        # Packet contains {"soc": 87, "watts_in": 340, "watts_out": 120}
        ...


class NanoVNAReader:
    """Read NanoVNA F V2 via USB serial — return S11 at spot freq."""
    async def read_s11(self, freq_mhz: float = 433.0) -> Optional[SensorSample]:
        ...


class SensorRelay:
    """Orchestrates periodic sensor reads and injects into mesh/sat."""
    def __init__(self, config, mesh: MeshtasticBLE, sat: SatelliteBridge):
        self.readers = []  # populated from config
        self.interval_s = config.sensors.interval_s  # default 300

    async def run(self):
        while True:
            for reader in self.readers:
                sample = await reader.read()
                if sample:
                    await self.mesh.send_text(sample.to_sms())
            await asyncio.sleep(self.interval_s)
```

New config section:
```yaml
sensors:
  enabled: false
  interval_s: 300
  geiger:
    enabled: false
    port: "/dev/ttyUSB0"
    baud: 57600
  ecoflow:
    enabled: false
    broadcast_port: 4000
  nanovna:
    enabled: false
    port: "/dev/ttyUSB1"
    spot_freq_mhz: 433.0
```

---

## P1 — This Week

---

### 4. Carrier Fallback Chain (T-Mobile → Starlink → Verizon → Skylo)

**One-line:** Instead of a single SMS send attempt, implement a waterfall that
tries each carrier in sequence and marks the winning path so future messages
go there first.

**Priority:** P1
**Complexity:** 3 hours
**Dependencies:** P0 #2 (priority queue must exist)

**Code sketch:**

```python
# satellite.py additions
CARRIERS = [
    {"name": "tmobile_starlink", "method": "sms"},
    {"name": "verizon_skylo",    "method": "sms"},
    {"name": "mqtt_fallback",    "method": "mqtt"},
]

class CarrierRouter:
    def __init__(self, carriers=CARRIERS):
        self._preferred = 0  # index of last successful carrier
        self._fail_counts: dict[int, int] = {}

    async def send(self, text: str, contacts: list[str]) -> bool:
        order = self._priority_order()
        for idx in order:
            if await self._try_carrier(idx, text, contacts):
                self._preferred = idx
                self._fail_counts[idx] = 0
                return True
            self._fail_counts[idx] = self._fail_counts.get(idx, 0) + 1
        return False

    def _priority_order(self):
        # Start from preferred, rotate on repeated failures
        idxs = list(range(len(CARRIERS)))
        idxs.remove(self._preferred)
        return [self._preferred] + idxs
```

---

### 5. MQTT Fallback Transport

**One-line:** When WiFi is up (hotspot, tethering, field router), publish
mesh packets to MQTT instead of burning satellite airtime; the satellite path
is reserved for when MQTT fails.

**Priority:** P1
**Complexity:** 2 hours
**Dependencies:** `pip install aiomqtt`

**Code sketch:**

```python
# meshbridge/mqtt_transport.py
import aiomqtt, json, asyncio

class MQTTTransport:
    def __init__(self, config: MQTTConfig):
        self.config = config
        self._client = None

    async def connect(self):
        self._client = aiomqtt.Client(
            self.config.broker, self.config.port,
            username=self.config.username,
            password=self.config.password,
        )

    async def publish(self, topic_suffix: str, payload: dict) -> bool:
        topic = f"{self.config.topic_prefix}{topic_suffix}"
        try:
            await self._client.publish(topic, json.dumps(payload), qos=1)
            return True
        except Exception:
            return False  # caller falls back to satellite

    async def subscribe_and_forward(self, callback):
        """Subscribe to sat_to_mesh topic and call callback for each message."""
        async with self._client.messages() as messages:
            await self._client.subscribe(
                f"{self.config.topic_prefix}to_mesh/#")
            async for msg in messages:
                await callback(str(msg.payload.decode()))
```

---

### 6. Dead Man's Switch over Mesh

**One-line:** If the bridge goes silent for a configurable interval (no heartbeat
ack from any mesh node), fire an emergency SMS to all contacts with last known
GPS and uptime.

**Priority:** P1
**Complexity:** 2 hours
**Dependencies:** P0 #1 (reconnect must be stable)

**Code sketch:**

```python
# meshbridge/deadman.py
class DeadManSwitch:
    def __init__(self, config, sat: SatelliteBridge, mesh: MeshtasticBLE):
        self.interval_s = config.deadman.interval_s  # e.g. 3600
        self.message    = config.deadman.message
        self._last_ack  = time.time()

    def heartbeat(self):
        """Call this on every successful mesh rx or tx."""
        self._last_ack = time.time()

    async def run(self):
        while True:
            await asyncio.sleep(60)
            elapsed = time.time() - self._last_ack
            if elapsed > self.interval_s:
                await self.sat.broadcast_to_contacts(
                    f"[DMS] No mesh contact for {elapsed/3600:.1f}h. "
                    f"{self.message}",
                    emergency=True,
                )
```

Config:
```yaml
deadman:
  enabled: false
  interval_s: 3600
  message: "Check on mesh node. Last GPS: see position log."
```

---

### 7. Node Reputation Scoring

**One-line:** Track per-node message frequency, GPS drift, and signal quality
to assign a trust score; low-rep nodes get their messages rate-limited before
satellite relay to prevent spam.

**Priority:** P1
**Complexity:** 3–4 hours
**Dependencies:** none

**Code sketch:**

```python
# meshbridge/reputation.py
from collections import defaultdict
from dataclasses import dataclass, field

@dataclass
class NodeReputation:
    node_id: int
    msg_count: int = 0
    last_seen: float = 0.0
    rssi_avg: float = 0.0
    position_jitter: float = 0.0  # stddev of GPS reports, meters
    score: float = 1.0            # 0.0 = spam, 1.0 = trusted

    def update(self, msg: MeshMessage, rssi: Optional[float] = None):
        self.msg_count += 1
        self.last_seen = time.time()
        if rssi:
            alpha = 0.1  # EMA
            self.rssi_avg = alpha * rssi + (1-alpha) * self.rssi_avg
        self._recalculate()

    def _recalculate(self):
        # Simple heuristic: penalize burst senders
        ...

class ReputationDB:
    def __init__(self):
        self._nodes: dict[int, NodeReputation] = {}

    def should_relay(self, msg: MeshMessage) -> bool:
        rep = self._nodes.setdefault(msg.sender_id, NodeReputation(msg.sender_id))
        rep.update(msg)
        return rep.score > 0.3  # configurable threshold

    def get_stats(self) -> list[dict]:
        return [{"id": f"!{n.node_id:08x}", "score": n.score,
                 "msgs": n.msg_count} for n in self._nodes.values()]
```

---

### 8. Duress / SOS Keyword Detection

**One-line:** Scan every inbound mesh text for configurable SOS keywords and
immediately fire highest-priority satellite alerts to emergency contacts,
bypassing the normal batch queue.

**Priority:** P1
**Complexity:** 1–2 hours
**Dependencies:** P0 #2 (priority queue)

**Code sketch:**

```python
# In bridge.py _mesh_to_sat():
SOS_PATTERNS = [
    re.compile(r'\bSOS\b', re.IGNORECASE),
    re.compile(r'\bMAYDAY\b', re.IGNORECASE),
    re.compile(r'\b911\b'),
    re.compile(r'\bEMERGENCY\b', re.IGNORECASE),
    re.compile(r'\bHELP\s*ME\b', re.IGNORECASE),
]

def _is_sos(text: str) -> bool:
    return any(p.search(text) for p in SOS_PATTERNS)

# In _mesh_to_sat:
if msg.is_text:
    priority = Priority.EMERGENCY if _is_sos(msg.text) else Priority.TEXT
    await self.sat.enqueue(contact, sms_text, priority=priority)
    if priority == Priority.EMERGENCY:
        # Immediate flush, don't wait for batch window
        await self.sat.flush_immediately()
```

---

### 9. USB Serial Transport (no BLE required)

**One-line:** Add a USB serial fallback transport so MeshBridge works when
connected to a Meshtastic node via OTG cable — useful for bench testing,
RaspberryPi deployment, and cases where BLE is unavailable.

**Priority:** P1
**Complexity:** 4–5 hours
**Dependencies:** `pip install pyserial`

**Code sketch:**

```python
# meshbridge/serial_transport.py
import serial, asyncio

class MeshtasticSerial:
    """USB serial connection — same interface as MeshtasticBLE."""
    def __init__(self, config: MeshtasticConfig):
        self.port = config.serial_port  # e.g. "/dev/ttyUSB0"
        self.baud = config.serial_baud  # 115200
        self._ser = None
        self._message_queue: asyncio.Queue[MeshMessage] = asyncio.Queue()

    async def connect(self) -> bool:
        loop = asyncio.get_event_loop()
        self._ser = await loop.run_in_executor(
            None, lambda: serial.Serial(self.port, self.baud, timeout=1)
        )
        asyncio.create_task(self._read_loop())
        return True

    async def _read_loop(self):
        """Read StreamAPI framing: 4-byte header + payload."""
        # Meshtastic serial uses 0x94 0xC3 0x00 <len> framing
        ...

    async def send_text(self, text: str, channel: int = 0) -> bool:
        ...

    async def receive(self) -> AsyncIterator[MeshMessage]:
        while True:
            msg = await self._message_queue.get()
            yield msg
```

Config addition:
```yaml
meshtastic:
  transport: "ble"       # "ble" | "serial"
  serial_port: null      # e.g. "/dev/ttyUSB0" or "COM15"
  serial_baud: 115200
```

---

### 10. Zoeae Genome Integration

**One-line:** Wire mesh messages into Zoeae's `Blood` hemolymph as genome facts
so any Zoeae organism running on the same device can read mesh state as
first-class environmental observations.

**Priority:** P1
**Complexity:** 3 hours
**Dependencies:** Zoeae installed (`pip install zoeae`)

**Code sketch:**

```python
# meshbridge/zoeae_bridge.py
class ZoaeeMeshFeed:
    """Publishes MeshBridge data to Zoeae SensorNet."""
    def __init__(self):
        try:
            from zoeae.blood import Blood
            from zoeae.nerve import Nerve
            self._blood = Blood()
            self._nerve = Nerve("meshbridge")
            self._available = True
        except ImportError:
            self._available = False

    def on_mesh_message(self, msg: MeshMessage):
        if not self._available:
            return
        self._blood.set("mesh.last_sender", f"!{msg.sender_id:08x}")
        self._blood.set("mesh.last_text", msg.text[:200])
        self._blood.set("mesh.last_ts", msg.timestamp)
        self._blood.incr("mesh.rx_count")
        self._nerve.emit("mesh_rx", {
            "sender": f"!{msg.sender_id:08x}",
            "text": msg.text,
            "portnum": msg.portnum,
        })

    def on_sensor(self, sample: SensorSample):
        if not self._available:
            return
        key = f"sensor.{sample.source}.{sample.label}"
        self._blood.set(key, sample.value)
        self._blood.set(f"{key}.ts", sample.timestamp)
```

---

## P2 — This Month

---

### 11. Coverage Mapping — Mesh Node RF Map

**One-line:** Collect RSSI + GPS from every mesh message, build a local
SQLite heatmap of coverage, and expose it as a compact SVG or JSON summary
over a local HTTP endpoint (Termux only, no external exposure).

**Priority:** P2
**Complexity:** 6–8 hours
**Dependencies:** SQLite (stdlib), optional `matplotlib` for SVG

**Code sketch:**

```python
# meshbridge/coverage.py
import sqlite3, json
from pathlib import Path

class CoverageMap:
    def __init__(self, db_path: Path):
        self.db = sqlite3.connect(str(db_path))
        self._init_db()

    def _init_db(self):
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS sightings (
                ts REAL, node_id TEXT, lat REAL, lon REAL, rssi REAL, snr REAL
            )""")

    def record(self, node_id: str, lat: float, lon: float,
               rssi: float, snr: float):
        self.db.execute(
            "INSERT INTO sightings VALUES (?,?,?,?,?,?)",
            (time.time(), node_id, lat, lon, rssi, snr)
        )
        self.db.commit()

    def summary_json(self) -> dict:
        rows = self.db.execute(
            "SELECT node_id, AVG(rssi), COUNT(*) FROM sightings GROUP BY node_id"
        ).fetchall()
        return {"nodes": [{"id": r[0], "avg_rssi": r[1], "count": r[2]}
                          for r in rows]}
```

---

### 12. Audio FSK Transport (KERF-style HF/VHF fallback)

**One-line:** Implement a minimal AFSK1200 modem that can send mesh packets
as audio tones through a phone's speaker — received by any radio with a
discriminator tap and an SDR — for when both satellite and BLE are down.

**Priority:** P2
**Complexity:** 8–12 hours
**Dependencies:** `numpy`, `sounddevice` or Android AudioTrack via Termux

**Code sketch:**

```python
# meshbridge/afsk.py
import math, struct

BAUD = 1200
MARK_FREQ = 1200    # Hz (AX.25 AFSK standard)
SPACE_FREQ = 2200   # Hz
SAMPLE_RATE = 44100

def encode_afsk(data: bytes) -> bytes:
    """Encode bytes as AFSK1200 PCM (16-bit signed, mono)."""
    bits = _to_nrzi(data)  # NRZI encoding for clock recovery
    samples = []
    phase = 0.0
    for bit in bits:
        freq = MARK_FREQ if bit else SPACE_FREQ
        for _ in range(SAMPLE_RATE // BAUD):
            phase += 2 * math.pi * freq / SAMPLE_RATE
            samples.append(int(32767 * math.sin(phase)))
    return struct.pack(f"<{len(samples)}h", *samples)

def _to_nrzi(data: bytes) -> list[int]:
    """NRZI: invert on 0, stay on 1."""
    bits = []
    for byte in data:
        for i in range(8):
            bits.append((byte >> i) & 1)
    current = 1
    nrzi = []
    for bit in bits:
        if bit == 0:
            current ^= 1
        nrzi.append(current)
    return nrzi
```

---

### 13. ChitinOS Tether / BombadilOS Integration

**One-line:** Expose a Unix socket IPC endpoint so ChitinOS's Leash daemon
can send commands to MeshBridge and receive telemetry without polling files
— mesh becomes a backup channel for device management.

**Priority:** P2
**Complexity:** 4–6 hours
**Dependencies:** ChitinOS / BombadilOS present on same device

**Code sketch:**

```python
# meshbridge/ipc.py
import asyncio, json

SOCKET_PATH = "/tmp/meshbridge.sock"

class MeshBridgeIPC:
    def __init__(self, bridge: Bridge):
        self.bridge = bridge

    async def serve(self):
        server = await asyncio.start_unix_server(
            self._handle, path=SOCKET_PATH
        )
        async with server:
            await server.serve_forever()

    async def _handle(self, reader, writer):
        data = await reader.read(4096)
        try:
            cmd = json.loads(data)
            resp = await self._dispatch(cmd)
        except Exception as e:
            resp = {"error": str(e)}
        writer.write(json.dumps(resp).encode())
        await writer.drain()
        writer.close()

    async def _dispatch(self, cmd: dict) -> dict:
        action = cmd.get("action")
        if action == "stats":
            return self.bridge._stats
        elif action == "send":
            ok = await self.bridge.mesh.send_text(cmd["text"])
            return {"ok": ok}
        elif action == "status":
            return {"connected": self.bridge.mesh.connected,
                    "running": self.bridge._running}
        return {"error": "unknown action"}
```

---

### 14. Message Compression (zlib + base85)

**One-line:** Compress messages longer than 80 chars with zlib and encode as
base85 before satellite transmission — saves SMS segments and reduces cost on
multi-part messages.

**Priority:** P2
**Complexity:** 2 hours
**Dependencies:** none (stdlib only)

**Code sketch:**

```python
# meshbridge/compress.py
import zlib, base64

COMPRESS_THRESHOLD = 80  # chars
MAGIC = b'\x1f\x8b'     # gzip magic prefix marker in SMS: "GZ:"

def maybe_compress(text: str) -> str:
    if len(text) <= COMPRESS_THRESHOLD:
        return text
    compressed = zlib.compress(text.encode(), level=9)
    b85 = base64.b85encode(compressed).decode()
    candidate = f"GZ:{b85}"
    return candidate if len(candidate) < len(text) else text

def maybe_decompress(text: str) -> str:
    if not text.startswith("GZ:"):
        return text
    try:
        b85 = text[3:]
        compressed = base64.b85decode(b85)
        return zlib.decompress(compressed).decode()
    except Exception:
        return text  # return original if decode fails
```

---

### 15. Proper Test Suite (67+ tests mirroring Zoeae)

**One-line:** Expand from 17 assertions to a full pytest suite covering
reconnect logic, priority queue ordering, dedup edge cases, CayenneLPP all
types, satellite batching, SMS parsing, and Termux mock.

**Priority:** P2
**Complexity:** 6–8 hours
**Dependencies:** `pytest`, `pytest-asyncio`, `pytest-mock`

**Code sketch:**

```
tests/
  test_core.py          (existing — expand)
  test_reconnect.py     (exponential backoff, reset, jitter bounds)
  test_priority.py      (queue ordering, SOS detection, batch window)
  test_sensors.py       (Geiger CPM decode, LPP encode, EcoFlow JSON)
  test_compress.py      (round-trip, threshold, corrupted input)
  test_satellite.py     (dedup window, flush_queue, Termux mock)
  test_reputation.py    (score decay, burst penalty, relay threshold)
  test_deadman.py       (trigger timing, message format, reset)
  conftest.py           (fixtures: mock_mesh, dry_bridge, mock_termux)
```

---

### 16. Post-Quantum Cryptography (ML-KEM / X25519 hybrid)

**One-line:** Add an optional PQC encryption layer using ML-KEM-768 (NIST
FIPS 203) for key encapsulation + ChaCha20-Poly1305 for the message cipher,
protecting mesh traffic from harvest-now-decrypt-later attacks.

**Priority:** P2
**Complexity:** 6–10 hours
**Dependencies:** `pqcryptography` or `liboqs-python`

**Code sketch:**

```python
# meshbridge/crypto.py
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
import os

class HybridEncryptor:
    """X25519 + ML-KEM-768 hybrid for mesh packet encryption."""
    def __init__(self, peer_public_key: bytes):
        self._classical_key = self._x25519_derive(peer_public_key)
        self._pqc_key = self._mlkem_encapsulate(peer_public_key)
        self._combined = self._hkdf_combine(self._classical_key, self._pqc_key)

    def encrypt(self, plaintext: bytes) -> bytes:
        nonce = os.urandom(12)
        cc = ChaCha20Poly1305(self._combined)
        ct = cc.encrypt(nonce, plaintext, None)
        return nonce + ct

    def decrypt(self, ciphertext: bytes) -> bytes:
        nonce, ct = ciphertext[:12], ciphertext[12:]
        cc = ChaCha20Poly1305(self._combined)
        return cc.decrypt(nonce, ct, None)
```

---

### 17. Battery-Aware Throttling (Termux)

**One-line:** Read device battery SOC via `termux-battery-status` and
automatically increase poll intervals and disable sensor relay when battery
drops below configurable thresholds.

**Priority:** P2
**Complexity:** 2 hours
**Dependencies:** `termux-battery-status` (part of termux-api)

**Code sketch:**

```python
# meshbridge/battery.py
class BatteryGuard:
    WARN_PCT   = 30
    CRITICAL_PCT = 15

    async def read_soc(self) -> float:
        proc = await asyncio.create_subprocess_exec(
            "termux-battery-status",
            stdout=asyncio.subprocess.PIPE,
        )
        stdout, _ = await proc.communicate()
        data = json.loads(stdout)
        return data.get("percentage", 100.0)

    async def apply_throttle(self, bridge: Bridge):
        soc = await self.read_soc()
        if soc < self.CRITICAL_PCT:
            bridge.config.bridge.batch_window_s = 60   # batch aggressively
            bridge._sensor_relay_enabled = False
            log.warning(f"Battery critical ({soc:.0f}%) — sensor relay off")
        elif soc < self.WARN_PCT:
            bridge.config.bridge.batch_window_s = 30
            log.info(f"Battery low ({soc:.0f}%) — throttling")
        else:
            bridge.config.bridge.batch_window_s = 5
```

---

### 18. Mesh Anomaly Detection

**One-line:** Flag mesh nodes that suddenly appear with unusually high signal,
change short names frequently, or replay old packet IDs — basic RF intrusion
detection for hostile mesh injection.

**Priority:** P2
**Complexity:** 4–6 hours
**Dependencies:** P1 #7 (reputation scoring)

**Code sketch:**

```python
# meshbridge/anomaly.py
class AnomalyDetector:
    RSSI_SPIKE_DB = 20     # sudden jump flagged
    NAME_CHANGE_WINDOW = 3600  # if name changes twice in an hour, flag

    def __init__(self):
        self._baseline_rssi: dict[int, float] = {}
        self._name_history: dict[int, list] = defaultdict(list)
        self._flagged: set[int] = set()

    def check(self, msg: MeshMessage, rssi: Optional[float]) -> list[str]:
        warnings = []
        if rssi and msg.sender_id in self._baseline_rssi:
            delta = rssi - self._baseline_rssi[msg.sender_id]
            if delta > self.RSSI_SPIKE_DB:
                warnings.append(f"RSSI spike +{delta:.1f}dB on !{msg.sender_id:08x}")
        # Update baselines...
        return warnings
```

---

### 19. Protocol Spec + API Docs

**One-line:** Write a 500-line `PROTOCOL.md` covering the wire format,
satellite SMS encoding rules, priority queue semantics, dedup algorithm,
and the IPC socket command set — enough for a third party to write a
compatible client.

**Priority:** P2
**Complexity:** 4 hours
**Dependencies:** All P0/P1 features finalized

**Deliverables:**
- `PROTOCOL.md` — wire format, SMS encoding, dedup, priority
- `API.md` — IPC socket commands, MQTT topic schema
- `DEPLOYMENT.md` — step-by-step Termux + Android App deployment
- Docstring audit of all 5 modules

---

### 20. HyperWave LoRa Integration (868/915 MHz dual-band)

**One-line:** Add a transport layer that speaks directly to the HyperWave
ESP32+SX1262 board via UART, enabling dual-band LoRa operation and acting
as a combined Meshtastic + LoRaWAN single-channel concentrator.

**Priority:** P2
**Complexity:** 10–15 hours
**Dependencies:** HyperWave firmware; P1 #9 (serial transport)

**Code sketch:**

```python
# meshbridge/hyperwave.py
class HyperWaveTransport:
    """UART bridge to HyperWave ESP32+SX1262.

    HyperWave firmware speaks a simple framing:
      [0xAA 0x55] [2-byte len LE] [payload] [1-byte XOR checksum]

    Payload is a JSON envelope:
      {"type": "lora_tx", "freq": 915.0, "sf": 10, "data": "<hex>"}
      {"type": "mesh_tx", "channel": 0, "data": "<hex>"}
    """
    def __init__(self, port: str, baud: int = 460800):
        self.port = port
        self.baud = baud

    async def send_lora(self, data: bytes, freq_mhz: float = 915.0,
                        sf: int = 10, bw: float = 125.0):
        pkt = {"type": "lora_tx", "freq": freq_mhz,
               "sf": sf, "bw": bw, "data": data.hex()}
        await self._write_frame(json.dumps(pkt).encode())

    async def _write_frame(self, payload: bytes):
        header = b'\xaa\x55' + struct.pack("<H", len(payload))
        checksum = bytes([functools.reduce(lambda a, b: a ^ b, payload, 0)])
        frame = header + payload + checksum
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, self._ser.write, frame)
```

---

## Implementation Priority Matrix

| # | Enhancement                    | Priority | Hours | Blocks   |
|---|-------------------------------|----------|-------|----------|
| 1 | Auto-reconnect w/ backoff      | P0       | 3     | —        |
| 2 | Priority queue + batching      | P0       | 4     | —        |
| 3 | Sensor relay (Geiger/EcoFlow)  | P0       | 5     | —        |
| 4 | Carrier fallback chain         | P1       | 3     | #2       |
| 5 | MQTT fallback transport        | P1       | 2     | —        |
| 6 | Dead man's switch              | P1       | 2     | #1       |
| 7 | Node reputation scoring        | P1       | 4     | —        |
| 8 | Duress / SOS keyword detection | P1       | 2     | #2       |
| 9 | USB serial transport           | P1       | 5     | —        |
|10 | Zoeae genome integration       | P1       | 3     | —        |
|11 | Coverage mapping               | P2       | 8     | —        |
|12 | Audio FSK (AFSK1200)           | P2       | 12    | —        |
|13 | ChitinOS / BombadilOS IPC      | P2       | 6     | —        |
|14 | Message compression            | P2       | 2     | —        |
|15 | Full test suite                | P2       | 8     | all P0   |
|16 | PQC encryption (ML-KEM)        | P2       | 10    | —        |
|17 | Battery-aware throttling       | P2       | 2     | —        |
|18 | Mesh anomaly detection         | P2       | 6     | #7       |
|19 | Protocol spec + API docs       | P2       | 4     | all P1   |
|20 | HyperWave LoRa integration     | P2       | 15    | #9       |

**Total P0:** ~12 hours
**Total P1:** ~21 hours
**Total P2:** ~73 hours
