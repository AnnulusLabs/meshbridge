"""Meshtastic BLE connection — receives/sends mesh packets via Bluetooth."""
from __future__ import annotations

import asyncio
import logging
import struct
import time
from dataclasses import dataclass
from typing import AsyncIterator, Callable, List, Optional

try:
    from bleak import BleakClient, BleakScanner
    HAS_BLEAK = True
except ImportError:
    HAS_BLEAK = False

from .config import MeshtasticConfig
from .reconnect import ReconnectManager

log = logging.getLogger("meshbridge.ble")

# Meshtastic BLE service and characteristic UUIDs
MESH_SERVICE     = "6ba1b218-15a8-461f-9fa8-5dcae273eafd"
TORADIO_UUID     = "f75c76d2-129e-4dad-a1dd-7866124401e7"
FROMRADIO_UUID   = "2c55e69e-4993-11ed-b878-0242ac120002"
FROMNUM_UUID     = "ed9da18c-a800-4f66-a670-aa7547de865b"

# Meshtastic protobuf portnums we care about
PORTNUM_TEXT     = 1    # TEXT_MESSAGE_APP
PORTNUM_POSITION = 3    # POSITION_APP
PORTNUM_NODEINFO = 4    # NODEINFO_APP
PORTNUM_TELEMETRY = 67  # TELEMETRY_APP


@dataclass
class MeshMessage:
    """Decoded mesh message."""
    sender_id: int
    sender_name: str
    portnum: int
    text: str
    channel: int
    timestamp: float
    position: Optional[dict] = None  # {lat, lon, alt} if position packet
    raw: bytes = b""

    @property
    def is_text(self) -> bool:
        return self.portnum == PORTNUM_TEXT

    @property
    def is_position(self) -> bool:
        return self.portnum == PORTNUM_POSITION

    def format_for_sms(self, prefix: str = "[MESH]") -> str:
        """Format for satellite SMS — compact, informative."""
        name = self.sender_name or f"!{self.sender_id:08x}"
        if self.is_text:
            return f"{prefix} {name}: {self.text}"
        elif self.is_position and self.position:
            lat = self.position.get("lat", 0)
            lon = self.position.get("lon", 0)
            alt = self.position.get("alt", 0)
            return f"{prefix} POS {name}: {lat:.6f},{lon:.6f} alt={alt}m"
        else:
            return f"{prefix} {name}: [port={self.portnum}] {self.text[:100]}"


class MeshtasticBLE:
    """BLE connection to a Meshtastic node.

    Uses bleak for cross-platform BLE. On Termux, requires:
        pkg install bluetooth
        pip install bleak
    """

    def __init__(self, config: MeshtasticConfig):
        if not HAS_BLEAK:
            raise ImportError("bleak required: pip install bleak")
        self.config = config
        self._client: Optional[BleakClient] = None
        self._connected = False
        self._message_queue: asyncio.Queue[MeshMessage] = asyncio.Queue()
        self._node_db: dict[int, str] = {}  # node_id -> short_name
        self._fromradio_buf = bytearray()
        self._reconnect = ReconnectManager(
            min_s=config.reconnect_interval_s,
            max_s=300.0,
            factor=2.0,
            jitter=0.2,
        )

    async def scan(self, timeout: float = 15.0) -> List[dict]:
        """Scan for Meshtastic BLE devices."""
        log.info(f"Scanning for Meshtastic devices ({timeout}s)...")
        devices = []
        discovered = await BleakScanner.discover(timeout=timeout)
        for d in discovered:
            # Meshtastic devices advertise the mesh service UUID
            if d.metadata and "uuids" in d.metadata:
                if MESH_SERVICE.lower() in [u.lower() for u in d.metadata["uuids"]]:
                    devices.append({
                        "name": d.name or "Unknown",
                        "address": d.address,
                        "rssi": d.rssi if hasattr(d, "rssi") else None,
                    })
                    log.info(f"  Found: {d.name} [{d.address}] rssi={getattr(d, 'rssi', '?')}")
            # Fallback: check name prefix
            elif d.name and d.name.startswith("Meshtastic"):
                devices.append({
                    "name": d.name,
                    "address": d.address,
                    "rssi": d.rssi if hasattr(d, "rssi") else None,
                })
                log.info(f"  Found: {d.name} [{d.address}]")
        log.info(f"Scan complete: {len(devices)} device(s)")
        return devices

    async def connect(self, address: Optional[str] = None) -> bool:
        """Connect to Meshtastic device. Auto-discovers if no address given."""
        addr = address or self.config.ble_address

        if not addr:
            devices = await self.scan(self.config.scan_timeout_s)
            if not devices:
                log.error("No Meshtastic devices found")
                return False
            addr = devices[0]["address"]
            log.info(f"Auto-selected: {devices[0]['name']} [{addr}]")

        try:
            self._client = BleakClient(addr, timeout=20.0)
            await self._client.connect()
            self._connected = True
            log.info(f"Connected to {addr}")

            # Subscribe to fromRadio notifications
            await self._client.start_notify(FROMNUM_UUID, self._on_fromnum)
            log.info("Subscribed to mesh notifications")

            # Initial drain of fromRadio buffer
            await self._drain_fromradio()

            self._reconnect.reset()
            return True
        except Exception as e:
            log.error(f"Connect failed: {e}")
            self._connected = False
            return False

    async def disconnect(self):
        """Disconnect from device."""
        if self._client and self._connected:
            try:
                await self._client.disconnect()
            except Exception:
                pass
            self._connected = False
            log.info("Disconnected")

    @property
    def connected(self) -> bool:
        return self._connected and self._client is not None

    async def _on_fromnum(self, _sender, data: bytearray):
        """Callback when fromNum characteristic notifies — new data available."""
        await self._drain_fromradio()

    async def _drain_fromradio(self):
        """Read all available packets from fromRadio characteristic."""
        if not self._client:
            return
        while True:
            try:
                data = await self._client.read_gatt_char(FROMRADIO_UUID)
                if not data or len(data) == 0:
                    break
                self._parse_fromradio(bytes(data))
            except Exception as e:
                log.debug(f"Drain done: {e}")
                break

    def _parse_fromradio(self, data: bytes):
        """Parse a fromRadio protobuf packet.

        Minimal protobuf parsing without full protobuf dependency.
        Meshtastic fromRadio is a oneof — we care about mesh_packet (field 1).

        Wire format:
          field 1 (mesh_packet): tag=0x0a, length-delimited
            field 1 (from): tag=0x0d, fixed32
            field 2 (to): tag=0x15, fixed32
            field 3 (channel): tag=0x18, varint
            field 9 (decoded): tag=0x4a, length-delimited
              field 1 (portnum): tag=0x08, varint
              field 2 (payload): tag=0x12, length-delimited
        """
        try:
            msg = self._decode_mesh_packet(data)
            if msg:
                self._message_queue.put_nowait(msg)
        except Exception as e:
            log.debug(f"Parse error: {e}")

    def _decode_mesh_packet(self, data: bytes) -> Optional[MeshMessage]:
        """Best-effort decode of a Meshtastic fromRadio containing a MeshPacket."""
        if len(data) < 4:
            return None

        # Check if this is a mesh_packet (field 1 = tag 0x0a)
        if data[0] != 0x0a:
            return None

        # For robust parsing, try the meshtastic protobuf library first
        try:
            return self._decode_with_protobuf(data)
        except Exception:
            pass

        # Fallback: minimal manual decode
        return self._decode_manual(data)

    def _decode_with_protobuf(self, data: bytes) -> Optional[MeshMessage]:
        """Decode using meshtastic protobuf library if available."""
        from meshtastic.protobuf import mesh_pb2
        fr = mesh_pb2.FromRadio()
        fr.ParseFromString(data)

        if not fr.HasField("packet"):
            return None

        pkt = fr.packet
        if not pkt.HasField("decoded"):
            return None  # encrypted packet we can't read

        decoded = pkt.decoded
        sender_id = pkt.from_
        sender_name = self._node_db.get(sender_id, "")
        portnum = decoded.portnum
        payload = decoded.payload

        text = ""
        position = None

        if portnum == PORTNUM_TEXT:
            text = payload.decode("utf-8", errors="replace")
        elif portnum == PORTNUM_POSITION:
            try:
                from meshtastic.protobuf import mesh_pb2 as mp
                pos = mp.Position()
                pos.ParseFromString(payload)
                position = {
                    "lat": pos.latitude_i * 1e-7,
                    "lon": pos.longitude_i * 1e-7,
                    "alt": pos.altitude,
                }
                text = f"{position['lat']:.6f},{position['lon']:.6f}"
            except Exception:
                text = payload.hex()
        elif portnum == PORTNUM_NODEINFO:
            try:
                from meshtastic.protobuf import mesh_pb2 as mp
                info = mp.User()
                info.ParseFromString(payload)
                self._node_db[sender_id] = info.short_name or info.long_name
                sender_name = info.short_name or info.long_name
                text = f"nodeinfo: {info.long_name}"
            except Exception:
                text = payload.hex()
        else:
            text = payload.hex()[:200]

        return MeshMessage(
            sender_id=sender_id,
            sender_name=sender_name,
            portnum=portnum,
            text=text,
            channel=pkt.channel,
            timestamp=time.time(),
            position=position,
            raw=data,
        )

    def _decode_manual(self, data: bytes) -> Optional[MeshMessage]:
        """Minimal protobuf decode without library. Handles TEXT_MESSAGE_APP."""
        # This is fragile but works for the common case of text messages.
        # Walk the wire format looking for the payload.
        try:
            idx = 0
            sender_id = 0
            channel = 0
            portnum = 0
            payload = b""

            while idx < len(data):
                if idx >= len(data):
                    break
                tag_byte = data[idx]
                field_num = tag_byte >> 3
                wire_type = tag_byte & 0x07
                idx += 1

                if wire_type == 0:  # varint
                    val = 0
                    shift = 0
                    while idx < len(data):
                        b = data[idx]; idx += 1
                        val |= (b & 0x7f) << shift
                        shift += 7
                        if not (b & 0x80):
                            break
                    if field_num == 1 and portnum == 0:
                        portnum = val
                    elif field_num == 3:
                        channel = val
                elif wire_type == 2:  # length-delimited
                    length = 0
                    shift = 0
                    while idx < len(data):
                        b = data[idx]; idx += 1
                        length |= (b & 0x7f) << shift
                        shift += 7
                        if not (b & 0x80):
                            break
                    chunk = data[idx:idx + length]
                    idx += length
                    # Recurse into submessages
                    if field_num == 2 and len(chunk) > 0:
                        payload = chunk
                elif wire_type == 5:  # fixed32
                    if idx + 4 <= len(data):
                        val = struct.unpack("<I", data[idx:idx + 4])[0]
                        idx += 4
                        if field_num == 1:
                            sender_id = val
                else:
                    break  # unknown wire type, bail

            if portnum == PORTNUM_TEXT and payload:
                text = payload.decode("utf-8", errors="replace")
            elif payload:
                text = payload.hex()[:200]
            else:
                return None

            return MeshMessage(
                sender_id=sender_id,
                sender_name=self._node_db.get(sender_id, ""),
                portnum=portnum,
                text=text if portnum == PORTNUM_TEXT else payload.hex()[:200],
                channel=channel,
                timestamp=time.time(),
                raw=data,
            )
        except Exception:
            return None

    async def send_text(self, text: str, channel: int = 0) -> bool:
        """Send a text message to the mesh."""
        if not self.connected or not self._client:
            return False

        try:
            # Use meshtastic library if available
            from meshtastic.protobuf import mesh_pb2
            mp = mesh_pb2.MeshPacket()
            mp.decoded.portnum = PORTNUM_TEXT
            mp.decoded.payload = text.encode("utf-8")
            mp.channel = channel
            mp.want_ack = True

            tr = mesh_pb2.ToRadio()
            tr.packet.CopyFrom(mp)
            payload = tr.SerializeToString()

            await self._client.write_gatt_char(TORADIO_UUID, payload)
            log.info(f"Sent to mesh: {text[:80]}")
            return True
        except ImportError:
            log.warning("meshtastic protobuf required for sending. pip install meshtastic")
            return False
        except Exception as e:
            log.error(f"Send failed: {e}")
            return False

    async def receive(self) -> AsyncIterator[MeshMessage]:
        """Async iterator yielding received mesh messages.

        Reconnects automatically with exponential backoff when the BLE
        connection drops (phone screen-off, Meshtastic sleep, range loss).
        The iterator never terminates — it yields messages and blocks
        between them, recovering from connection loss transparently.
        """
        while True:
            try:
                msg = await asyncio.wait_for(self._message_queue.get(), timeout=1.0)
                yield msg
            except asyncio.TimeoutError:
                # Periodic health check — BLE client may have silently dropped
                if not self.connected:
                    log.warning("BLE connection lost — starting reconnect loop")
                    # Drain any stale queue entries before reconnecting
                    while not self._message_queue.empty():
                        try:
                            self._message_queue.get_nowait()
                        except asyncio.QueueEmpty:
                            break
                    await self._reconnect.run_until_connected(self.connect)
                    log.info("Reconnected to Meshtastic node")
                continue
            except Exception as e:
                log.error(f"Receive error: {e}")
                await asyncio.sleep(1)
