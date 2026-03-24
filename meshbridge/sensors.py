"""Hardware sensor relay for MeshBridge.

Reads local sensors (Geiger counter CPM, NanoVNA S11, EcoFlow battery SOC)
and broadcasts readings over the Meshtastic mesh as periodic text messages.
Readings are also formatted as CayenneLPP for LoRaWAN-style satellite relay.

Supported sensors:
  - GeigerReader   : GMC-300E (USB serial, GETCPM command)
  - EcoFlowReader  : EcoFlow Delta 2 (UDP broadcast on LAN port 4000)
  - NanoVNAReader  : NanoVNA F V2 (USB serial, SINGLEFREQ command)

Each reader is independent and optional.  Only readers whose config section
has enabled=true are instantiated.  Failures in one reader never block others.
"""
from __future__ import annotations

import asyncio
import json
import logging
import socket
import struct
import time
from dataclasses import dataclass
from typing import List, Optional

log = logging.getLogger("meshbridge.sensors")


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class SensorSample:
    """One reading from one sensor."""
    source: str    # "geiger" | "nanovna" | "ecoflow"
    label: str     # "cpm" | "s11_db" | "soc_pct" | "watts_in" etc.
    value: float
    unit: str
    timestamp: float

    def to_mesh_text(self, prefix: str = "[SENSOR]") -> str:
        """Compact text for Meshtastic mesh broadcast."""
        val_str = f"{self.value:.1f}" if self.unit else f"{self.value:.2f}"
        return f"{prefix} {self.source} {self.label}={val_str}{self.unit}"

    def to_sms(self) -> str:
        """Same compact format used for satellite relay."""
        return self.to_mesh_text()

    def to_cayenne_lpp(self, channel: int = 0) -> bytes:
        """Encode as a single CayenneLPP analog-input record.

        Uses type 0x02 (ANALOG_INPUT, resolution 0.01) for all readings.
        Caller should multiply sensor channels by a stable convention so
        the same channel always carries the same physical quantity.

        Returns empty bytes if value would overflow int16.
        """
        scaled = int(round(self.value * 100))
        if not (-32768 <= scaled <= 32767):
            return b""
        return bytes([channel & 0xFF, 0x02]) + struct.pack(">h", scaled)


# ---------------------------------------------------------------------------
# Individual sensor readers
# ---------------------------------------------------------------------------

class GeigerReader:
    """Read CPM from a GQ GMC-300E / GMC-500 over USB serial.

    Protocol: send b'<GETCPM>>', read 4-byte big-endian response.
    Baud rate: 57600 for GMC-300E, 115200 for GMC-500+.
    """

    def __init__(self, port: str = "/dev/ttyUSB0", baud: int = 57600):
        self.port = port
        self.baud = baud

    async def read(self) -> Optional[SensorSample]:
        """Return a CPM reading, or None on error."""
        try:
            loop = asyncio.get_event_loop()
            return await asyncio.wait_for(
                loop.run_in_executor(None, self._blocking_read),
                timeout=5.0,
            )
        except asyncio.TimeoutError:
            log.warning(f"Geiger read timeout on {self.port}")
            return None
        except Exception as e:
            log.debug(f"Geiger read error: {e}")
            return None

    def _blocking_read(self) -> Optional[SensorSample]:
        try:
            import serial  # type: ignore
        except ImportError:
            log.warning("pyserial required for Geiger reader: pip install pyserial")
            return None

        try:
            with serial.Serial(self.port, self.baud, timeout=3) as ser:
                ser.reset_input_buffer()
                ser.write(b"<GETCPM>>")
                resp = ser.read(4)
                if len(resp) < 4:
                    log.warning(f"Geiger short read: {resp.hex()}")
                    return None
                # High byte has bit 14 set as a validity flag on some models
                cpm = ((resp[0] & 0x3F) << 8) | resp[1]
                return SensorSample(
                    source="geiger",
                    label="cpm",
                    value=float(cpm),
                    unit="CPM",
                    timestamp=time.time(),
                )
        except Exception as e:
            log.debug(f"Geiger serial error: {e}")
            return None


class EcoFlowReader:
    """Read EcoFlow Delta 2 battery data from LAN UDP broadcast.

    EcoFlow devices broadcast a JSON status packet to 255.255.255.255:4000
    roughly every 5 seconds when connected to a local network.

    Extracted fields:
      - soc_pct    : state of charge 0–100
      - watts_in   : input power (solar + AC)
      - watts_out  : output power (AC + DC loads)
    """

    UDP_PORT = 4000
    LISTEN_ADDR = "0.0.0.0"
    RECV_TIMEOUT = 10.0  # seconds to wait for a broadcast

    async def read(self) -> Optional[List[SensorSample]]:
        """Return a list of SensorSamples from the next broadcast, or None."""
        try:
            loop = asyncio.get_event_loop()
            return await asyncio.wait_for(
                loop.run_in_executor(None, self._blocking_read),
                timeout=self.RECV_TIMEOUT + 1.0,
            )
        except asyncio.TimeoutError:
            log.debug("EcoFlow broadcast timeout — device may be off or on different subnet")
            return None
        except Exception as e:
            log.debug(f"EcoFlow read error: {e}")
            return None

    def _blocking_read(self) -> Optional[List[SensorSample]]:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.settimeout(self.RECV_TIMEOUT)
            sock.bind((self.LISTEN_ADDR, self.UDP_PORT))
            data, addr = sock.recvfrom(4096)
            sock.close()
        except socket.timeout:
            return None
        except Exception as e:
            log.debug(f"EcoFlow socket error: {e}")
            return None

        try:
            payload = json.loads(data.decode("utf-8", errors="replace"))
        except json.JSONDecodeError:
            # Try finding JSON within a binary envelope
            start = data.find(b"{")
            if start < 0:
                return None
            try:
                payload = json.loads(data[start:].decode("utf-8", errors="replace"))
            except Exception:
                return None

        now = time.time()
        samples: List[SensorSample] = []

        # EcoFlow broadcasts vary by firmware — try multiple key names
        soc = (
            payload.get("soc")
            or payload.get("socValue")
            or payload.get("data", {}).get("soc")
        )
        watts_in = (
            payload.get("wattsIn")
            or payload.get("inputPower")
            or payload.get("data", {}).get("inputWatts")
        )
        watts_out = (
            payload.get("wattsOut")
            or payload.get("outputPower")
            or payload.get("data", {}).get("outputWatts")
        )

        if soc is not None:
            samples.append(SensorSample("ecoflow", "soc_pct", float(soc), "%", now))
        if watts_in is not None:
            samples.append(SensorSample("ecoflow", "watts_in", float(watts_in), "W", now))
        if watts_out is not None:
            samples.append(SensorSample("ecoflow", "watts_out", float(watts_out), "W", now))

        return samples if samples else None


class NanoVNAReader:
    """Read a spot S11 measurement from a NanoVNA F V2 over USB serial.

    The NanoVNA serial protocol accepts simple line commands.
    We use `scan <start> <stop> <points>` with a 1-point scan to get
    the S11 reflection at a single frequency.
    """

    def __init__(self, port: str = "/dev/ttyUSB1", baud: int = 115200):
        self.port = port
        self.baud = baud

    async def read_s11_db(self, freq_hz: int = 433_000_000) -> Optional[SensorSample]:
        """Return S11 in dBFS at freq_hz, or None on error."""
        try:
            loop = asyncio.get_event_loop()
            return await asyncio.wait_for(
                loop.run_in_executor(None, self._blocking_read, freq_hz),
                timeout=8.0,
            )
        except asyncio.TimeoutError:
            log.warning(f"NanoVNA read timeout on {self.port}")
            return None
        except Exception as e:
            log.debug(f"NanoVNA read error: {e}")
            return None

    def _blocking_read(self, freq_hz: int) -> Optional[SensorSample]:
        try:
            import serial  # type: ignore
        except ImportError:
            log.warning("pyserial required for NanoVNA reader: pip install pyserial")
            return None

        try:
            with serial.Serial(self.port, self.baud, timeout=5) as ser:
                ser.reset_input_buffer()
                # Single-point scan: scan <start> <stop> <points>
                cmd = f"scan {freq_hz} {freq_hz} 1\r\n"
                ser.write(cmd.encode())
                # Response: "<re> <im>\r\n" where re/im are float strings
                line = ""
                deadline = time.time() + 5.0
                while time.time() < deadline:
                    chunk = ser.read_until(b"\n").decode("utf-8", errors="replace")
                    line = chunk.strip()
                    if line and not line.startswith("scan"):
                        break

                if not line:
                    return None

                parts = line.split()
                if len(parts) < 2:
                    return None

                re_val = float(parts[0])
                im_val = float(parts[1])
                # |S11| in linear, convert to dB
                magnitude = (re_val ** 2 + im_val ** 2) ** 0.5
                if magnitude <= 0:
                    return None
                import math
                s11_db = 20.0 * math.log10(magnitude)

                return SensorSample(
                    source="nanovna",
                    label="s11_db",
                    value=round(s11_db, 2),
                    unit="dB",
                    timestamp=time.time(),
                )
        except Exception as e:
            log.debug(f"NanoVNA serial error: {e}")
            return None


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------

class SensorRelay:
    """Periodically reads all enabled sensors and broadcasts via mesh and sat.

    Each sensor runs independently.  A failed read is logged and skipped —
    it never blocks the other sensors or the main bridge loop.

    Usage (inside Bridge.start())::

        relay = SensorRelay(config, mesh=self.mesh, sat=self.sat)
        tasks.append(asyncio.create_task(relay.run()))
    """

    def __init__(self, config, mesh, sat):
        """
        Args:
            config: The top-level Config object (reads config.sensors).
            mesh:   MeshtasticBLE instance for mesh broadcasts.
            sat:    SatelliteBridge instance for satellite relay.
        """
        self.config = config
        self.mesh = mesh
        self.sat = sat
        self._readers: List = []
        self._running = False

        sc = getattr(config, "sensors", None)
        if sc is None or not getattr(sc, "enabled", False):
            return

        self.interval_s: float = getattr(sc, "interval_s", 300.0)

        # Geiger
        gc = getattr(sc, "geiger", None)
        if gc and getattr(gc, "enabled", False):
            self._readers.append(GeigerReader(
                port=getattr(gc, "port", "/dev/ttyUSB0"),
                baud=getattr(gc, "baud", 57600),
            ))
            log.info(f"Sensor relay: Geiger enabled on {gc.port}")

        # EcoFlow
        ec = getattr(sc, "ecoflow", None)
        if ec and getattr(ec, "enabled", False):
            self._readers.append(EcoFlowReader())
            log.info("Sensor relay: EcoFlow enabled")

        # NanoVNA
        nv = getattr(sc, "nanovna", None)
        if nv and getattr(nv, "enabled", False):
            freq_mhz = getattr(nv, "spot_freq_mhz", 433.0)
            reader = NanoVNAReader(
                port=getattr(nv, "port", "/dev/ttyUSB1"),
                baud=getattr(nv, "baud", 115200),
            )
            reader._spot_freq_hz = int(freq_mhz * 1_000_000)
            self._readers.append(reader)
            log.info(f"Sensor relay: NanoVNA enabled on {nv.port} @ {freq_mhz} MHz")

    @property
    def enabled(self) -> bool:
        return len(self._readers) > 0

    async def run(self):
        """Main sensor relay loop.  Runs until Bridge sets _running=False."""
        if not self.enabled:
            log.debug("Sensor relay: no readers configured, skipping")
            return

        self._running = True
        log.info(
            f"Sensor relay started: {len(self._readers)} reader(s), "
            f"interval={self.interval_s}s"
        )

        while self._running:
            await self._read_and_relay()
            await asyncio.sleep(self.interval_s)

    async def _read_and_relay(self):
        """Read all sensors and send results to mesh + satellite."""
        for reader in self._readers:
            try:
                samples = await self._read_one(reader)
                if not samples:
                    continue
                for sample in samples:
                    await self._relay_sample(sample)
            except Exception as e:
                log.error(f"Sensor relay error ({reader.__class__.__name__}): {e}")

    async def _read_one(self, reader) -> List[SensorSample]:
        """Dispatch to the right read method and always return a list."""
        if isinstance(reader, GeigerReader):
            s = await reader.read()
            return [s] if s else []
        elif isinstance(reader, EcoFlowReader):
            result = await reader.read()
            return result if result else []
        elif isinstance(reader, NanoVNAReader):
            freq_hz = getattr(reader, "_spot_freq_hz", 433_000_000)
            s = await reader.read_s11_db(freq_hz)
            return [s] if s else []
        else:
            log.warning(f"Unknown reader type: {reader.__class__.__name__}")
            return []

    async def _relay_sample(self, sample: SensorSample):
        """Send one sample to mesh and (if sat configured) satellite."""
        text = sample.to_mesh_text()
        log.info(f"Sensor: {text}")

        # Broadcast on mesh
        try:
            channel = getattr(self.config.meshtastic, "channel", 0)
            await self.mesh.send_text(text, channel)
        except Exception as e:
            log.debug(f"Sensor mesh relay error: {e}")

        # Enqueue for satellite at SENSOR priority (lowest urgency)
        try:
            from .satellite import Priority
            sat_text = sample.to_sms()
            for number in self.config.bridge.satellite_contacts:
                await self.sat.enqueue(number, sat_text, priority=Priority.SENSOR)
        except Exception as e:
            log.debug(f"Sensor sat relay error: {e}")
