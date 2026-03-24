"""LoRaWAN bridge — parse LoRaWAN sensor packets received via Meshtastic.

When a Meshtastic node is configured as a LoRaWAN-to-mesh gateway,
sensor data arrives as mesh packets with PORTNUM_PRIVATE_APP or similar.
This module decodes common LoRaWAN sensor payloads (CayenneLPP, etc.)
and formats them for satellite relay.

For full LoRaWAN gateway functionality, the ESP32+SX1262 (HyperWave)
can run a minimal single-channel concentrator on a separate frequency
and inject received LoRaWAN packets into the Meshtastic mesh.
"""
from __future__ import annotations

import logging
import struct
from dataclasses import dataclass
from typing import Dict, List, Optional

from .config import LoRaWANConfig

log = logging.getLogger("meshbridge.lorawan")


# CayenneLPP type IDs
LPP_DIGITAL_INPUT  = 0
LPP_DIGITAL_OUTPUT = 1
LPP_ANALOG_INPUT   = 2
LPP_ANALOG_OUTPUT  = 3
LPP_LUMINOSITY     = 101
LPP_PRESENCE       = 102
LPP_TEMPERATURE    = 103
LPP_HUMIDITY       = 104
LPP_ACCELEROMETER  = 113
LPP_BAROMETER      = 115
LPP_VOLTAGE        = 116
LPP_CURRENT        = 117
LPP_GPS            = 136

LPP_NAMES = {
    LPP_DIGITAL_INPUT: "din", LPP_DIGITAL_OUTPUT: "dout",
    LPP_ANALOG_INPUT: "ain", LPP_ANALOG_OUTPUT: "aout",
    LPP_LUMINOSITY: "lux", LPP_PRESENCE: "presence",
    LPP_TEMPERATURE: "temp", LPP_HUMIDITY: "humidity",
    LPP_ACCELEROMETER: "accel", LPP_BAROMETER: "baro",
    LPP_VOLTAGE: "voltage", LPP_CURRENT: "current",
    LPP_GPS: "gps",
}

LPP_SIZES = {
    LPP_DIGITAL_INPUT: 1, LPP_DIGITAL_OUTPUT: 1,
    LPP_ANALOG_INPUT: 2, LPP_ANALOG_OUTPUT: 2,
    LPP_LUMINOSITY: 2, LPP_PRESENCE: 1,
    LPP_TEMPERATURE: 2, LPP_HUMIDITY: 1,
    LPP_ACCELEROMETER: 6, LPP_BAROMETER: 2,
    LPP_VOLTAGE: 2, LPP_CURRENT: 2,
    LPP_GPS: 9,
}


@dataclass
class SensorReading:
    """A single sensor reading from a LoRaWAN device."""
    channel: int
    type_name: str
    value: float
    unit: str = ""

    def __str__(self):
        if self.unit:
            return f"{self.type_name}={self.value:.2f}{self.unit}"
        return f"{self.type_name}={self.value:.2f}"


@dataclass
class LoRaWANPacket:
    """Decoded LoRaWAN sensor packet."""
    device_id: str
    readings: List[SensorReading]
    raw: bytes = b""

    def format_for_sms(self, prefix: str = "[LORA]") -> str:
        """Compact format for satellite SMS."""
        readings_str = " ".join(str(r) for r in self.readings)
        return f"{prefix} {self.device_id}: {readings_str}"

    def format_for_mqtt(self) -> Dict:
        """JSON format for MQTT."""
        return {
            "device": self.device_id,
            "readings": [
                {"ch": r.channel, "type": r.type_name, "value": r.value, "unit": r.unit}
                for r in self.readings
            ],
        }


def decode_cayenne_lpp(payload: bytes) -> List[SensorReading]:
    """Decode CayenneLPP payload into sensor readings."""
    readings = []
    idx = 0

    while idx < len(payload) - 1:
        channel = payload[idx]; idx += 1
        type_id = payload[idx]; idx += 1
        size = LPP_SIZES.get(type_id)
        name = LPP_NAMES.get(type_id, f"type_{type_id}")

        if size is None or idx + size > len(payload):
            break

        chunk = payload[idx:idx + size]
        idx += size

        try:
            if type_id in (LPP_DIGITAL_INPUT, LPP_DIGITAL_OUTPUT, LPP_PRESENCE):
                readings.append(SensorReading(channel, name, float(chunk[0])))

            elif type_id in (LPP_ANALOG_INPUT, LPP_ANALOG_OUTPUT):
                val = struct.unpack(">h", chunk)[0] / 100.0
                readings.append(SensorReading(channel, name, val))

            elif type_id == LPP_TEMPERATURE:
                val = struct.unpack(">h", chunk)[0] / 10.0
                readings.append(SensorReading(channel, name, val, "°C"))

            elif type_id == LPP_HUMIDITY:
                val = chunk[0] / 2.0
                readings.append(SensorReading(channel, name, val, "%"))

            elif type_id == LPP_LUMINOSITY:
                val = struct.unpack(">H", chunk)[0]
                readings.append(SensorReading(channel, name, float(val), "lux"))

            elif type_id == LPP_BAROMETER:
                val = struct.unpack(">H", chunk)[0] / 10.0
                readings.append(SensorReading(channel, name, val, "hPa"))

            elif type_id == LPP_VOLTAGE:
                val = struct.unpack(">H", chunk)[0] / 100.0
                readings.append(SensorReading(channel, name, val, "V"))

            elif type_id == LPP_CURRENT:
                val = struct.unpack(">H", chunk)[0] / 1000.0
                readings.append(SensorReading(channel, name, val, "A"))

            elif type_id == LPP_GPS:
                lat = struct.unpack(">i", b'\x00' + chunk[0:3])[0] / 10000.0
                lon = struct.unpack(">i", b'\x00' + chunk[3:6])[0] / 10000.0
                alt = struct.unpack(">i", b'\x00' + chunk[6:9])[0] / 100.0
                # Sign extension for negative values
                if chunk[0] & 0x80: lat -= 1677721.6
                if chunk[3] & 0x80: lon -= 1677721.6
                readings.append(SensorReading(channel, "lat", lat, "°"))
                readings.append(SensorReading(channel, "lon", lon, "°"))
                readings.append(SensorReading(channel, "alt", alt, "m"))

            elif type_id == LPP_ACCELEROMETER:
                x = struct.unpack(">h", chunk[0:2])[0] / 1000.0
                y = struct.unpack(">h", chunk[2:4])[0] / 1000.0
                z = struct.unpack(">h", chunk[4:6])[0] / 1000.0
                readings.append(SensorReading(channel, "accel_x", x, "g"))
                readings.append(SensorReading(channel, "accel_y", y, "g"))
                readings.append(SensorReading(channel, "accel_z", z, "g"))

        except Exception as e:
            log.debug(f"LPP decode error at ch={channel} type={type_id}: {e}")

    return readings


def try_decode_lorawan(device_id: str, payload: bytes) -> Optional[LoRaWANPacket]:
    """Attempt to decode a payload as LoRaWAN sensor data.

    Tries CayenneLPP first, then raw hex fallback.
    """
    if not payload or len(payload) < 2:
        return None

    readings = decode_cayenne_lpp(payload)
    if readings:
        return LoRaWANPacket(device_id=device_id, readings=readings, raw=payload)

    # Could add other decoders here (TheThingsNetwork, etc.)
    return None
