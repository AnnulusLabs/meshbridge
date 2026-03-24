"""MeshBridge main loop — connects BLE mesh to satellite SMS."""
from __future__ import annotations

import asyncio
import logging
import signal
import sys
import time
from typing import Optional

from .ble import MeshtasticBLE, MeshMessage, PORTNUM_TEXT, PORTNUM_POSITION
from .config import Config, load_config
from .lorawan import try_decode_lorawan
from .satellite import SatelliteBridge, DryRunBridge, Priority, classify_priority
from .sensors import SensorRelay

log = logging.getLogger("meshbridge")

BANNER = """
╔══════════════════════════════════════╗
║  MeshBridge v0.1.0                   ║
║  LoRa mesh → satellite uplink        ║
║  AnnulusLabs LLC — Taos, NM          ║
╚══════════════════════════════════════╝
"""


class Bridge:
    """Main bridge orchestrator."""

    def __init__(self, config: Config):
        self.config = config
        self.mesh = MeshtasticBLE(config.meshtastic)
        self.sat: SatelliteBridge = (
            SatelliteBridge(config.bridge) if not config.verbose
            else DryRunBridge(config.bridge)
        )
        self.sensor_relay = SensorRelay(config, mesh=self.mesh, sat=self.sat)
        self._running = False
        self._stats = {
            "mesh_rx": 0,
            "mesh_tx": 0,
            "sat_tx": 0,
            "sat_rx": 0,
            "lorawan_rx": 0,
            "errors": 0,
            "started": 0.0,
        }

    async def start(self):
        """Start the bridge."""
        self._running = True
        self._stats["started"] = time.time()

        log.info("Connecting to Meshtastic node...")
        connected = await self.mesh.connect()
        if not connected:
            log.error("Failed to connect to Meshtastic. Check BLE and try again.")
            return

        log.info("Bridge active. Ctrl+C to stop.")

        # Run all bridge tasks concurrently
        tasks = [
            asyncio.create_task(self._mesh_to_sat()),
            asyncio.create_task(self._sat_to_mesh()),
            asyncio.create_task(self._queue_flusher()),
            asyncio.create_task(self._status_reporter()),
        ]
        if self.sensor_relay.enabled:
            tasks.append(asyncio.create_task(self.sensor_relay.run()))
            log.info("Sensor relay active")

        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            pass
        finally:
            await self.stop()

    async def stop(self):
        """Clean shutdown."""
        self._running = False
        await self.mesh.disconnect()
        log.info("Bridge stopped.")
        self._print_stats()

    async def _mesh_to_sat(self):
        """Forward mesh messages to satellite contacts.

        Uses the priority queue so:
          - SOS-keyword text messages jump the queue (Priority.EMERGENCY)
          - Position packets route at Priority.POSITION
          - Normal text routes at Priority.TEXT
          - LoRaWAN sensor data routes at Priority.SENSOR
        """
        mode = self.config.bridge.mode
        if mode == "sat_to_mesh":
            return  # this direction disabled

        async for msg in self.mesh.receive():
            if not self._running:
                break

            self._stats["mesh_rx"] += 1

            # Text messages — classify priority by keyword scan
            if msg.is_text:
                sms_text = msg.format_for_sms(self.config.bridge.prefix_tag)
                priority = classify_priority(msg.text, Priority.TEXT)
                enqueued = await self.sat.broadcast_to_contacts(
                    sms_text, priority=priority
                )
                if enqueued:
                    self._stats["sat_tx"] += enqueued
                    log.info(
                        f"→ SAT [{priority.name}] ({enqueued}): {sms_text[:60]}"
                    )

            # Position messages — forward to emergency contacts at elevated priority
            elif msg.is_position and msg.position:
                sms_text = msg.format_for_sms(self.config.bridge.prefix_tag)
                enqueued = await self.sat.broadcast_to_contacts(
                    sms_text, emergency=True, priority=Priority.POSITION
                )
                if enqueued:
                    self._stats["sat_tx"] += enqueued

            # LoRaWAN sensor data — try to decode and relay at lowest priority
            elif self.config.lorawan.enabled:
                device_id = f"!{msg.sender_id:08x}"
                pkt = try_decode_lorawan(device_id, msg.raw)
                if pkt:
                    self._stats["lorawan_rx"] += 1
                    sms_text = pkt.format_for_sms()
                    enqueued = await self.sat.broadcast_to_contacts(
                        sms_text, priority=Priority.SENSOR
                    )
                    if enqueued:
                        self._stats["sat_tx"] += enqueued

    async def _sat_to_mesh(self):
        """Poll for incoming satellite SMS and inject into mesh."""
        mode = self.config.bridge.mode
        if mode == "mesh_to_sat":
            return  # this direction disabled

        while self._running:
            try:
                messages = await self.sat.poll_incoming()
                for msg in messages:
                    self._stats["sat_rx"] += 1
                    mesh_text = msg.mesh_text
                    if mesh_text:
                        prefix = f"[SAT {msg.sender[-4:]}]"
                        full_text = f"{prefix} {mesh_text}"
                        if await self.mesh.send_text(full_text, self.config.meshtastic.channel):
                            self._stats["mesh_tx"] += 1
                            log.info(f"← MESH: {full_text[:60]}")
            except Exception as e:
                self._stats["errors"] += 1
                log.error(f"Sat poll error: {e}")

            await asyncio.sleep(10)  # poll every 10s

    async def _queue_flusher(self):
        """Periodically flush queued messages.

        Runs the batch flush every batch_window_s (default 5s) for the
        in-memory priority queue, and every 60s for the on-disk
        store-and-forward queue (which handles cross-session persistence).
        """
        disk_flush_interval = 60
        last_disk_flush = time.time()

        while self._running:
            # Tight loop to honour the batch_window_s accurately
            await asyncio.sleep(max(1.0, self.sat._batch_window_s))
            try:
                # In-memory priority queue batch flush
                sent = await self.sat._batch_flush()
                if sent:
                    self._stats["sat_tx"] += sent

                # Periodic on-disk queue flush
                if time.time() - last_disk_flush >= disk_flush_interval:
                    disk_sent = await self.sat.flush_queue()
                    if disk_sent:
                        self._stats["sat_tx"] += disk_sent
                    last_disk_flush = time.time()
            except Exception:
                pass

    async def _status_reporter(self):
        """Log status periodically."""
        while self._running:
            await asyncio.sleep(300)  # every 5 min
            self._print_stats()

    def _print_stats(self):
        uptime = time.time() - self._stats["started"]
        hrs = uptime / 3600
        log.info(
            f"STATS: {hrs:.1f}h | "
            f"mesh_rx={self._stats['mesh_rx']} mesh_tx={self._stats['mesh_tx']} | "
            f"sat_tx={self._stats['sat_tx']} sat_rx={self._stats['sat_rx']} | "
            f"lorawan={self._stats['lorawan_rx']} errors={self._stats['errors']}"
        )


def setup_logging(config: Config):
    """Configure logging for Termux."""
    level = logging.DEBUG if config.verbose else logging.INFO
    fmt = "%(asctime)s %(levelname)s %(name)s: %(message)s"
    datefmt = "%H:%M:%S"

    logging.basicConfig(level=level, format=fmt, datefmt=datefmt)

    # Also log to file
    try:
        from pathlib import Path
        log_path = Path.home() / ".meshbridge" / config.log_file
        log_path.parent.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(str(log_path))
        fh.setLevel(level)
        fh.setFormatter(logging.Formatter(fmt, datefmt))
        logging.getLogger().addHandler(fh)
    except Exception:
        pass


async def async_main(config: Config):
    """Async entry point."""
    bridge = Bridge(config)

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda: asyncio.create_task(bridge.stop()))
        except NotImplementedError:
            pass  # Windows

    await bridge.start()


def main():
    """CLI entry point."""
    import argparse

    parser = argparse.ArgumentParser(
        description="MeshBridge — Meshtastic-to-Satellite bridge"
    )
    parser.add_argument("-c", "--config", help="Config file path")
    parser.add_argument("-v", "--verbose", action="store_true", help="Verbose/dry-run mode")
    parser.add_argument("--scan", action="store_true", help="Scan for Meshtastic devices and exit")
    parser.add_argument("--ble", help="BLE address to connect to")
    parser.add_argument("--contacts", help="Comma-separated satellite contact numbers")
    args = parser.parse_args()

    config = load_config(args.config)
    if args.verbose:
        config.verbose = True
    if args.ble:
        config.meshtastic.ble_address = args.ble
    if args.contacts:
        config.bridge.satellite_contacts = args.contacts.split(",")

    setup_logging(config)
    print(BANNER)

    if args.scan:
        # Scan-only mode
        async def do_scan():
            mesh = MeshtasticBLE(config.meshtastic)
            devices = await mesh.scan()
            if devices:
                print(f"\nFound {len(devices)} device(s):")
                for d in devices:
                    print(f"  {d['name']} [{d['address']}] rssi={d.get('rssi', '?')}")
            else:
                print("\nNo Meshtastic devices found.")
                print("Make sure your device is powered on and BLE is enabled.")
        asyncio.run(do_scan())
        return

    # Validate config
    if not config.bridge.satellite_contacts:
        log.warning("No satellite contacts configured. Set in config or --contacts")
        log.warning("Running in receive-only mode until contacts are configured.")

    asyncio.run(async_main(config))
