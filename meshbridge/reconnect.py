"""Exponential-backoff reconnect manager for MeshBridge transports.

Replaces the naive `asyncio.sleep(interval) + connect()` pattern with
a proper backoff engine that handles phone screen-off, Meshtastic sleep
cycles, and Termux battery cuts without hammering the BLE stack.
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Optional

log = logging.getLogger("meshbridge.reconnect")


class ReconnectManager:
    """Exponential backoff with jitter for transport reconnections.

    Usage::

        mgr = ReconnectManager()
        while not connected:
            await mgr.wait()
            connected = await transport.connect()
            if connected:
                mgr.reset()

    Backoff sequence (default params, no jitter):
        attempt 0 →  5s
        attempt 1 → 10s
        attempt 2 → 20s
        attempt 3 → 40s
        attempt 4 → 80s
        attempt 5 → 160s
        attempt 6+ → 300s (capped)
    """

    def __init__(
        self,
        min_s: float = 5.0,
        max_s: float = 300.0,
        factor: float = 2.0,
        jitter: float = 0.2,
    ):
        """
        Args:
            min_s:   Minimum wait in seconds (first attempt).
            max_s:   Maximum wait cap in seconds.
            factor:  Multiplicative backoff factor per attempt.
            jitter:  Fractional jitter ±fraction of the computed delay.
                     0.2 = ±20%. Prevents thundering-herd when multiple
                     nodes reconnect simultaneously.
        """
        self.min_s = min_s
        self.max_s = max_s
        self.factor = factor
        self.jitter = jitter

        self._attempt = 0
        self._last_success: float = 0.0
        self._reconnecting = False

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def reset(self):
        """Call after a successful connection. Resets attempt counter."""
        self._attempt = 0
        self._last_success = time.time()
        self._reconnecting = False
        log.debug("Reconnect: reset (connection successful)")

    @property
    def attempt(self) -> int:
        """Current attempt number (0 = first retry)."""
        return self._attempt

    @property
    def is_reconnecting(self) -> bool:
        """True while in the middle of a reconnect loop."""
        return self._reconnecting

    @property
    def next_delay_s(self) -> float:
        """Compute the next wait duration without consuming it."""
        raw = min(self.min_s * (self.factor ** self._attempt), self.max_s)
        jitter_range = raw * self.jitter
        jitter_val = jitter_range * (random.random() * 2.0 - 1.0)
        return max(1.0, raw + jitter_val)

    async def wait(self):
        """Sleep for the current backoff delay, then increment the counter.

        Logs the attempt so the operator knows the bridge is alive and
        trying rather than silently dead.
        """
        self._reconnecting = True
        delay = self.next_delay_s
        log.info(
            f"Reconnect attempt {self._attempt + 1} in {delay:.1f}s "
            f"(max backoff: {self.max_s:.0f}s)"
        )
        await asyncio.sleep(delay)
        self._attempt += 1

    async def run_until_connected(self, connect_fn) -> bool:
        """Convenience: call connect_fn() with backoff until it returns True.

        Args:
            connect_fn: async callable → bool

        Returns:
            True when connected, never returns False (loops forever).
        """
        while True:
            try:
                ok = await connect_fn()
                if ok:
                    self.reset()
                    return True
            except Exception as e:
                log.debug(f"Reconnect attempt raised: {e}")
            await self.wait()
