"""Satellite SMS bridge — sends/receives SMS via Termux API.

On Samsung Galaxy with satellite connectivity (T-Mobile Starlink / Verizon Skylo),
SMS messages route through satellite when no cellular coverage exists.
The phone handles the sat negotiation transparently — we just send SMS.

Requires: pkg install termux-api
"""
from __future__ import annotations

import asyncio
import hashlib
import heapq
import json
import logging
import re
import subprocess
import time
from dataclasses import dataclass, field
from enum import IntEnum
from pathlib import Path
from typing import List, Optional, Tuple

from .config import BridgeConfig

# ---------------------------------------------------------------------------
# Message priority levels
# ---------------------------------------------------------------------------

class Priority(IntEnum):
    """Satellite outbound message priority.

    Lower value = higher urgency. EMERGENCY messages bypass the batch window
    and are flushed immediately. SENSOR messages are the lowest priority and
    are dropped first if the queue approaches capacity.
    """
    EMERGENCY = 0   # SOS, duress keywords, dead-man trigger
    POSITION  = 1   # GPS position packets
    TEXT      = 2   # normal Meshtastic text messages
    SENSOR    = 3   # periodic sensor telemetry
    DEBUG     = 4   # verbose / diagnostic


# SOS keyword patterns — any match in message text forces Priority.EMERGENCY
SOS_PATTERNS: List[re.Pattern] = [
    re.compile(r'\bSOS\b',        re.IGNORECASE),
    re.compile(r'\bMAYDAY\b',     re.IGNORECASE),
    re.compile(r'\bEMERGENCY\b',  re.IGNORECASE),
    re.compile(r'\bHELP\s+ME\b',  re.IGNORECASE),
    re.compile(r'\b911\b'),
    re.compile(r'\bPAN\s+PAN\b',  re.IGNORECASE),
]


def classify_priority(text: str, base: Priority = Priority.TEXT) -> Priority:
    """Return Priority.EMERGENCY if text matches an SOS pattern, else base."""
    if any(p.search(text) for p in SOS_PATTERNS):
        return Priority.EMERGENCY
    return base


@dataclass(order=True)
class _PQEntry:
    """Internal priority-queue entry. Ordered by (priority, queued_at)."""
    priority: int                   # IntEnum — lower = more urgent
    queued_at: float                # tie-break: earlier wins
    number: str  = field(compare=False)
    text: str    = field(compare=False)

log = logging.getLogger("meshbridge.satellite")


@dataclass
class SatMessage:
    """Inbound satellite SMS."""
    sender: str
    body: str
    timestamp: float
    is_mesh_relay: bool = False  # was this relayed from another bridge?

    @property
    def mesh_text(self) -> str:
        """Extract the text to inject into the mesh, stripping bridge prefix."""
        body = self.body
        # Strip [SAT] or [MESH] prefixes if this came from another bridge
        for pfx in ("[SAT]", "[MESH]", "[BRIDGE]"):
            if body.startswith(pfx):
                body = body[len(pfx):].strip()
                self.is_mesh_relay = True
        return body


class SatelliteBridge:
    """Bridge between Meshtastic mesh and satellite SMS via Termux API.

    Outbound: mesh message → termux-sms-send → satellite
    Inbound:  satellite SMS → termux-sms-list → mesh injection
    """

    def __init__(self, config: BridgeConfig):
        self.config = config
        self._last_poll_id: Optional[int] = None
        self._seen_hashes: dict[str, float] = {}  # hash -> timestamp for dedup

        # Legacy queue kept for flush_queue() compatibility
        self._send_queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue(
            maxsize=config.queue_max
        )

        # Priority queue — heap of _PQEntry, protected by _pq_lock
        self._pq: List[_PQEntry] = []
        self._pq_lock = asyncio.Lock()

        # Batch window: accumulate outbound messages for this many seconds,
        # then flush in priority order, concatenating same-number messages up
        # to SMS_MAX_CHARS per segment so we minimise satellite air time.
        self._batch_window_s: float = getattr(config, "batch_window_s", 5.0)
        self._last_batch_flush: float = 0.0

        self._queue_file = Path.home() / ".meshbridge" / "send_queue.jsonl"
        self._termux_available: Optional[bool] = None

    def _check_termux(self) -> bool:
        """Verify termux-api is available."""
        if self._termux_available is not None:
            return self._termux_available
        try:
            r = subprocess.run(
                ["termux-sms-list", "-l", "0"],
                capture_output=True, text=True, timeout=10
            )
            self._termux_available = r.returncode == 0
            if not self._termux_available:
                log.error("termux-api not available. Install: pkg install termux-api")
            return self._termux_available
        except FileNotFoundError:
            self._termux_available = False
            log.error("termux-sms-list not found. Install: pkg install termux-api")
            return False
        except Exception as e:
            self._termux_available = False
            log.error(f"termux check failed: {e}")
            return False

    def _dedup_key(self, text: str) -> str:
        """Generate dedup key for a message."""
        return hashlib.blake2b(text.encode(), digest_size=8).hexdigest()

    def _is_duplicate(self, text: str) -> bool:
        """Check if message was recently sent/received (dedup window)."""
        key = self._dedup_key(text)
        now = time.time()
        # Clean old entries
        self._seen_hashes = {
            k: t for k, t in self._seen_hashes.items()
            if now - t < self.config.dedup_window_s
        }
        if key in self._seen_hashes:
            return True
        self._seen_hashes[key] = now
        return False

    # ------------------------------------------------------------------
    # Priority queue interface
    # ------------------------------------------------------------------

    SMS_MAX_CHARS = 160  # Hard SMS segment boundary (GSM-7 encoding)

    async def enqueue(
        self,
        number: str,
        text: str,
        priority: Priority = Priority.TEXT,
    ) -> None:
        """Add a message to the outbound priority queue.

        EMERGENCY-priority messages automatically trigger an immediate
        flush — they are never held in the batch window.

        Args:
            number:   Destination phone number.
            text:     SMS body (will be truncated to SMS_MAX_CHARS if needed).
            priority: Message urgency level.
        """
        # Truncate to hard SMS limit before queuing
        if len(text) > self.SMS_MAX_CHARS:
            text = text[:self.SMS_MAX_CHARS - 1] + "…"

        entry = _PQEntry(
            priority=int(priority),
            queued_at=time.time(),
            number=number,
            text=text,
        )
        async with self._pq_lock:
            heapq.heappush(self._pq, entry)
            log.debug(
                f"Enqueued [{priority.name}] → {number}: {text[:50]}"
                f"  (queue depth={len(self._pq)})"
            )

        if priority == Priority.EMERGENCY:
            log.warning(f"EMERGENCY message detected — flushing immediately")
            await self.flush_immediately()

    async def flush_immediately(self) -> int:
        """Drain all queued messages right now, bypassing the batch window.

        Processes the heap in priority order, concatenating messages to the
        same number where possible to minimise SMS count.

        Returns:
            Number of SMS segments sent.
        """
        return await self._batch_flush(force=True)

    async def _batch_flush(self, force: bool = False) -> int:
        """Drain the priority queue, batching messages to the same number.

        Under normal operation this is called by Bridge._queue_flusher every
        batch_window_s seconds. Emergency messages call it with force=True.

        Strategy:
          1. Drain heap in priority order into a per-number accumulator.
          2. For each number, concatenate messages until the SMS segment
             boundary (SMS_MAX_CHARS) is hit, then send and start a new segment.
          3. Higher-priority messages are always placed first within a batch.

        Returns:
            Number of SMS sends attempted (may span multiple segments per number).
        """
        now = time.time()
        if not force and (now - self._last_batch_flush) < self._batch_window_s:
            return 0

        async with self._pq_lock:
            if not self._pq:
                return 0
            # Drain entire heap into a local list so we release the lock ASAP
            entries: List[_PQEntry] = []
            while self._pq:
                entries.append(heapq.heappop(self._pq))

        self._last_batch_flush = now

        # Build per-number ordered message lists (already sorted by heap)
        per_number: dict[str, List[_PQEntry]] = {}
        for e in entries:
            per_number.setdefault(e.number, []).append(e)

        total_sent = 0
        for number, msgs in per_number.items():
            # Concatenate into segments <= SMS_MAX_CHARS
            segment = ""
            sep = " | "
            for msg in msgs:
                candidate = (segment + sep + msg.text) if segment else msg.text
                if len(candidate) > self.SMS_MAX_CHARS and segment:
                    # Flush current segment before appending
                    if await self.send_sms(number, segment):
                        total_sent += 1
                    segment = msg.text
                else:
                    segment = candidate
            if segment:
                if await self.send_sms(number, segment):
                    total_sent += 1

        if total_sent:
            log.info(
                f"Batch flush: {total_sent} SMS sent "
                f"from {len(entries)} queued messages"
            )
        return total_sent

    # ------------------------------------------------------------------
    # Core SMS send
    # ------------------------------------------------------------------

    async def send_sms(self, number: str, text: str) -> bool:
        """Send SMS via termux-api. Routes through satellite when off-grid."""
        if not self._check_termux():
            return False

        if self._is_duplicate(text):
            log.debug(f"Dedup: skipping duplicate to {number}")
            return True

        try:
            proc = await asyncio.create_subprocess_exec(
                "termux-sms-send", "-n", number, text,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=30)
            if proc.returncode == 0:
                log.info(f"SMS sent to {number}: {text[:60]}...")
                return True
            else:
                log.error(f"SMS send failed (rc={proc.returncode}): {stderr.decode()}")
                return False
        except asyncio.TimeoutError:
            log.warning(f"SMS send timeout — satellite may be acquiring. Queuing.")
            await self._queue_message(number, text)
            return False
        except Exception as e:
            log.error(f"SMS send error: {e}")
            await self._queue_message(number, text)
            return False

    async def broadcast_to_contacts(
        self,
        text: str,
        emergency: bool = False,
        priority: Optional[Priority] = None,
    ) -> int:
        """Enqueue a message to all configured satellite contacts.

        Messages are placed in the priority queue and flushed by the batch
        window (normally every batch_window_s seconds). EMERGENCY priority
        messages bypass the window and are sent immediately.

        Args:
            text:      SMS body.
            emergency: If True, use emergency_contacts list and force
                       Priority.EMERGENCY regardless of keyword scanning.
            priority:  Override detected priority. None = auto-detect.

        Returns:
            Number of contacts enqueued (not necessarily sent yet).
        """
        contacts = (
            self.config.emergency_contacts if emergency
            else self.config.satellite_contacts
        )
        if not contacts:
            log.warning("No satellite contacts configured")
            return 0

        # Auto-detect priority from message content unless overridden
        if priority is None:
            base = Priority.EMERGENCY if emergency else Priority.TEXT
            priority = classify_priority(text, base)

        enqueued = 0
        for number in contacts:
            await self.enqueue(number, text, priority=priority)
            enqueued += 1

        # For non-emergency messages, check if batch window has elapsed
        if priority != Priority.EMERGENCY:
            await self._batch_flush()

        return enqueued

    async def poll_incoming(self) -> List[SatMessage]:
        """Poll for new incoming SMS that might be mesh-destined.

        Checks for messages with [SAT] prefix or from known bridge numbers.
        """
        if not self._check_termux():
            return []

        try:
            proc = await asyncio.create_subprocess_exec(
                "termux-sms-list", "-l", "20", "-t", "inbox",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=15)
            if proc.returncode != 0:
                return []

            messages = json.loads(stdout.decode())
            result = []

            for msg in messages:
                msg_id = msg.get("_id")
                # Skip already-seen messages
                if self._last_poll_id and msg_id and msg_id <= self._last_poll_id:
                    continue

                body = msg.get("body", "")
                sender = msg.get("number", "")

                # Only relay messages explicitly tagged for mesh injection
                # or from known satellite contacts
                is_tagged = any(body.startswith(t) for t in ("[SAT]", "[MESH]", "[BRIDGE]"))
                is_known = sender in self.config.satellite_contacts

                if is_tagged or is_known:
                    sat_msg = SatMessage(
                        sender=sender,
                        body=body,
                        timestamp=time.time(),
                    )
                    if not self._is_duplicate(body):
                        result.append(sat_msg)

                if msg_id:
                    if self._last_poll_id is None or msg_id > self._last_poll_id:
                        self._last_poll_id = msg_id

            return result
        except Exception as e:
            log.error(f"SMS poll error: {e}")
            return []

    async def _queue_message(self, number: str, text: str):
        """Store-and-forward: queue message for later delivery."""
        try:
            self._queue_file.parent.mkdir(parents=True, exist_ok=True)
            entry = json.dumps({
                "number": number,
                "text": text,
                "queued_at": time.time(),
            })
            with open(self._queue_file, "a") as f:
                f.write(entry + "\n")
            log.info(f"Queued for later: {number}")
        except Exception as e:
            log.error(f"Queue write failed: {e}")

    async def flush_queue(self) -> int:
        """Attempt to send all queued messages. Returns count sent.

        Handles both:
          - The in-memory priority queue (batch flush)
          - The on-disk store-and-forward JSONL file (messages queued
            during previous sessions when satellite was unavailable)
        """
        total_sent = 0

        # Flush in-memory priority queue first
        pq_sent = await self._batch_flush(force=True)
        total_sent += pq_sent

        # Flush on-disk store-and-forward queue
        if not self._queue_file.exists():
            return total_sent

        remaining = []
        try:
            lines = self._queue_file.read_text().strip().splitlines()
            for line in lines:
                entry = json.loads(line)
                # Skip messages older than 24h
                if time.time() - entry["queued_at"] > 86400:
                    continue
                if await self.send_sms(entry["number"], entry["text"]):
                    total_sent += 1
                else:
                    remaining.append(line)

            # Rewrite queue with unsent messages
            if remaining:
                self._queue_file.write_text("\n".join(remaining) + "\n")
            else:
                self._queue_file.unlink(missing_ok=True)
        except Exception as e:
            log.error(f"Queue flush error: {e}")

        if total_sent:
            log.info(f"Flushed {total_sent} queued messages (pq={pq_sent})")
        return total_sent


class DryRunBridge(SatelliteBridge):
    """Dry-run bridge for testing without Termux. Logs instead of sending."""

    def _check_termux(self) -> bool:
        return True

    async def send_sms(self, number: str, text: str) -> bool:
        log.info(f"[DRY RUN] SMS to {number}: {text[:80]}")
        return True

    async def poll_incoming(self) -> List[SatMessage]:
        return []
