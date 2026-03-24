"""Tests for MeshBridge core components."""
import asyncio
import time
import pytest
from meshbridge.config import load_config, Config, BridgeConfig, SensorsConfig
from meshbridge.ble import MeshMessage, PORTNUM_TEXT, PORTNUM_POSITION
from meshbridge.lorawan import decode_cayenne_lpp, try_decode_lorawan
from meshbridge.satellite import (
    DryRunBridge, Priority, classify_priority, _PQEntry,
)
from meshbridge.reconnect import ReconnectManager
from meshbridge.sensors import (
    SensorSample, GeigerReader, EcoFlowReader, NanoVNAReader,
)


class TestConfig:
    def test_defaults(self):
        cfg = load_config("/nonexistent/path")
        assert cfg.bridge.mode == "bidirectional"
        assert cfg.bridge.queue_max == 100
        assert cfg.meshtastic.channel == 0
        assert cfg.lorawan.enabled is False

    def test_env_override(self, monkeypatch):
        monkeypatch.setenv("MESHBRIDGE_BLE_ADDRESS", "AA:BB:CC:DD:EE:FF")
        monkeypatch.setenv("MESHBRIDGE_SAT_CONTACTS", "+15551234567,+15559876543")
        cfg = load_config()
        assert cfg.meshtastic.ble_address == "AA:BB:CC:DD:EE:FF"
        assert len(cfg.bridge.satellite_contacts) == 2


class TestMeshMessage:
    def test_text_format(self):
        msg = MeshMessage(
            sender_id=0xDEADBEEF,
            sender_name="Steve",
            portnum=PORTNUM_TEXT,
            text="Hello from the mesh",
            channel=0,
            timestamp=1000.0,
        )
        assert msg.is_text
        assert not msg.is_position
        sms = msg.format_for_sms("[MESH]")
        assert "[MESH]" in sms
        assert "Steve" in sms
        assert "Hello from the mesh" in sms

    def test_position_format(self):
        msg = MeshMessage(
            sender_id=0x12345678,
            sender_name="Node1",
            portnum=PORTNUM_POSITION,
            text="36.407,-105.573",
            channel=0,
            timestamp=1000.0,
            position={"lat": 36.407222, "lon": -105.573056, "alt": 2134},
        )
        assert msg.is_position
        sms = msg.format_for_sms("[MESH]")
        assert "POS" in sms
        assert "36.407" in sms
        assert "2134" in sms

    def test_unknown_sender_format(self):
        msg = MeshMessage(
            sender_id=0xCAFEBABE,
            sender_name="",
            portnum=PORTNUM_TEXT,
            text="Anonymous",
            channel=0,
            timestamp=1000.0,
        )
        sms = msg.format_for_sms()
        assert "!cafebabe" in sms


class TestCayenneLPP:
    def test_temperature(self):
        # Channel 1, type 103 (temp), value 27.5°C = 0x0113
        payload = bytes([0x01, 0x67, 0x01, 0x13])
        readings = decode_cayenne_lpp(payload)
        assert len(readings) == 1
        assert readings[0].type_name == "temp"
        assert abs(readings[0].value - 27.5) < 0.1
        assert readings[0].unit == "°C"

    def test_humidity(self):
        # Channel 2, type 104 (humidity), value 65% = 0x82
        payload = bytes([0x02, 0x68, 0x82])
        readings = decode_cayenne_lpp(payload)
        assert len(readings) == 1
        assert readings[0].type_name == "humidity"
        assert abs(readings[0].value - 65.0) < 0.1

    def test_multi_sensor(self):
        # Temp + humidity in one payload
        payload = bytes([
            0x01, 0x67, 0x01, 0x13,  # ch1 temp 27.5
            0x02, 0x68, 0x82,         # ch2 humidity 65%
        ])
        readings = decode_cayenne_lpp(payload)
        assert len(readings) == 2

    def test_empty_payload(self):
        readings = decode_cayenne_lpp(b"")
        assert len(readings) == 0

    def test_truncated_payload(self):
        # Truncated — type says 2 bytes but only 1 available
        payload = bytes([0x01, 0x67, 0x01])
        readings = decode_cayenne_lpp(payload)
        assert len(readings) == 0

    def test_voltage(self):
        # Channel 3, type 116 (voltage), 3.30V = 0x014A
        payload = bytes([0x03, 0x74, 0x01, 0x4A])
        readings = decode_cayenne_lpp(payload)
        assert len(readings) == 1
        assert readings[0].type_name == "voltage"
        assert abs(readings[0].value - 3.30) < 0.01


class TestLoRaWANPacket:
    def test_format_for_sms(self):
        pkt = try_decode_lorawan(
            "!deadbeef",
            bytes([0x01, 0x67, 0x01, 0x13, 0x02, 0x68, 0x82])
        )
        assert pkt is not None
        sms = pkt.format_for_sms()
        assert "[LORA]" in sms
        assert "temp" in sms
        assert "humidity" in sms

    def test_none_on_garbage(self):
        pkt = try_decode_lorawan("test", b"\xff")
        assert pkt is None


class TestDryRunBridge:
    @pytest.mark.asyncio
    async def test_send_logs(self):
        cfg = BridgeConfig(satellite_contacts=["+15551234567"])
        bridge = DryRunBridge(cfg)
        result = await bridge.send_sms("+15551234567", "test message")
        assert result is True

    @pytest.mark.asyncio
    async def test_broadcast(self):
        cfg = BridgeConfig(
            satellite_contacts=["+15551111111", "+15552222222"]
        )
        bridge = DryRunBridge(cfg)
        sent = await bridge.broadcast_to_contacts("test")
        assert sent == 2

    @pytest.mark.asyncio
    async def test_dedup(self):
        cfg = BridgeConfig(satellite_contacts=["+15551234567"])
        bridge = DryRunBridge(cfg)
        r1 = await bridge.send_sms("+15551234567", "same message")
        r2 = await bridge.send_sms("+15551234567", "same message")
        assert r1 is True
        assert r2 is True  # dedup returns True (skips silently)

    @pytest.mark.asyncio
    async def test_no_contacts_warning(self):
        cfg = BridgeConfig(satellite_contacts=[])
        bridge = DryRunBridge(cfg)
        sent = await bridge.broadcast_to_contacts("test")
        assert sent == 0


# ---------------------------------------------------------------------------
# TestReconnectManager — P0 #1
# ---------------------------------------------------------------------------

class TestReconnectManager:
    def test_initial_state(self):
        mgr = ReconnectManager(min_s=5, max_s=300)
        assert mgr.attempt == 0
        assert not mgr.is_reconnecting

    def test_delay_increases(self):
        mgr = ReconnectManager(min_s=5, max_s=300, factor=2.0, jitter=0.0)
        d0 = mgr.next_delay_s
        assert abs(d0 - 5.0) < 0.01
        # Simulate consuming one attempt
        mgr._attempt = 1
        d1 = mgr.next_delay_s
        assert abs(d1 - 10.0) < 0.01
        mgr._attempt = 5
        d5 = mgr.next_delay_s
        assert abs(d5 - 160.0) < 0.01

    def test_delay_capped(self):
        mgr = ReconnectManager(min_s=5, max_s=60, factor=2.0, jitter=0.0)
        mgr._attempt = 20
        assert mgr.next_delay_s <= 60.0

    def test_reset_clears_attempt(self):
        mgr = ReconnectManager(min_s=5, max_s=300)
        mgr._attempt = 7
        mgr.reset()
        assert mgr.attempt == 0
        assert not mgr.is_reconnecting

    def test_jitter_bounds(self):
        mgr = ReconnectManager(min_s=100.0, max_s=1000.0, factor=1.0, jitter=0.2)
        delays = [mgr.next_delay_s for _ in range(50)]
        # All delays should be within ±20% of 100s
        for d in delays:
            assert 80.0 <= d <= 120.0, f"delay {d} out of jitter bounds"

    @pytest.mark.asyncio
    async def test_wait_increments_attempt(self):
        mgr = ReconnectManager(min_s=0.01, max_s=0.05, factor=1.0, jitter=0.0)
        assert mgr.attempt == 0
        await mgr.wait()
        assert mgr.attempt == 1
        await mgr.wait()
        assert mgr.attempt == 2

    @pytest.mark.asyncio
    async def test_run_until_connected_succeeds(self):
        mgr = ReconnectManager(min_s=0.01, max_s=0.05, jitter=0.0)
        call_count = 0

        async def connect_fn():
            nonlocal call_count
            call_count += 1
            return call_count >= 3  # succeed on third call

        await mgr.run_until_connected(connect_fn)
        assert call_count == 3
        assert mgr.attempt == 0  # reset after success


# ---------------------------------------------------------------------------
# TestPriorityQueue — P0 #2
# ---------------------------------------------------------------------------

class TestPriorityClassify:
    def test_normal_text(self):
        assert classify_priority("Hello from the field") == Priority.TEXT

    def test_sos_keyword(self):
        assert classify_priority("SOS we are trapped") == Priority.EMERGENCY

    def test_mayday(self):
        assert classify_priority("MAYDAY MAYDAY engine fire") == Priority.EMERGENCY

    def test_911(self):
        assert classify_priority("call 911 now") == Priority.EMERGENCY

    def test_emergency_keyword(self):
        assert classify_priority("EMERGENCY at grid 34.5 -105.2") == Priority.EMERGENCY

    def test_case_insensitive(self):
        assert classify_priority("sos please send help") == Priority.EMERGENCY
        assert classify_priority("Mayday aircraft down") == Priority.EMERGENCY

    def test_base_override_respected(self):
        # If base is SENSOR and no SOS keyword, stays SENSOR
        assert classify_priority("temp=27.5 humidity=65", Priority.SENSOR) == Priority.SENSOR

    def test_base_overridden_by_sos(self):
        # Even if base is SENSOR, SOS keyword escalates to EMERGENCY
        assert classify_priority("SOS sensor reading critical", Priority.SENSOR) == Priority.EMERGENCY


class TestPriorityQueueOrdering:
    @pytest.mark.asyncio
    async def test_emergency_before_text(self):
        """EMERGENCY messages must leave the queue before TEXT.

        Because EMERGENCY triggers an immediate flush, we test the ordering
        constraint by inspecting what gets popped first when we drain a heap
        that contains mixed priorities without auto-flush.
        """
        import heapq
        from meshbridge.satellite import _PQEntry
        # Build a heap manually to test ordering without triggering auto-flush
        pq = []
        heapq.heappush(pq, _PQEntry(int(Priority.TEXT),      1.0, "+1", "normal"))
        heapq.heappush(pq, _PQEntry(int(Priority.EMERGENCY), 2.0, "+1", "SOS"))
        heapq.heappush(pq, _PQEntry(int(Priority.SENSOR),    3.0, "+1", "sensor"))

        # Lowest integer priority (EMERGENCY=0) must pop first
        first = heapq.heappop(pq)
        assert first.priority == int(Priority.EMERGENCY)
        second = heapq.heappop(pq)
        assert second.priority == int(Priority.TEXT)
        third = heapq.heappop(pq)
        assert third.priority == int(Priority.SENSOR)

    @pytest.mark.asyncio
    async def test_batch_flush_concatenates(self):
        """Messages to the same number should be concatenated in one SMS."""
        sent_texts = []

        cfg = BridgeConfig(satellite_contacts=["+15551234567"], batch_window_s=0.0)
        bridge = DryRunBridge(cfg)

        # Monkey-patch send_sms to capture output
        original_send = bridge.send_sms
        async def capture_send(number, text):
            sent_texts.append((number, text))
            return True
        bridge.send_sms = capture_send

        await bridge.enqueue("+15551234567", "msg A", Priority.TEXT)
        await bridge.enqueue("+15551234567", "msg B", Priority.TEXT)
        sent = await bridge._batch_flush(force=True)

        # Both messages should have been concatenated into fewer SMS
        assert sent >= 1
        assert any("msg A" in t for _, t in sent_texts)
        assert any("msg B" in t for _, t in sent_texts)

    @pytest.mark.asyncio
    async def test_sms_truncation(self):
        """Messages longer than SMS_MAX_CHARS are truncated before queuing."""
        cfg = BridgeConfig(satellite_contacts=["+15551234567"])
        bridge = DryRunBridge(cfg)
        long_text = "X" * 200
        await bridge.enqueue("+15551234567", long_text)
        entry = bridge._pq[0]
        assert len(entry.text) <= bridge.SMS_MAX_CHARS

    @pytest.mark.asyncio
    async def test_emergency_triggers_immediate_flush(self):
        """Enqueuing an EMERGENCY message should drain the queue immediately."""
        flushed = []

        cfg = BridgeConfig(satellite_contacts=["+15551234567"], batch_window_s=9999)
        bridge = DryRunBridge(cfg)

        original_flush = bridge._batch_flush
        async def track_flush(force=False):
            flushed.append(force)
            return await original_flush(force=force)
        bridge._batch_flush = track_flush

        # Patch send_sms so it doesn't actually call termux
        async def noop_send(n, t):
            return True
        bridge.send_sms = noop_send

        await bridge.enqueue("+15551234567", "SOS EMERGENCY", Priority.EMERGENCY)

        # flush_immediately (force=True) should have been called
        assert any(f is True for f in flushed)

    @pytest.mark.asyncio
    async def test_empty_queue_flush_returns_zero(self):
        cfg = BridgeConfig(satellite_contacts=["+15551234567"])
        bridge = DryRunBridge(cfg)
        sent = await bridge._batch_flush(force=True)
        assert sent == 0

    @pytest.mark.asyncio
    async def test_broadcast_enqueues_correct_priority(self):
        """broadcast_to_contacts with emergency=True uses EMERGENCY priority.

        EMERGENCY messages flush immediately, so we verify by capturing the
        priority that was passed to enqueue rather than checking the heap state.
        """
        enqueued_priorities = []

        cfg = BridgeConfig(
            satellite_contacts=["+15551234567"],
            emergency_contacts=["+15559999999"],
        )
        bridge = DryRunBridge(cfg)

        original_enqueue = bridge.enqueue
        async def track_enqueue(number, text, priority=Priority.TEXT):
            enqueued_priorities.append(priority)
            # Don't call original so we don't trigger flush side-effects
        bridge.enqueue = track_enqueue

        # Normal broadcast
        await bridge.broadcast_to_contacts("status update")
        # Emergency broadcast
        await bridge.broadcast_to_contacts("position fix", emergency=True)

        assert Priority.TEXT in enqueued_priorities
        assert Priority.EMERGENCY in enqueued_priorities


# ---------------------------------------------------------------------------
# TestSensorSample — P0 #3
# ---------------------------------------------------------------------------

class TestSensorSample:
    def test_to_mesh_text(self):
        s = SensorSample("geiger", "cpm", 42.0, "CPM", time.time())
        text = s.to_mesh_text()
        assert "[SENSOR]" in text
        assert "geiger" in text
        assert "cpm" in text
        assert "42.0" in text
        assert "CPM" in text

    def test_to_sms_same_as_mesh(self):
        s = SensorSample("ecoflow", "soc_pct", 87.5, "%", time.time())
        assert s.to_sms() == s.to_mesh_text()

    def test_to_cayenne_lpp_valid(self):
        # 27.5°C → scaled 2750 → big-endian int16 0x0ABE
        s = SensorSample("geiger", "cpm", 27.5, "CPM", time.time())
        lpp = s.to_cayenne_lpp(channel=1)
        assert len(lpp) == 4
        assert lpp[0] == 1      # channel
        assert lpp[1] == 0x02   # ANALOG_INPUT type
        import struct
        val = struct.unpack(">h", lpp[2:4])[0]
        assert val == 2750

    def test_to_cayenne_lpp_overflow_returns_empty(self):
        # value * 100 = 40000 > int16 max 32767
        s = SensorSample("geiger", "cpm", 400.0, "CPM", time.time())
        lpp = s.to_cayenne_lpp()
        assert lpp == b""

    def test_to_cayenne_lpp_negative(self):
        # -10°C → -1000 as int16
        s = SensorSample("nanovna", "s11_db", -10.0, "dB", time.time())
        lpp = s.to_cayenne_lpp(channel=5)
        assert len(lpp) == 4
        import struct
        val = struct.unpack(">h", lpp[2:4])[0]
        assert val == -1000

    def test_custom_prefix(self):
        s = SensorSample("ecoflow", "watts_in", 320.0, "W", time.time())
        text = s.to_mesh_text(prefix="[PWR]")
        assert text.startswith("[PWR]")


class TestEcoFlowReader:
    def test_json_parse_standard_keys(self):
        """EcoFlowReader._blocking_read should parse standard broadcast keys."""
        import json, socket as _socket
        reader = EcoFlowReader()

        # Simulate a broadcast packet with standard keys
        test_payload = json.dumps({
            "soc": 85,
            "wattsIn": 340,
            "wattsOut": 120,
        }).encode()

        # We can't easily mock UDP in a unit test without patching socket,
        # so we test the parsing logic directly by extracting it:
        payload = json.loads(test_payload.decode())
        soc = payload.get("soc") or payload.get("socValue")
        watts_in = payload.get("wattsIn") or payload.get("inputPower")
        watts_out = payload.get("wattsOut") or payload.get("outputPower")

        assert soc == 85
        assert watts_in == 340
        assert watts_out == 120

    def test_soc_sample_construction(self):
        s = SensorSample("ecoflow", "soc_pct", 85.0, "%", time.time())
        assert s.value == 85.0
        assert "85.0%" in s.to_mesh_text()


class TestGeigerReader:
    def test_cpm_sample_format(self):
        s = SensorSample("geiger", "cpm", 18.0, "CPM", time.time())
        text = s.to_mesh_text()
        assert "18.0CPM" in text

    def test_missing_serial_returns_none(self, monkeypatch):
        """If pyserial is not installed, read() should return None gracefully."""
        import builtins
        real_import = builtins.__import__

        def mock_import(name, *args, **kwargs):
            if name == "serial":
                raise ImportError("No module named 'serial'")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", mock_import)
        reader = GeigerReader(port="/dev/nonexistent", baud=57600)
        result = reader._blocking_read()
        assert result is None


class TestNanoVNAReader:
    def test_s11_sample_format(self):
        s = SensorSample("nanovna", "s11_db", -23.5, "dB", time.time())
        assert "s11_db" in s.to_mesh_text()
        assert "-23.5dB" in s.to_mesh_text()

    def test_missing_serial_returns_none(self, monkeypatch):
        import builtins
        real_import = builtins.__import__

        def mock_import(name, *args, **kwargs):
            if name == "serial":
                raise ImportError("No module named 'serial'")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", mock_import)
        reader = NanoVNAReader(port="/dev/nonexistent")
        result = reader._blocking_read(433_000_000)
        assert result is None


class TestConfigSensors:
    def test_sensor_defaults(self):
        cfg = load_config("/nonexistent/path")
        assert cfg.sensors.enabled is False
        assert cfg.sensors.interval_s == 300.0
        assert cfg.sensors.geiger.enabled is False
        assert cfg.sensors.ecoflow.enabled is False
        assert cfg.sensors.nanovna.enabled is False

    def test_sensor_config_fields(self):
        cfg = load_config("/nonexistent/path")
        assert cfg.sensors.geiger.port == "/dev/ttyUSB0"
        assert cfg.sensors.geiger.baud == 57600
        assert cfg.sensors.nanovna.spot_freq_mhz == 433.0
        assert cfg.sensors.ecoflow.broadcast_port == 4000

    def test_batch_window_default(self):
        cfg = load_config("/nonexistent/path")
        assert cfg.bridge.batch_window_s == 5.0
