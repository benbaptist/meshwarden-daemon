import tempfile
import unittest
from pathlib import Path

from meshcore import EventType
from meshcore.events import Event

from meshwarden_daemon.recorder import EventRecorder
from meshwarden_daemon.storage import ContactStore, Database, MessageStore, PacketStore


class RadioMetadataTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Database(Path(self._tmp.name) / "test.db")
        await self.db.open()
        self.packets = PacketStore(self.db)
        self.messages = MessageStore(self.db)
        self.recorder = EventRecorder(None, self.packets, ContactStore(self.db), self.messages)

    async def asyncTearDown(self):
        await self.db.close()
        self._tmp.cleanup()

    async def test_packet_keeps_hash_width_and_scope(self):
        # The path hex alone cannot be split into hops without the hash width.
        await self.recorder._on_rx_log(Event(EventType.RX_LOG_DATA, {
            "SNR": 7.5, "RSSI": -101, "route_type": 1, "payload_type": 2,
            "path_len": 4, "path": "aabbccdd", "path_hash_size": 2,
            "transport_code": "01020304", "scope": "swmi", "payload_ver": 1,
            "payload": "deadbeef", "payload_length": 4,
        }))
        rows, _ = await self.packets.query()
        self.assertEqual(rows[0]["path_hash_size"], 2)
        self.assertEqual(rows[0]["transport_code"], "01020304")
        self.assertEqual(rows[0]["scope"], "swmi")
        self.assertEqual(rows[0]["payload_ver"], 1)

    async def test_channel_message_keeps_route_and_rssi(self):
        await self.recorder._on_channel_msg(Event(EventType.CHANNEL_MSG_RECV, {
            "channel_idx": 0, "txt_type": 0, "sender_timestamp": 1798312997,
            "text": "Ann: hi", "SNR": 9.0, "RSSI": -88, "path_len": 2,
            "path": "aabbccdd", "path_hash_mode": 1,
        }))
        rows, _ = await self.messages.list(channel_idx=0)
        self.assertEqual(rows[0]["rssi"], -88)
        self.assertEqual(rows[0]["path"], "aabbccdd")
        self.assertEqual(rows[0]["path_hash_mode"], 1)

    async def test_ack_keeps_round_trip_time(self):
        mid = await self.messages.add(
            direction="out", scope="contact", peer="ab", text="hi",
            expected_ack="17bd008a", origin="daemon",
        )
        await self.recorder._on_ack(Event(EventType.ACK, {"code": "17bd008a", "trip_time": 1240}))
        rows, _ = await self.messages.list(peer="ab")
        self.assertEqual(rows[0]["id"], mid)
        self.assertEqual(rows[0]["acked"], 1)
        self.assertEqual(rows[0]["trip_ms"], 1240.0)


if __name__ == "__main__":
    unittest.main()
