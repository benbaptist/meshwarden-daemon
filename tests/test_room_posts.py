import tempfile
import unittest
from pathlib import Path

from meshcore import EventType
from meshcore.events import Event

from meshwarden_daemon.recorder import EventRecorder
from meshwarden_daemon.storage import ContactStore, Database, MessageStore, PacketStore

ROOM = "6a7b8fc949c4"
AUTHOR = "a1b2c3d4"


def contact_msg(**payload) -> Event:
    return Event(EventType.CONTACT_MSG_RECV, payload)


class RoomPostSenderTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Database(Path(self._tmp.name) / "test.db")
        await self.db.open()
        self.messages = MessageStore(self.db)
        self.contacts = ContactStore(self.db)
        self.recorder = EventRecorder(None, PacketStore(self.db), self.contacts, self.messages)

    async def asyncTearDown(self):
        await self.db.close()
        self._tmp.cleanup()

    async def test_signed_post_keeps_author_prefix(self):
        # A room server pushes posts as signed text: the library reports the
        # author's 4-byte public key prefix as "signature".
        await self.recorder._on_contact_msg(contact_msg(
            pubkey_prefix=ROOM, txt_type=2, sender_timestamp=1793124884,
            signature=AUTHOR, text="Hobby", SNR=12.0, path_len=0,
        ))
        rows, _ = await self.messages.list(peer=ROOM)
        self.assertEqual(rows[0]["sender_prefix"], AUTHOR)
        self.assertEqual(rows[0]["sender_timestamp"], 1793124884)

    async def test_plain_message_has_no_author_prefix(self):
        await self.recorder._on_contact_msg(contact_msg(
            pubkey_prefix=ROOM, txt_type=0, sender_timestamp=1793124884, text="hi",
        ))
        rows, _ = await self.messages.list(peer=ROOM)
        self.assertIsNone(rows[0]["sender_prefix"])

    async def test_sender_names_resolve_prefix_to_contact(self):
        await self.contacts.upsert({"public_key": AUTHOR + "00" * 28, "adv_name": "Ann"}, heard=True)
        names = await self.messages.sender_names([AUTHOR, "ffffffff"])
        self.assertEqual(names, {AUTHOR: "Ann"})

    async def test_resent_post_fills_in_the_author_instead_of_duplicating(self):
        # A room server re-sends its board after a sync reset: the same post,
        # now carrying the author prefix.
        await self.messages.add(direction="in", scope="contact", peer=ROOM, txt_type=2,
                                sender_timestamp=1793124884, text="Hobby", origin="device")
        self.assertEqual(await self.messages.missing_sender_count(ROOM), 1)

        await self.messages.add(direction="in", scope="contact", peer=ROOM, txt_type=2,
                                sender_timestamp=1793124884, text="Hobby",
                                sender_prefix=AUTHOR, origin="device")
        rows, total = await self.messages.list(peer=ROOM)
        self.assertEqual(total, 1)
        self.assertEqual(rows[0]["sender_prefix"], AUTHOR)
        self.assertEqual(await self.messages.missing_sender_count(ROOM), 0)

    async def test_another_post_in_the_same_second_is_kept(self):
        await self.messages.add(direction="in", scope="contact", peer=ROOM, txt_type=2,
                                sender_timestamp=1793124884, text="Hobby", origin="device")
        await self.messages.add(direction="in", scope="contact", peer=ROOM, txt_type=2,
                                sender_timestamp=1793124884, text="Other",
                                sender_prefix=AUTHOR, origin="device")
        _, total = await self.messages.list(peer=ROOM)
        self.assertEqual(total, 2)


if __name__ == "__main__":
    unittest.main()
