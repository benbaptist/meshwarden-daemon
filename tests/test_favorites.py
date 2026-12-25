import tempfile
import unittest
from pathlib import Path

from meshwarden_daemon.storage import Database, FavoriteStore, MessageStore


class FavoriteStoreTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.db = Database(Path(self._dir.name) / "test.db")
        await self.db.open()
        self.favorites = FavoriteStore(self.db)

    async def asyncTearDown(self):
        await self.db.close()
        self._dir.cleanup()

    async def test_set_list_remove(self):
        self.assertEqual(await self.favorites.list(), [])
        await self.favorites.set("aa" * 32, True)
        await self.favorites.set("bb" * 32, True)
        self.assertEqual(await self.favorites.list(), ["aa" * 32, "bb" * 32])

        # Setting the same favorite twice is a no-op, not a duplicate.
        await self.favorites.set("aa" * 32, True)
        self.assertEqual(await self.favorites.list(), ["aa" * 32, "bb" * 32])

        await self.favorites.set("aa" * 32, False)
        self.assertEqual(await self.favorites.list(), ["bb" * 32])

        # Removing something that was never a favorite is harmless.
        await self.favorites.set("cc" * 32, False)
        self.assertEqual(await self.favorites.list(), ["bb" * 32])


class PeerFilterTest(unittest.IsolatedAsyncioTestCase):
    """The node reports a 6-byte prefix; the dashboard asks with the full key."""

    async def asyncSetUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.db = Database(Path(self._dir.name) / "test.db")
        await self.db.open()
        self.messages = MessageStore(self.db)
        await self.messages.add(
            direction="in", scope="contact", peer="80992ed24bb7", text="hello"
        )

    async def asyncTearDown(self):
        await self.db.close()
        self._dir.cleanup()

    async def test_prefix_and_full_key_both_match(self):
        _, by_prefix = await self.messages.list(peer="80992ed24bb7")
        _, by_full = await self.messages.list(peer="80992ed24bb7" + "de" * 29)
        self.assertEqual(by_prefix, 1)
        self.assertEqual(by_full, 1)

    async def test_unrelated_peer_does_not_match(self):
        _, other = await self.messages.list(peer="ffffffffffff")
        self.assertEqual(other, 0)


if __name__ == "__main__":
    unittest.main()
