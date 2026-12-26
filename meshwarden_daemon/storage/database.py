"""SQLite database: connection, pragmas and schema.

Design notes for long-term sustainability:

* WAL journal + NORMAL sync keeps writes cheap and readers unblocked.
* ``auto_vacuum=INCREMENTAL`` lets the retention job actually reclaim disk
  space without a full ``VACUUM``.
* Raw packets are kept for a bounded window (``packet_retention_days``);
  per-hour aggregates in ``packet_stats_hourly`` are tiny and kept forever,
  so statistics survive pruning.
"""

import logging
from pathlib import Path

import aiosqlite

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS packets (
    id           INTEGER PRIMARY KEY,
    ts           INTEGER NOT NULL,          -- unix seconds (receive time)
    kind         TEXT    NOT NULL,          -- 'rx_log' | 'raw'
    snr          REAL,
    rssi         INTEGER,
    route_type   INTEGER,
    payload_type INTEGER,
    path_len     INTEGER,
    path         TEXT,                      -- json list of hop hashes
    payload_len  INTEGER,
    payload_hex  TEXT                       -- NULL when payload storage disabled
);
CREATE INDEX IF NOT EXISTS idx_packets_ts ON packets(ts);
CREATE INDEX IF NOT EXISTS idx_packets_type_ts ON packets(payload_type, ts);

CREATE TABLE IF NOT EXISTS packet_stats_hourly (
    bucket       INTEGER NOT NULL,          -- unix seconds, hour aligned
    payload_type INTEGER NOT NULL,          -- -1 when unknown
    route_type   INTEGER NOT NULL,          -- -1 when unknown
    count        INTEGER NOT NULL,
    total_bytes  INTEGER NOT NULL,
    sum_snr      REAL    NOT NULL,
    sum_rssi     REAL    NOT NULL,
    min_snr      REAL,
    max_snr      REAL,
    PRIMARY KEY (bucket, payload_type, route_type)
);

CREATE TABLE IF NOT EXISTS contacts (
    public_key   TEXT PRIMARY KEY,
    adv_name     TEXT,
    type         INTEGER,
    flags        INTEGER,
    out_path     TEXT,
    out_path_len INTEGER,
    adv_lat      REAL,
    adv_lon      REAL,
    last_advert  INTEGER,
    lastmod      INTEGER,
    first_seen   INTEGER NOT NULL,
    last_seen    INTEGER NOT NULL,
    on_device    INTEGER NOT NULL DEFAULT 1,
    raw_json     TEXT
);
CREATE INDEX IF NOT EXISTS idx_contacts_name ON contacts(adv_name);

CREATE TABLE IF NOT EXISTS messages (
    id               INTEGER PRIMARY KEY,
    ts               INTEGER NOT NULL,      -- unix seconds (store time)
    direction        TEXT    NOT NULL,      -- 'in' | 'out'
    scope            TEXT    NOT NULL,      -- 'contact' | 'channel'
    peer             TEXT,                  -- pubkey prefix (contact scope)
    channel_idx      INTEGER,
    txt_type         INTEGER,
    sender_timestamp INTEGER,
    text             TEXT    NOT NULL,
    snr              REAL,
    path_len         INTEGER,
    expected_ack     TEXT,
    acked            INTEGER NOT NULL DEFAULT 0,
    origin           TEXT    NOT NULL       -- 'device' | 'daemon' | 'proxy'
);
CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(ts);
CREATE INDEX IF NOT EXISTS idx_messages_peer ON messages(peer, ts);
CREATE INDEX IF NOT EXISTS idx_messages_ack ON messages(expected_ack) WHERE expected_ack IS NOT NULL;
"""

#: Incremental migrations applied on top of SCHEMA (which is version 1).
#: Entry N upgrades the database to version N + 2.
MIGRATIONS: list[str] = [
    # v2: channel identity. A device slot (channel_idx) can be re-pointed at a
    # different secret, so messages reference the secret-keyed channel row.
    """
    CREATE TABLE channels (
        id         INTEGER PRIMARY KEY,
        secret     BLOB    NOT NULL UNIQUE,  -- 16-byte AES key
        name       TEXT    NOT NULL,
        slot       INTEGER UNIQUE,           -- current device slot, NULL when not on device
        first_seen INTEGER NOT NULL,
        last_seen  INTEGER NOT NULL
    );
    ALTER TABLE messages ADD COLUMN channel_id INTEGER REFERENCES channels(id);
    -- 'slot' (device slot at record time) | 'decrypted' (proven from raw packet)
    -- | 'inferred' (backfilled from the slot's current channel)
    ALTER TABLE messages ADD COLUMN channel_source TEXT;
    CREATE INDEX idx_messages_channel ON messages(channel_id, ts);
    """,
    # v3: contact syncs used to stamp last_seen with the sync time. Rebuild it
    # from the device-reported times (see repositories.reported_last_heard).
    """
    UPDATE contacts SET last_seen = MAX(
        CASE WHEN last_advert <= CAST(strftime('%s', 'now') AS INTEGER)
             THEN last_advert ELSE 0 END,
        CASE WHEN lastmod <= CAST(strftime('%s', 'now') AS INTEGER)
             THEN lastmod ELSE 0 END
    );
    """,
    # v4: server-side favorites. A dashboard preference, but one that has to
    # survive a browser reset or a different device, so it lives with the data.
    """
    CREATE TABLE favorites (
        public_key TEXT PRIMARY KEY,
        created_at INTEGER NOT NULL
    );
    """,
    # v5: room server posts arrive as signed text (txt_type 2) carrying the
    # author's 4-byte public key prefix; keep it so the sender can be named.
    """
    ALTER TABLE messages ADD COLUMN sender_prefix TEXT;
    """,
    # v6: radio metadata that only exists at the moment a packet or message
    # arrives. A path is a run of hop hashes whose width (1, 2 or 4 bytes) is
    # in the packet header, so the hex alone cannot be split into hops; the
    # transport code names the scope a packet was sent in. Channel messages
    # carry the correlated RSSI and route of the packet that delivered them,
    # and an ack carries the round-trip time.
    """
    ALTER TABLE packets ADD COLUMN path_hash_size INTEGER;
    ALTER TABLE packets ADD COLUMN transport_code TEXT;
    ALTER TABLE packets ADD COLUMN scope TEXT;
    ALTER TABLE packets ADD COLUMN payload_ver INTEGER;
    ALTER TABLE messages ADD COLUMN rssi REAL;
    ALTER TABLE messages ADD COLUMN path TEXT;
    ALTER TABLE messages ADD COLUMN path_hash_mode INTEGER;
    ALTER TABLE messages ADD COLUMN trip_ms REAL;
    """,
]


class Database:
    def __init__(self, path: Path):
        self._path = path
        self.conn: aiosqlite.Connection | None = None

    async def open(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        # isolation_level=None -> autocommit; fine for our single-writer daemon
        self.conn = await aiosqlite.connect(self._path, isolation_level=None)
        self.conn.row_factory = aiosqlite.Row
        await self.conn.execute("PRAGMA journal_mode=WAL")
        await self.conn.execute("PRAGMA synchronous=NORMAL")
        await self.conn.execute("PRAGMA auto_vacuum=INCREMENTAL")
        await self.conn.executescript(SCHEMA)
        await self._migrate()
        logger.info("database opened at %s", self._path)

    async def _migrate(self) -> None:
        cur = await self.c.execute("SELECT value FROM meta WHERE key = 'schema_version'")
        row = await cur.fetchone()
        version = int(row[0]) if row else 1
        for target, script in enumerate(MIGRATIONS[version - 1 :], start=version + 1):
            await self.c.executescript(
                f"BEGIN;\n{script}\n"
                "INSERT INTO meta (key, value) VALUES ('schema_version', "
                f"'{target}') ON CONFLICT(key) DO UPDATE SET value = excluded.value;\n"
                "COMMIT;"
            )
            logger.info("database migrated to schema version %d", target)

    async def close(self) -> None:
        if self.conn is not None:
            await self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            await self.conn.close()
            self.conn = None
            logger.info("database closed")

    @property
    def c(self) -> aiosqlite.Connection:
        assert self.conn is not None, "database not opened"
        return self.conn
