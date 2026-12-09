"""
db.py: SQLite connection helper and database schema (Member 3).

Design notes
  * SQLite: a single file (storage/chat.db), built into Python, no server to install.
    The data survives a server restart, which the "persistent storage" check needs.
  * A NEW short-lived connection is opened for every operation (see transaction()).
    This makes the helpers safe to call from any thread: FastAPI runs plain `def`
    routes in a thread pool, and delivery.py uses asyncio.to_thread for writes.
  * WAL journal mode lets readers keep reading while one writer commits.
    `timeout=5` makes a writer wait for the lock instead of failing at once.
  * A transaction commits before the function returns, so a message is on disk
    BEFORE the server sends the ACK. That is why a restart loses no accepted message.
"""
import os
import sqlite3
import time
from contextlib import contextmanager
from typing import Iterator

_DEFAULT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "chat.db")
# Override with the CHAT_DB_PATH environment variable (e.g. a throw-away DB for tests).
DB_PATH = os.environ.get("CHAT_DB_PATH", _DEFAULT_PATH)

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    username    TEXT PRIMARY KEY,
    pw_hash     TEXT NOT NULL,          -- hex PBKDF2-SHA256 digest, never the plain password
    salt        TEXT NOT NULL,          -- hex random 16-byte salt, different for every user
    created_at  INTEGER NOT NULL        -- unix time in milliseconds
);

CREATE TABLE IF NOT EXISTS tokens (
    token_hash  TEXT PRIMARY KEY,       -- sha256(token); the raw token only lives on the phone
    username    TEXT NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    created_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS chat_groups (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL,
    created_by  TEXT NOT NULL REFERENCES users(username),
    created_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS group_members (
    group_id    INTEGER NOT NULL REFERENCES chat_groups(id) ON DELETE CASCADE,
    username    TEXT NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    joined_at   INTEGER NOT NULL,
    PRIMARY KEY (group_id, username)
);

-- One row per message. A group message is stored ONCE (group_id set, recipient NULL);
-- each member reads it through their group membership.
CREATE TABLE IF NOT EXISTS messages (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,  -- global order; clients sync with "seq > last seen"
    client_id   TEXT NOT NULL,                      -- id chosen by the sending phone
    sender      TEXT NOT NULL REFERENCES users(username),
    recipient   TEXT REFERENCES users(username),    -- set for one-to-one messages
    group_id    INTEGER REFERENCES chat_groups(id), -- set for group messages
    body        TEXT NOT NULL,
    created_at  INTEGER NOT NULL,
    UNIQUE (sender, client_id),                     -- a re-sent message is stored only once
    CHECK ((recipient IS NULL) <> (group_id IS NULL)) -- exactly one destination
);

CREATE INDEX IF NOT EXISTS idx_messages_recipient ON messages(recipient, seq);
CREATE INDEX IF NOT EXISTS idx_messages_sender    ON messages(sender, seq);
CREATE INDEX IF NOT EXISTS idx_messages_group     ON messages(group_id, seq);
CREATE INDEX IF NOT EXISTS idx_members_user       ON group_members(username);
"""


def now_ms() -> int:
    """Current unix time in milliseconds (same unit as JavaScript's Date.now())."""
    return int(time.time() * 1000)


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=5.0)
    conn.row_factory = sqlite3.Row             # rows behave like dicts: row["username"]
    conn.execute("PRAGMA foreign_keys = ON")   # SQLite leaves foreign keys off unless asked
    return conn


@contextmanager
def transaction() -> Iterator[sqlite3.Connection]:
    """Open a connection, run the block, then COMMIT (or ROLLBACK on error) and close.

    Usage:
        with transaction() as conn:
            conn.execute("INSERT ...", (...))
    """
    conn = _connect()
    try:
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db() -> None:
    """Create the database file and tables if they do not exist yet. Safe to call many times."""
    folder = os.path.dirname(os.path.abspath(DB_PATH))
    os.makedirs(folder, exist_ok=True)
    with transaction() as conn:
        conn.execute("PRAGMA journal_mode = WAL")  # stored in the file, stays on afterwards
        conn.executescript(SCHEMA)
