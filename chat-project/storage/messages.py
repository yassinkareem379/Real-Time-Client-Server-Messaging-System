"""
messages.py: persistent message log, de-duplication and history / offline sync (Member 3).

Design notes
  * Every accepted message gets a server sequence number `seq` (INTEGER PRIMARY KEY
    AUTOINCREMENT): it only grows and is never reused.
  * Offline sync and multi-device history use the same query:
        "give me every message I can see with seq > N"
    A phone remembers the highest seq it has shown. After reconnecting it asks for
    seq > that number and gets exactly the messages it missed, each once.
    A brand-new device asks for seq > 0 and gets the full history.
  * De-duplication: (sender, client_id) is UNIQUE. If a phone re-sends the same
    message (e.g. it never got the ACK), the insert is skipped and the stored copy is
    returned with is_new=False, so the caller does not forward it a second time.
    Because this lives in the database, it still works after a server restart.
  * Message format sent to clients (also returned by /history):
        {"type": "chat", "id": "<client id>", "seq": 42, "sender": "alice",
         "recipient": "bob" | null, "group": 3 | null, "body": "...", "ts": 1765300000000}
    Exactly one of recipient / group is set.
"""
import uuid
from typing import Any, Dict, List, Optional, Tuple

from . import db
from .errors import StorageError

MAX_BODY_LEN = 10_000     # characters
MAX_CLIENT_ID_LEN = 64
MAX_HISTORY_LIMIT = 5000


def _row_to_dict(row) -> Dict[str, Any]:
    return {
        "type": "chat",
        "id": row["client_id"],
        "seq": row["seq"],
        "sender": row["sender"],
        "recipient": row["recipient"],
        "group": row["group_id"],
        "body": row["body"],
        "ts": row["created_at"],
    }


def save_message(
    sender: str,
    body: Any,
    client_id: Any = None,
    recipient: Optional[str] = None,
    group_id: Optional[int] = None,
) -> Tuple[Dict[str, Any], bool]:
    """Store one message and return (message_dict, is_new).

    is_new is False when (sender, client_id) was already stored: the caller must
    not deliver it again, only re-ACK it. The caller (delivery.py) has already
    checked that the recipient exists / the sender is in the group.
    """
    if (recipient is None) == (group_id is None):
        raise StorageError("message needs exactly one of 'recipient' or 'group'")
    if not isinstance(body, str) or body == "":
        raise StorageError("'body' must be a non-empty string")
    if len(body) > MAX_BODY_LEN:
        raise StorageError(f"'body' is longer than {MAX_BODY_LEN} characters")

    # The phone picks the id (so it can match the ACK). Numbers are accepted and
    # stored as text; if no id is given the server makes one up (no dedup possible then).
    if client_id is None or client_id == "":
        client_id = uuid.uuid4().hex
    if isinstance(client_id, bool) or not isinstance(client_id, (str, int)):
        raise StorageError("'id' must be a string or a number")
    client_id = str(client_id)
    if len(client_id) > MAX_CLIENT_ID_LEN:
        raise StorageError(f"'id' is longer than {MAX_CLIENT_ID_LEN} characters")

    with db.transaction() as conn:
        cur = conn.execute(
            "INSERT INTO messages (client_id, sender, recipient, group_id, body, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (sender, client_id) DO NOTHING",  # duplicate -> skip, not an error
            (client_id, sender, recipient, group_id, body, db.now_ms()),
        )
        is_new = cur.rowcount == 1
        row = conn.execute(
            "SELECT * FROM messages WHERE sender = ? AND client_id = ?", (sender, client_id)
        ).fetchone()
    return _row_to_dict(row), is_new


def messages_for_user(username: str, after_seq: int = 0, limit: int = 1000) -> List[Dict[str, Any]]:
    """Every message `username` may see with seq > after_seq, oldest first.

    "May see" = they sent it, it was sent to them, or it went to a group they are in.
    """
    after_seq = max(0, int(after_seq))
    limit = max(1, min(int(limit), MAX_HISTORY_LIMIT))
    with db.transaction() as conn:
        rows = conn.execute(
            """
            SELECT * FROM messages
            WHERE seq > ?
              AND (sender = ? OR recipient = ?
                   OR group_id IN (SELECT group_id FROM group_members WHERE username = ?))
            ORDER BY seq
            LIMIT ?
            """,
            (after_seq, username, username, username, limit),
        ).fetchall()
    return [_row_to_dict(r) for r in rows]
