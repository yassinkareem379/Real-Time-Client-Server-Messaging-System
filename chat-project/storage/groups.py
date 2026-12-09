"""
groups.py: group chat membership (Member 3).

Design notes
  * Tables: chat_groups (id, name, creator) and group_members (group_id, username).
  * A group message is stored ONCE in `messages` with group_id set (see messages.py),
    not one copy per member. Who may read it is decided by group_members at read
    time, so an offline member simply finds it in their next sync.
  * Only members can send to a group or add new members.
  * Known limits: members cannot be removed or leave, and a member added later
    also sees the group's older messages (history is per group, not per join date).
"""
import sqlite3
from typing import Any, Dict, List, Optional

from . import db
from .auth import validate_username
from .errors import StorageError

MAX_GROUP_NAME = 64
MIN_MEMBERS = 2  # creator + at least one other user


def parse_group_id(value: Any) -> int:
    """Accept 3 or "3" from a client; reject anything else (True is not a group id)."""
    if isinstance(value, bool) or (isinstance(value, float) and not value.is_integer()):
        raise StorageError("'group' must be a group id number")
    try:
        gid = int(value)
    except (TypeError, ValueError):
        raise StorageError("'group' must be a group id number")
    if gid <= 0:
        raise StorageError("'group' must be a group id number")
    return gid


def _group_dict(conn: sqlite3.Connection, group_id: int) -> Optional[Dict[str, Any]]:
    row = conn.execute(
        "SELECT id, name, created_by, created_at FROM chat_groups WHERE id = ?", (group_id,)
    ).fetchone()
    if row is None:
        return None
    members = [
        r["username"]
        for r in conn.execute(
            "SELECT username FROM group_members WHERE group_id = ? ORDER BY joined_at, username", (group_id,)
        )
    ]
    return {
        "id": row["id"],
        "name": row["name"],
        "created_by": row["created_by"],
        "created_at": row["created_at"],
        "members": members,
    }


def create_group(name: str, creator: str, members: List[str]) -> Dict[str, Any]:
    """Create a group. The creator is always a member. All members must be registered."""
    if not isinstance(name, str) or not name.strip() or len(name.strip()) > MAX_GROUP_NAME:
        raise StorageError(f"group name must be 1-{MAX_GROUP_NAME} characters")
    if not isinstance(members, list):
        raise StorageError("'members' must be a list of usernames")

    # creator first, then the others in the given order, without duplicates
    wanted = list(dict.fromkeys([creator] + [validate_username(m) for m in members]))
    if len(wanted) < MIN_MEMBERS:
        raise StorageError("a group needs at least one other member")

    now = db.now_ms()
    with db.transaction() as conn:
        placeholders = ",".join("?" * len(wanted))
        found = {r["username"] for r in conn.execute(
            f"SELECT username FROM users WHERE username IN ({placeholders})", wanted)}
        missing = [m for m in wanted if m not in found]
        if missing:
            raise StorageError("unknown user(s): " + ", ".join(missing), 404)

        cur = conn.execute(
            "INSERT INTO chat_groups (name, created_by, created_at) VALUES (?, ?, ?)",
            (name.strip(), creator, now),
        )
        group_id = cur.lastrowid
        conn.executemany(
            "INSERT INTO group_members (group_id, username, joined_at) VALUES (?, ?, ?)",
            [(group_id, m, now) for m in wanted],
        )
        return _group_dict(conn, group_id)


def add_member(group_id: int, actor: str, username: str) -> Dict[str, Any]:
    """`actor` (who must already be a member) adds `username` to the group."""
    validate_username(username)
    with db.transaction() as conn:
        if conn.execute("SELECT 1 FROM chat_groups WHERE id = ?", (group_id,)).fetchone() is None:
            raise StorageError("group not found", 404)
        if not _is_member(conn, group_id, actor):
            raise StorageError("only members can add people to this group", 403)
        if conn.execute("SELECT 1 FROM users WHERE username = ?", (username,)).fetchone() is None:
            raise StorageError(f"unknown user: {username}", 404)
        conn.execute(
            "INSERT INTO group_members (group_id, username, joined_at) VALUES (?, ?, ?) "
            "ON CONFLICT (group_id, username) DO NOTHING",  # adding an existing member is a no-op
            (group_id, username, db.now_ms()),
        )
        return _group_dict(conn, group_id)


def _is_member(conn: sqlite3.Connection, group_id: int, username: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM group_members WHERE group_id = ? AND username = ?", (group_id, username)
    ).fetchone() is not None


def is_member(group_id: int, username: str) -> bool:
    with db.transaction() as conn:
        return _is_member(conn, group_id, username)


def members_of(group_id: int) -> List[str]:
    """Usernames in the group (used for fan-out with manager.send_to_users)."""
    with db.transaction() as conn:
        return [r["username"] for r in conn.execute(
            "SELECT username FROM group_members WHERE group_id = ? ORDER BY joined_at, username", (group_id,))]


def get_group(group_id: int) -> Optional[Dict[str, Any]]:
    with db.transaction() as conn:
        return _group_dict(conn, group_id)


def groups_of(username: str) -> List[Dict[str, Any]]:
    """Every group `username` belongs to, with its member list."""
    with db.transaction() as conn:
        ids = [r["group_id"] for r in conn.execute(
            "SELECT group_id FROM group_members WHERE username = ? ORDER BY group_id", (username,))]
        return [_group_dict(conn, gid) for gid in ids]
