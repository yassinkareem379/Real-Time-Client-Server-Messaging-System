"""
delivery.py: store-then-deliver for one-to-one and group messages (Member 3).

This is the bridge between the database and Member 1's ConnectionManager:

    phone --chat msg--> handle_chat()
        1. validate   (recipient exists / sender is in the group)
        2. STORE      (messages.save_message; on disk before anything else happens)
        3. forward    (manager.send_to_users: one copy to every online device of
                       every target; offline users get it later through /history)
        4. return the ACK for the sender

Because the message is stored before the ACK, a server restart never loses a
message the sender saw as accepted. A duplicate (same sender + id) is ACKed again
but NOT forwarded again.

Member 2: call `await handle_chat(manager, conn.user, msg)` from your message
handler (WebSocket or REST/SSE) and send the returned ACK in your protocol's format.
"""
import asyncio
import json
from typing import Any, Dict, List, Tuple

from . import auth, groups, messages
from .errors import StorageError


def _store(sender: str, msg: Dict[str, Any]) -> Tuple[Dict[str, Any], bool, List[str]]:
    """Blocking part (database work). Runs in a worker thread, see handle_chat()."""
    recipient = msg.get("recipient")
    group = msg.get("group")
    if (recipient is None) == (group is None):
        raise StorageError("message needs exactly one of 'recipient' or 'group'")

    if group is not None:
        gid = groups.parse_group_id(group)
        if groups.get_group(gid) is None:
            raise StorageError("group not found", 404)
        if not groups.is_member(gid, sender):
            raise StorageError("you are not a member of this group", 403)
        record, is_new = messages.save_message(sender, msg.get("body"), msg.get("id"), group_id=gid)
        # every other member; the sender's own screen already shows the message
        targets = [m for m in groups.members_of(gid) if m != sender]
    else:
        if not isinstance(recipient, str) or not auth.user_exists(recipient):
            raise StorageError("unknown recipient", 404)
        record, is_new = messages.save_message(sender, msg.get("body"), msg.get("id"), recipient=recipient)
        targets = [recipient] if recipient != sender else []  # a note to yourself is only stored

    return record, is_new, targets


async def handle_chat(manager, sender: str, msg: Dict[str, Any]) -> Dict[str, Any]:
    """Validate, store and forward one chat message. Returns the ACK for the sender.

    `sender` must be the AUTHENTICATED user (conn.user), never a field from `msg`,
    so nobody can send messages in someone else's name.
    Raises StorageError for invalid messages (the caller turns it into an error reply).
    """
    # SQLite calls block; running them in a thread keeps the event loop free for
    # the other phones (Member 1's "no phone holds up the others" design).
    record, is_new, targets = await asyncio.to_thread(_store, sender, msg)

    delivered = 0
    if is_new and targets:
        per_user = await manager.send_to_users(targets, json.dumps(record))
        delivered = sum(per_user.values())  # number of devices that received it right now

    return {
        "type": "ack",
        "id": msg.get("id") if msg.get("id") not in (None, "") else record["id"],
        "seq": record["seq"],
        "ts": record["ts"],
        "delivered": delivered,      # 0 = recipient(s) offline; they get it on their next sync
        "duplicate": not is_new,     # True = we already had this message; not forwarded again
    }
