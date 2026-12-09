"""
auth.py: user registration, login and session tokens (Member 3).

Design notes
  * Passwords are NEVER stored. We store PBKDF2-HMAC-SHA256(password, salt) with a
    random 16-byte salt per user and 200,000 iterations (Python's hashlib, a standard
    algorithm). The salt means two users with the same password get different hashes;
    the iterations make guessing slow for an attacker who steals chat.db.
  * Passwords are compared with hmac.compare_digest (constant time), and a login for
    an unknown user still computes one hash, so response time does not reveal
    which usernames exist.
  * Login returns a random token (secrets.token_urlsafe). The phone keeps it and
    sends it on every request: `Authorization: Bearer <token>` for REST, or
    `?token=<token>` on the WebSocket / SSE URL. Only sha256(token) is stored, so a
    leaked database cannot be used to log in.
  * authenticate(user, token) is what server/main.py calls before accepting a
    WebSocket: the token must belong to exactly that user, so nobody can connect
    as someone else by typing their name.
"""
import hashlib
import hmac
import re
import secrets
import sqlite3
from typing import List, Optional

from . import db
from .errors import StorageError

USERNAME_RE = re.compile(r"^[A-Za-z0-9_.-]{3,32}$")  # safe in URLs, logs and HTML
MIN_PASSWORD_LEN = 4      # short on purpose: easy to type during the demo
MAX_PASSWORD_LEN = 128    # stops someone from making the server hash megabytes
PBKDF2_ITERATIONS = 200_000

_DUMMY_SALT = secrets.token_bytes(16)  # used to hash wrong logins for unknown users


# ---- helpers ---------------------------------------------------------------
def validate_username(username: str) -> str:
    if not isinstance(username, str) or not USERNAME_RE.match(username):
        raise StorageError("username must be 3-32 characters: letters, digits, '_', '.' or '-'")
    return username


def _hash_password(password: str, salt: bytes) -> str:
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PBKDF2_ITERATIONS)
    return digest.hex()


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


# ---- accounts --------------------------------------------------------------
def register(username: str, password: str) -> str:
    """Create a new account. Raises StorageError (400 invalid, 409 name taken)."""
    validate_username(username)
    if not isinstance(password, str) or not MIN_PASSWORD_LEN <= len(password) <= MAX_PASSWORD_LEN:
        raise StorageError(f"password must be {MIN_PASSWORD_LEN}-{MAX_PASSWORD_LEN} characters")

    salt = secrets.token_bytes(16)
    pw_hash = _hash_password(password, salt)
    try:
        with db.transaction() as conn:
            conn.execute(
                "INSERT INTO users (username, pw_hash, salt, created_at) VALUES (?, ?, ?, ?)",
                (username, pw_hash, salt.hex(), db.now_ms()),
            )
    except sqlite3.IntegrityError:  # PRIMARY KEY clash -> name already registered
        raise StorageError("username already taken", 409)
    return username


def check_password(username: str, password: str) -> bool:
    """True only if the user exists and the password matches."""
    if not isinstance(username, str) or not isinstance(password, str) or len(password) > MAX_PASSWORD_LEN:
        return False
    with db.transaction() as conn:
        row = conn.execute("SELECT pw_hash, salt FROM users WHERE username = ?", (username,)).fetchone()
    if row is None:
        _hash_password(password, _DUMMY_SALT)  # same amount of work as a real check
        return False
    candidate = _hash_password(password, bytes.fromhex(row["salt"]))
    return hmac.compare_digest(candidate, row["pw_hash"])


def login(username: str, password: str) -> str:
    """Check the password and return a NEW session token. Raises StorageError(401)."""
    if not check_password(username, password):
        # Same message for "no such user" and "wrong password" on purpose.
        raise StorageError("invalid username or password", 401)
    return create_token(username)


def create_token(username: str) -> str:
    """Make and store a new session token for an existing user (one per device)."""
    token = secrets.token_urlsafe(32)
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO tokens (token_hash, username, created_at) VALUES (?, ?, ?)",
            (_hash_token(token), username, db.now_ms()),
        )
    return token


def logout(token: str) -> None:
    """Invalidate one token (other devices of the same user stay logged in)."""
    if token:
        with db.transaction() as conn:
            conn.execute("DELETE FROM tokens WHERE token_hash = ?", (_hash_token(token),))


def user_for_token(token: Optional[str]) -> Optional[str]:
    """Return the username that owns `token`, or None if the token is unknown."""
    if not token or not isinstance(token, str):
        return None
    with db.transaction() as conn:
        row = conn.execute("SELECT username FROM tokens WHERE token_hash = ?", (_hash_token(token),)).fetchone()
    return row["username"] if row else None


def authenticate(user: str, token: Optional[str]) -> bool:
    """Used by server/main.py for every new WebSocket: the token must belong to `user`."""
    return bool(user) and user_for_token(token) == user


# ---- queries ---------------------------------------------------------------
def user_exists(username: str) -> bool:
    if not isinstance(username, str):
        return False
    with db.transaction() as conn:
        return conn.execute("SELECT 1 FROM users WHERE username = ?", (username,)).fetchone() is not None


def list_users() -> List[str]:
    """All registered usernames, sorted (the UI uses this to start new chats)."""
    with db.transaction() as conn:
        return [r["username"] for r in conn.execute("SELECT username FROM users ORDER BY username")]
