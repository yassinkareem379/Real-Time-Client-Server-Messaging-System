"""
storage: accounts, persistent message storage and group chat (Member 3).

Modules
  db.py        SQLite file, schema, transaction() helper
  auth.py      register / login / tokens (salted PBKDF2 password hashes)
  messages.py  message log with seq numbers, de-duplication, history / offline sync
  groups.py    groups and their members
  delivery.py  store-then-forward for 1-to-1 and group messages (uses Member 1's manager)
  api.py       REST endpoints: /register /login /history /groups ...
  errors.py    StorageError (message + HTTP status)

Nothing here touches sockets directly: delivery goes through Member 1's
ConnectionManager, so it works the same for every application-layer protocol.
"""
