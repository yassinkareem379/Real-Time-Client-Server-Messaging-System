"""
errors.py: the single error type raised by the storage package (Member 3).

Every storage function raises StorageError with a human-readable message and an
HTTP-style status code. The REST API (api.py) turns it into an HTTP error and the
WebSocket handler (server/main.py) turns it into a {"type": "error"} message, so
the same validation rules apply to both protocols.
"""


class StorageError(Exception):
    def __init__(self, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.message = message
        self.status = status  # 400 bad input, 401 bad login, 403 not allowed, 404 not found, 409 conflict
