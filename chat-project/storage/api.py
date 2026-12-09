"""
api.py: HTTP (REST) endpoints for accounts, history and groups (Member 3).

server/main.py mounts these with:
    app.include_router(create_router(manager))

Endpoints (JSON in, JSON out)
    POST /register                  {"username","password"} -> 201 {"username","token"}
    POST /login                     {"username","password"} -> {"username","token"}   (401 on wrong password)
    POST /logout                    (token)                 -> {"ok": true}
    GET  /me                        (token)                 -> {"username"}
    GET  /users                     (token)                 -> {"users": [{"username","online"}]}
    GET  /history?since=0&limit=N   (token)                 -> {"messages": [...], "last_seq": N}
    GET  /groups                    (token)                 -> {"groups": [...]}
    POST /groups                    {"name","members":[..]} -> 201 group
    POST /groups/{id}/members       {"username"}            -> group

"(token)" = send `Authorization: Bearer <token>` or add `?token=<token>` to the URL.
The query form exists because the browser's EventSource (SSE) cannot set headers.
"""
import asyncio
import json
from typing import List, Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from pydantic import BaseModel

from . import auth, groups, messages
from .errors import StorageError


# ---- request bodies (FastAPI validates the JSON shape for us) ---------------
class Credentials(BaseModel):
    username: str
    password: str


class NewGroup(BaseModel):
    name: str
    members: List[str] = []


class NewMember(BaseModel):
    username: str


# ---- helpers ---------------------------------------------------------------
def _http_error(exc: StorageError) -> HTTPException:
    return HTTPException(status_code=exc.status, detail=exc.message)


def _extract_token(authorization: Optional[str], token: Optional[str]) -> Optional[str]:
    """Take the token from the Authorization header, or else from ?token=."""
    if authorization and authorization.lower().startswith("bearer "):
        return authorization[7:].strip() or None
    return token or None


def current_user(
    authorization: Optional[str] = Header(None),
    token: Optional[str] = Query(None),
) -> str:
    """FastAPI dependency: the logged-in username, or 401."""
    user = auth.user_for_token(_extract_token(authorization, token))
    if user is None:
        raise HTTPException(status_code=401, detail="missing or invalid token",
                            headers={"WWW-Authenticate": "Bearer"})
    return user


# ---- router ----------------------------------------------------------------
def create_router(manager) -> APIRouter:
    """Build the routes. `manager` (Member 1's ConnectionManager) is used to show
    who is online and to tell group members about new or changed groups."""
    router = APIRouter(tags=["accounts, history and groups (Member 3)"])

    async def notify_group(group: dict) -> None:
        # Push the new member list to every online member so their UI shows the group
        # without a reload. Offline members see it in GET /groups when they come back.
        await manager.send_to_users(group["members"], json.dumps({"type": "group_update", "group": group}))

    # Plain `def` routes run in FastAPI's thread pool. Register/login hash passwords
    # (~0.1 s of CPU), which must not freeze the event loop for the other phones.
    @router.post("/register", status_code=201)
    def register_route(body: Credentials):
        try:
            auth.register(body.username, body.password)
            token = auth.create_token(body.username)  # log the new user straight in
        except StorageError as exc:
            raise _http_error(exc)
        return {"username": body.username, "token": token}

    @router.post("/login")
    def login_route(body: Credentials):
        try:
            token = auth.login(body.username, body.password)
        except StorageError as exc:
            raise _http_error(exc)
        return {"username": body.username, "token": token}

    @router.post("/logout")
    def logout_route(authorization: Optional[str] = Header(None), token: Optional[str] = Query(None)):
        auth.logout(_extract_token(authorization, token))
        return {"ok": True}

    @router.get("/me")
    def me_route(user: str = Depends(current_user)):
        return {"username": user}

    @router.get("/users")
    async def users_route(user: str = Depends(current_user)):
        names = await asyncio.to_thread(auth.list_users)
        return {"users": [{"username": u, "online": manager.is_online(u)} for u in names]}

    @router.get("/history")
    def history_route(
        since: int = Query(0, ge=0, description="return messages with seq > since"),
        limit: int = Query(1000, ge=1, le=messages.MAX_HISTORY_LIMIT),
        user: str = Depends(current_user),
    ):
        msgs = messages.messages_for_user(user, since, limit)
        # The client stores last_seq and asks for since=last_seq next time.
        # If len(messages) == limit there may be more: call again with since=last_seq.
        return {"messages": msgs, "last_seq": msgs[-1]["seq"] if msgs else since}

    @router.get("/groups")
    def groups_route(user: str = Depends(current_user)):
        return {"groups": groups.groups_of(user)}

    @router.post("/groups", status_code=201)
    async def create_group_route(body: NewGroup, user: str = Depends(current_user)):
        try:
            group = await asyncio.to_thread(groups.create_group, body.name, user, body.members)
        except StorageError as exc:
            raise _http_error(exc)
        await notify_group(group)
        return group

    @router.post("/groups/{group_id}/members")
    async def add_member_route(group_id: int, body: NewMember, user: str = Depends(current_user)):
        try:
            group = await asyncio.to_thread(groups.add_member, group_id, user, body.username)
        except StorageError as exc:
            raise _http_error(exc)
        await notify_group(group)
        return group

    return router
