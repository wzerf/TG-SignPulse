"""Account chat and group API."""

from __future__ import annotations

from typing import Literal

from fastapi import (
    APIRouter,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    UploadFile,
)
from fastapi.responses import Response
from pydantic import BaseModel, Field, constr, validator

from backend.core.auth import get_current_user
from backend.services import communications as service
from backend.services.config import get_config_service


def require_chat_center():
    if (
        get_config_service().get_global_settings().get("chat_center_enabled")
        is not True
    ):
        raise HTTPException(403, "聊天中心未开启；官方验证码请在账号管理中查看")


def no_cache(response: Response):
    response.headers["Cache-Control"] = "no-store"


router = APIRouter(
    prefix="/communications",
    dependencies=[
        Depends(get_current_user),
        Depends(require_chat_center),
        Depends(no_cache),
    ],
)


class ChatInput(BaseModel):
    chat_id: constr(strip_whitespace=True, min_length=1, max_length=64)

    @validator("chat_id")
    def valid_peer(cls, value):
        service.peer_id(value)
        return value


class MessageInput(ChatInput):
    text: constr(min_length=1, max_length=4096)
    reply_to_message_id: int | None = Field(None, ge=1, le=2147483647)
    client_token: constr(strip_whitespace=True, min_length=1, max_length=200) | None = (
        None
    )

    @validator("text")
    def nonblank(cls, value):
        if not value.strip():
            raise ValueError("消息不能为空")
        return value


class DialogAction(ChatInput):
    action: Literal["read", "archive", "unarchive", "pin", "unpin", "mute", "unmute"]


@router.get("/{account}/dialogs")
async def dialogs(
    account: str,
    query: str = Query("", max_length=200),
    offset: int = Query(0, ge=0, le=100000),
    limit: int = Query(50, ge=1, le=100),
    archived: bool = False,
    kind: Literal["all", "private", "groups", "channels"] = "all",
    force: bool = False,
):
    return await service.dialogs(account, query, offset, limit, archived, kind, force)


@router.get("/{account}/messages")
async def messages(
    request: Request,
    account: str,
    chat_id: str = Query(..., max_length=64),
    before_id: int = Query(0, ge=0, le=2147483647),
    after_id: int = Query(0, ge=0, le=2147483647),
    limit: int = Query(50, ge=1, le=100),
    force: bool = False,
):
    if await request.is_disconnected():
        raise HTTPException(499, "CLIENT_CLOSED_REQUEST")
    if after_id > 0:
        return await service.messages(
            account, chat_id, before_id, limit, force, after_id=after_id
        )
    return await service.messages(account, chat_id, before_id, limit, force)


@router.get("/{account}/updates")
async def updates(
    request: Request,
    account: str,
    chat_id: str | None = Query(None, max_length=64),
    after_id: int = Query(0, ge=0, le=2147483647),
    limit: int = Query(100, ge=1, le=100),
    kind: Literal["all", "private", "groups", "channels"] = "all",
):
    if await request.is_disconnected():
        raise HTTPException(499, "CLIENT_CLOSED_REQUEST")
    return await service.updates(account, after_id, limit, chat_id, kind)


@router.post("/{account}/messages")
async def send(
    request: Request,
    account: str,
    body: MessageInput,
):
    idempotency_key = (
        request.headers.get("Idempotency-Key") or body.client_token or ""
    ).strip()
    if idempotency_key:
        return await service.send_message(
            account,
            body.chat_id,
            body.text,
            body.reply_to_message_id,
            idempotency_key=idempotency_key,
        )
    return await service.send_message(
        account, body.chat_id, body.text, body.reply_to_message_id
    )


@router.put("/{account}/messages/{message_id}")
async def edit(account: str, body: MessageInput, message_id: int):
    if not 1 <= message_id <= 2147483647:
        raise HTTPException(422, "消息 ID 无效")
    return await service.edit_message(account, body.chat_id, message_id, body.text)


@router.delete("/{account}/messages/{message_id}")
async def delete(account: str, body: ChatInput, message_id: int):
    if not 1 <= message_id <= 2147483647:
        raise HTTPException(422, "消息 ID 无效")
    return await service.delete_message(account, body.chat_id, message_id)


@router.post("/{account}/media")
async def upload(
    account: str,
    chat_id: str = Form(...),
    file: UploadFile = File(...),
    caption: str = Form(""),
    reply_to_message_id: int | None = Form(None),
):
    from pathlib import PurePosixPath

    try:
        service.peer_id(chat_id)
        if len(caption) > 1024 or (
            reply_to_message_id is not None
            and not 1 <= reply_to_message_id <= 2147483647
        ):
            raise HTTPException(422, "附件说明或回复消息 ID 无效")
        async with service.media_upload_admission(account) as client:
            data = await file.read(service.MAX_MEDIA_BYTES + 1)
            try:
                if len(data) > service.MAX_MEDIA_BYTES:
                    raise HTTPException(413, "附件不能超过 20 MiB")
                if not data:
                    raise HTTPException(422, "不能发送空文件")
                filename = PurePosixPath(
                    (file.filename or "attachment.bin").replace("\\", "/")
                ).name
                filename = (
                    "".join(c for c in filename if c.isprintable())[:200]
                    or "attachment.bin"
                )
                return await service.send_media_with_client(
                    client, chat_id, data, filename, caption, reply_to_message_id
                )
            finally:
                # Release the buffer before yielding its admission to another
                # request, even if closing the uploaded file later takes time.
                del data
    finally:
        await file.close()


@router.get("/{account}/media/{message_id}")
async def download(
    account: str, message_id: int, chat_id: str = Query(..., max_length=64)
):
    if not 1 <= message_id <= 2147483647:
        raise HTTPException(422, "消息 ID 无效")
    data = await service.download_media(account, chat_id, message_id)
    return Response(
        data,
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": f'attachment; filename="telegram-{message_id}.bin"',
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
        },
    )


@router.get("/{account}/avatar/{chat_id}")
async def avatar(account: str, chat_id: str):
    import hashlib

    from backend.core.config import get_settings
    from backend.services import avatar_cache

    _, account = service.checked_account(account)
    peer = service.peer_id(chat_id)
    if not isinstance(peer, int):
        raise HTTPException(422, "头像需要会话 ID")
    directory = get_settings().resolve_workdir() / "avatars" / "chats"
    directory.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha256(account.encode()).hexdigest()[:32]
    cache = directory / f"center_{key}_{peer}.jpg"
    marker = cache.with_suffix(".no_avatar")
    if avatar_cache.marker_hits_no_avatar(marker):
        raise HTTPException(404, "No avatar available")
    data = avatar_cache.read_cached_avatar(cache)
    if data is None:
        try:
            data = await avatar_cache.get_avatar_bytes(
                cache,
                marker,
                lambda: service.download_chat_avatar(account, str(peer)),
            )
        except HTTPException:
            raise
        except Exception:
            raise HTTPException(502, "头像暂时不可用") from None
        if data is None:
            avatar_cache.mark_no_avatar(marker)
            raise HTTPException(404, "No avatar available")
    return Response(
        data, media_type="image/jpeg", headers={"Cache-Control": "no-store"}
    )


@router.post("/{account}/dialogs/action")
async def action(account: str, body: DialogAction):
    return await service.dialog_action(account, body.chat_id, body.action)
