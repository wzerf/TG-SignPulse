"""账号聊天操作：复用已有授权会话，不触发交互式登录。"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import tempfile
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from typing import Any, Optional
from weakref import WeakValueDictionary

from fastapi import HTTPException

from backend.services.telegram import get_telegram_service
from backend.utils.account_locks import get_account_lock
from backend.utils.cache import TTLCache
from backend.utils.names import validate_storage_name
from backend.utils.tg_session import (
    get_account_status,
    get_account_storage_id,
    get_global_semaphore,
    set_account_status,
)
from tg_signer.compat import is_session_invalid_error

logger = logging.getLogger("backend.communications")

MAX_MEDIA_BYTES = 20 * 1024 * 1024
_media_upload_semaphore = asyncio.Semaphore(2)
_CHAT_CLIENT_IDLE_SECONDS = 90
_MEDIA_CACHE_TTL_SECONDS = 7 * 24 * 60 * 60
_MEDIA_CACHE_CLEANUP_INTERVAL_SECONDS = 60 * 60
_MESSAGE_OBJECT_CACHE_TTL = 10 * 60
_last_media_cache_cleanup = 0.0

# Keep only a bounded, short-lived prefix of each Telegram dialog list. A
# large account must never require a full scan just to render the first page.
_DIALOG_CACHE_TTL = 30
_DIALOG_PREFETCH = 100
_DIALOG_CACHE_LIMIT = 300


@dataclass
class _DialogSnapshot:
    identity: tuple
    items: list[dict]
    complete: bool


_dialog_snapshots = TTLCache[_DialogSnapshot](maxsize=16, ttl=_DIALOG_CACHE_TTL)
_dialog_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
_dialog_photos = TTLCache[str](maxsize=2048, ttl=_DIALOG_CACHE_TTL)
_dialog_versions: dict[str, int] = {}
_MESSAGE_CACHE_TTL = 15
_MESSAGE_CACHE_MAX_BYTES = 256 * 1024
_message_pages = TTLCache[dict](maxsize=32, ttl=_MESSAGE_CACHE_TTL)
_message_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
_message_objects = TTLCache[Any](maxsize=2048, ttl=_MESSAGE_OBJECT_CACHE_TTL)


@dataclass
class _ChatClientLease:
    client: Any
    service: Any
    identity: tuple
    last_used: float
    idle_task: Optional[asyncio.Task] = None


_chat_client_leases: dict[str, _ChatClientLease] = {}


def _snapshot_key(account: str, archived: bool) -> str:
    return f"{account}:{int(archived)}"


def _account_identity(account: str) -> tuple:
    return (
        get_account_storage_id(account),
        get_account_status(account).get("checked_at"),
    )


def invalidate_dialogs(account: str) -> None:
    for archived in (False, True):
        key = _snapshot_key(account, archived)
        _dialog_snapshots.delete(key)
        _dialog_versions[key] = _dialog_versions.get(key, 0) + 1


def invalidate_messages(account: str) -> None:
    # Also invalidate pages for username/ID aliases of the same conversation.
    for key in _message_pages.keys():
        if key.startswith(f"{account}\0"):
            _message_pages.delete(key)
    for key in _message_objects.keys():
        if key.startswith(f"{account}\0"):
            _message_objects.delete(key)


def _message_object_key(account: str, peer: str, message_id: int) -> str:
    return f"{account}\0{_account_identity(account)}\0{peer}\0{message_id}"


def _media_cache_dir() -> Path:
    from backend.core.config import get_settings

    directory = get_settings().resolve_base_dir() / "cache" / "media"
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def _media_cache_path(account: str, peer: str, message_id: int) -> Path:
    # 带上账号不可变存储标识，账号删除重建或重新登录后不会命中旧会话的附件缓存。
    storage_id = get_account_storage_id(account)
    digest = hashlib.sha256(
        f"{account}\0{storage_id}\0{peer}\0{message_id}".encode("utf-8")
    ).hexdigest()
    directory = _media_cache_dir() / digest[:2]
    directory.mkdir(parents=True, exist_ok=True)
    return directory / digest


def _cleanup_media_cache_if_due(directory: Path) -> None:
    global _last_media_cache_cleanup
    now = time.time()
    if (
        _last_media_cache_cleanup
        and now - _last_media_cache_cleanup < _MEDIA_CACHE_CLEANUP_INTERVAL_SECONDS
    ):
        return
    _last_media_cache_cleanup = now
    cutoff = now - _MEDIA_CACHE_TTL_SECONDS
    try:
        for entry in directory.rglob("*"):
            try:
                if entry.is_file() and entry.stat().st_mtime < cutoff:
                    entry.unlink(missing_ok=True)
            except OSError:
                continue
    except OSError:
        pass


def _read_media_cache(account: str, peer: str, message_id: int) -> bytes | None:
    try:
        path = _media_cache_path(account, peer, message_id)
        if not path.is_file():
            return None
        stat = path.stat()
        if stat.st_size > MAX_MEDIA_BYTES:
            path.unlink(missing_ok=True)
            return None
        if time.time() - stat.st_mtime >= _MEDIA_CACHE_TTL_SECONDS:
            path.unlink(missing_ok=True)
            return None
        return path.read_bytes()
    except OSError:
        return None


def _delete_media_cache(account: str, peer: str, message_id: int) -> None:
    with contextlib.suppress(OSError):
        _media_cache_path(account, peer, message_id).unlink(missing_ok=True)


def _write_media_cache(account: str, peer: str, message_id: int, data: bytes) -> None:
    if not data or len(data) > MAX_MEDIA_BYTES:
        return
    temp_name: str | None = None
    try:
        path = _media_cache_path(account, peer, message_id)
        _cleanup_media_cache_if_due(path.parent.parent)
        fd, temp_name = tempfile.mkstemp(
            prefix=".media_", suffix=".tmp", dir=str(path.parent)
        )
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        with contextlib.suppress(OSError):
            os.chmod(temp_name, 0o600)
        os.replace(temp_name, path)
        temp_name = None
    except OSError:
        pass
    finally:
        if temp_name is not None:
            with contextlib.suppress(OSError):
                os.unlink(temp_name)


def _photo_key(account: str, peer: str) -> str:
    return f"{account}:{_account_identity(account)}:{peer}"


def _require_valid_session(account: str) -> None:
    status = get_account_status(account)
    if status.get("needs_relogin") and status.get("code") in {
        "AUTH_KEY_DUPLICATED",
        "ACCOUNT_SESSION_INVALID",
    }:
        raise HTTPException(409, status["code"])


def _session_error_code(exc: Exception) -> str | None:
    if (
        "AUTH_KEY_DUPLICATED" in str(exc).upper()
        or getattr(exc, "ID", None) == "AUTH_KEY_DUPLICATED"
    ):
        return "AUTH_KEY_DUPLICATED"
    if is_session_invalid_error(exc):
        return "ACCOUNT_SESSION_INVALID"
    return None


def peer_id(value: str) -> int | str:
    """仅接受 Telegram ID 或用户名，拒绝链接及文件系统输入。"""
    import re

    value = str(value).strip()
    if re.fullmatch(r"-?[0-9]{1,20}", value):
        number = int(value)
        if number and -(2**63) < number < 2**63:
            return number
    if re.fullmatch(r"@?[A-Za-z][A-Za-z0-9_]{3,31}", value):
        return value.lstrip("@")
    raise HTTPException(422, "会话 ID 或用户名无效")


def checked_account(account: str):
    try:
        account = validate_storage_name(account, field_name="account")
    except ValueError:
        raise HTTPException(422, "账号名称无效") from None
    service = get_telegram_service()
    if not service.account_exists(account):
        raise HTTPException(404, "账号不存在，请先登录账号")
    return service, account


def _lease_reusable(service: Any, account: str, lease: _ChatClientLease) -> bool:
    if lease.service is not service:
        return False
    if not getattr(lease.client, "is_connected", True):
        return False
    try:
        return lease.identity == _account_identity(account)
    except Exception:
        return False


async def _close_lease(
    lease: _ChatClientLease, *, cancel_watchdog: bool = True
) -> None:
    if (
        cancel_watchdog
        and lease.idle_task is not None
        and lease.idle_task is not asyncio.current_task()
    ):
        lease.idle_task.cancel()
        lease.idle_task = None
    try:
        await lease.client.__aexit__(None, None, None)
    except Exception:
        with contextlib.suppress(Exception):
            if getattr(lease.client, "is_connected", False):
                await lease.client.disconnect()


def _lease_watchdog(account: str, lease: _ChatClientLease) -> None:
    async def watch() -> None:
        try:
            interval = max(5.0, min(15.0, _CHAT_CLIENT_IDLE_SECONDS / 2))
            while True:
                await asyncio.sleep(interval)
                if _chat_client_leases.get(account) is not lease:
                    return
                if time.monotonic() - lease.last_used < _CHAT_CLIENT_IDLE_SECONDS:
                    continue
                async with get_account_lock(account):
                    if _chat_client_leases.get(account) is not lease:
                        return
                    # 等锁期间可能有新请求刚复用过该连接，需重新确认空闲时间。
                    if time.monotonic() - lease.last_used < _CHAT_CLIENT_IDLE_SECONDS:
                        continue
                    _chat_client_leases.pop(account, None)
                    await _close_lease(lease, cancel_watchdog=False)
                return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("Chat client idle cleanup failed for %s: %s", account, exc)

    with contextlib.suppress(RuntimeError):
        lease.idle_task = asyncio.create_task(watch())


async def _acquire_chat_lease(service: Any, account: str) -> _ChatClientLease:
    existing = _chat_client_leases.get(account)
    if existing is not None:
        if _lease_reusable(service, account, existing):
            existing.last_used = time.monotonic()
            return existing
        _chat_client_leases.pop(account, None)
        await _close_lease(existing)

    client, _ = service._build_account_client(account, no_updates=True)
    await client.__aenter__()
    try:
        identity = _account_identity(account)
    except Exception:
        identity = ()
    lease = _ChatClientLease(
        client=client,
        service=service,
        identity=identity,
        last_used=time.monotonic(),
    )
    _chat_client_leases[account] = lease
    _lease_watchdog(account, lease)
    return lease


async def _discard_chat_lease(account: str) -> None:
    lease = _chat_client_leases.pop(account, None)
    if lease is not None:
        await _close_lease(lease)


@asynccontextmanager
async def _client_for_account(service: Any, account: str):
    # 聊天中心请求共享租约内已连接的 Client，避免每次媒体下载都重新握手；
    # 空闲超时后自动断开，账号锁仍覆盖每次请求，保证与签到等任务串行访问。
    try:
        _require_valid_session(account)
        await service.verify_account_proxy(account)
        async with get_account_lock(account):
            _require_valid_session(account)
            # Match the established account-lock -> global Telegram permit order.
            async with get_global_semaphore():
                # Waiting or canceled requests must not retain an unstarted
                # client in the shared client cache.
                try:
                    lease = await _acquire_chat_lease(service, account)
                    yield lease.client
                except HTTPException:
                    raise
                except Exception as exc:
                    code = _session_error_code(exc)
                    if code:
                        # Telegram has revoked this authorization. Do not retry or
                        # delete the account/session artifacts automatically.
                        await _discard_chat_lease(account)
                        set_account_status(
                            account,
                            status="invalid",
                            message=code,
                            code=code,
                            needs_relogin=True,
                        )
                        raise HTTPException(409, code) from None
                    raise
    except HTTPException:
        raise
    except Exception as exc:
        # Telegram 异常可能携带手机号/请求正文，不向面板回传原始异常。
        from pyrogram.errors import FloodWait, RPCError

        if isinstance(exc, FloodWait):
            raise HTTPException(
                429,
                "Telegram 操作频繁，请稍后重试",
                headers={"Retry-After": str(max(1, int(exc.value)))},
            ) from None
        if isinstance(exc, RPCError):
            code = getattr(exc, "ID", "TELEGRAM_ERROR")
            raise HTTPException(400, f"Telegram 操作失败：{code}") from None
        raise HTTPException(
            502, "Telegram 连接或操作失败，请检查账号授权及代理"
        ) from None


@asynccontextmanager
async def account_client(account: str):
    service, account = checked_account(account)
    async with _client_for_account(service, account) as client:
        yield client


async def resolve_chat(client: Any, chat_id: str) -> int | str:
    """Restore the peer from this account's dialogs in string-session mode."""
    peer = peer_id(chat_id)
    if isinstance(peer, int) and getattr(client, "in_memory", False):
        from pyrogram.errors import PeerIdInvalid

        try:
            await client.storage.get_peer_by_id(peer)
        except KeyError:
            async for dialog in client.get_dialogs():
                if dialog.chat.id == peer:
                    break
            else:
                raise PeerIdInvalid
    return peer


async def download_chat_avatar(account: str, chat_id: str) -> bytes | None:
    async with account_client(account) as client:
        photo_id = _dialog_photos.get(_photo_key(account, chat_id))
        if photo_id is None:
            chat = await client.get_chat(await resolve_chat(client, chat_id))
            photo_id = getattr(getattr(chat, "photo", None), "small_file_id", None)
        if not photo_id:
            return None
        data = bytearray()
        async for chunk in client.stream_media(photo_id):
            data.extend(chunk)
            if len(data) > 128 * 1024:
                raise HTTPException(413, "头像超过大小限制")
        return bytes(data) or None


@asynccontextmanager
async def media_upload_admission(account: str):
    """Bound upload buffers before reading, then retain Telegram admission through send."""
    service, account = checked_account(account)
    async with _media_upload_semaphore:
        async with _client_for_account(service, account) as client:
            yield client


def timestamp(value: Any) -> str | None:
    if not isinstance(value, datetime):
        return None
    # Kurigram 返回的 naive datetime 为本地时间，直接 astimezone(utc) 转换避免产生时区偏移
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def message_data(message: Any) -> dict:
    sender = getattr(message, "from_user", None) or getattr(
        message, "sender_chat", None
    )
    sender_name = getattr(sender, "title", None) or " ".join(
        filter(
            None,
            [getattr(sender, "first_name", None), getattr(sender, "last_name", None)],
        )
    )
    media = getattr(message, "media", None)
    return {
        "id": message.id,
        "chat_id": str(message.chat.id),
        "text": str(
            getattr(message, "text", None) or getattr(message, "caption", None) or ""
        ),
        "date": timestamp(getattr(message, "date", None)),
        "outgoing": bool(getattr(message, "outgoing", False)),
        "sender_name": sender_name or "",
        "reply_to_message_id": getattr(message, "reply_to_message_id", None),
        "media_type": getattr(media, "value", str(media)) if media else None,
        "has_media": bool(media),
    }


def dialog_data(dialog: Any, archived: bool) -> dict:
    chat = dialog.chat
    last = getattr(dialog, "top_message", None)
    kind = getattr(chat.type, "value", str(chat.type))
    return {
        "id": str(chat.id),
        "title": getattr(chat, "title", None)
        or " ".join(
            filter(
                None,
                [getattr(chat, "first_name", None), getattr(chat, "last_name", None)],
            )
        )
        or str(chat.id),
        "username": getattr(chat, "username", None),
        "type": kind,
        "unread_count": getattr(dialog, "unread_messages_count", 0),
        "archived": archived,
        "has_avatar": bool(getattr(chat, "photo", None)),
        "last_message": str(
            getattr(last, "text", None) or getattr(last, "caption", None) or ""
        ),
        "last_message_at": timestamp(getattr(last, "date", None)),
    }


async def dialogs(
    account: str,
    query: str = "",
    offset: int = 0,
    limit: int = 50,
    archived: bool = False,
    kind: str = "all",
    force: bool = False,
) -> dict:
    _, account = checked_account(account)
    _require_valid_session(account)
    key = _snapshot_key(account, archived)
    lock = _dialog_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _dialog_locks[key] = lock
    async with lock:
        _require_valid_session(account)
        identity = _account_identity(account)
        version = _dialog_versions.get(key, 0)
        return await _dialog_page(
            account, key, identity, version, query, offset, limit, archived, kind, force
        )


async def _dialog_page(
    account, key, identity, version, query, offset, limit, archived, kind, force
):
    items = []
    matched = 0
    chat_types = {
        "private": {"private", "bot", "direct"},
        "groups": {"group", "supergroup", "forum"},
        "channels": {"channel"},
    }.get(kind)
    query = query.strip().casefold()

    def matches(item):
        return (chat_types is None or item["type"] in chat_types) and (
            not query
            or query
            in f"{item['title']} @{item['username'] or ''} {item['id']} {item['last_message']}".casefold()
        )

    def page(items, complete):
        return {
            "items": items[:limit],
            "has_more": len(items) > limit or (not complete and len(items) <= limit),
            "next_offset": offset + min(len(items), limit),
        }

    cached = _dialog_snapshots.get(key)
    full_scan = force
    if not force and cached is not None and cached.identity == identity:
        filtered = [item for item in cached.items if matches(item)]
        cached_page = filtered[offset : offset + limit + 1]
        if len(cached_page) > limit or cached.complete:
            return page(cached_page, cached.complete)
        # The warm prefix was not deep enough for this page; scan once more
        # without the short prefix cutoff and publish the larger snapshot.
        full_scan = True

    prefix = []
    complete = True
    async with account_client(account) as client:
        async for dialog in client.get_dialogs(from_archive=archived):
            item = dialog_data(dialog, archived)
            if len(prefix) < _DIALOG_CACHE_LIMIT:
                prefix.append(item)
            else:
                complete = False
            photo_id = getattr(
                getattr(dialog.chat, "photo", None), "small_file_id", None
            )
            if photo_id:
                _dialog_photos.set(_photo_key(account, item["id"]), photo_id)
            if matches(item):
                matched += 1
                if matched > offset and len(items) <= limit:
                    items.append(item)
            if len(items) > limit and len(prefix) >= (
                _DIALOG_CACHE_LIMIT if full_scan else _DIALOG_PREFETCH
            ):
                complete = False
                break
            if not full_scan and len(prefix) >= _DIALOG_CACHE_LIMIT:
                complete = False
                break
    # Do not publish if the account was replaced/re-authenticated mid-request.
    if (
        _dialog_versions.get(key, 0) == version
        and _account_identity(account) == identity
    ):
        _dialog_snapshots.set(key, _DialogSnapshot(identity, prefix, complete))
    return page(items, complete)


async def messages(
    account: str, chat_id: str, before_id: int, limit: int, force: bool = False
) -> dict:
    _, account = checked_account(account)
    _require_valid_session(account)
    peer = str(peer_id(chat_id))
    identity = get_account_storage_id(account)
    key = f"{account}\0{identity!r}\0{peer}\0{before_id}\0{limit}"
    lock = _message_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _message_locks[key] = lock
    async with lock:
        _require_valid_session(account)
        # Authorization or writes may have changed while waiting for a reader.
        current_identity = get_account_storage_id(account)
        if current_identity != identity:
            raise HTTPException(409, "ACCOUNT_SESSION_INVALID")
        cached = _message_pages.get(key)
        if cached is not None and not force:
            return cached
        version = _dialog_versions.get(_snapshot_key(account, False), 0)
        page = await _fetch_message_page(account, peer, before_id, limit)
        if (
            peer != "777000"
            and get_account_storage_id(account) == identity
            and _dialog_versions.get(_snapshot_key(account, False), 0) == version
            and len(json.dumps(page, ensure_ascii=False).encode("utf-8"))
            <= _MESSAGE_CACHE_MAX_BYTES
        ):
            _message_pages.set(key, page)
        return page


async def _fetch_message_page(
    account: str, chat_id: str, before_id: int, limit: int
) -> dict:
    # Kurigram's iterator makes another GetHistory RPC when a short page is
    # returned. The underlying single-page helper avoids that extra round trip.
    from pyrogram.methods.messages.get_chat_history import get_chunk

    items = []
    async with account_client(account) as client:
        peer = await resolve_chat(client, chat_id)
        cursor = before_id
        object_prefix: str | None = None
        while len(items) <= limit:
            batch_limit = min(100, limit + 1 - len(items))
            batch = await get_chunk(client, peer, offset_id=cursor, limit=batch_limit)
            if not batch:
                break
            next_cursor = min(message.id for message in batch)
            if cursor and next_cursor >= cursor:
                break
            for message in batch:
                if getattr(message, "empty", False):
                    continue
                if getattr(message, "media", None):
                    if object_prefix is None:
                        object_prefix = (
                            f"{account}\0{_account_identity(account)}\0{peer}\0"
                        )
                    _message_objects.set(f"{object_prefix}{message.id}", message)
                items.append(message_data(message))
            if len(batch) < batch_limit:
                break
            cursor = next_cursor
    page = items[:limit]
    return {
        "items": list(reversed(page)),
        "has_more": len(items) > limit,
        "next_before_id": min((m["id"] for m in page), default=0),
    }


async def send_message(account: str, chat_id: str, text: str, reply: int | None = None):
    from pyrogram.enums import ParseMode

    async with account_client(account) as client:
        data = message_data(
            await client.send_message(
                await resolve_chat(client, chat_id),
                text,
                reply_to_message_id=reply,
                parse_mode=ParseMode.DISABLED,
            )
        )
    invalidate_dialogs(account)
    invalidate_messages(account)
    return data


async def edit_message(account: str, chat_id: str, message_id: int, text: str):
    from pyrogram.enums import ParseMode

    async with account_client(account) as client:
        data = message_data(
            await client.edit_message_text(
                await resolve_chat(client, chat_id),
                message_id,
                text,
                parse_mode=ParseMode.DISABLED,
            )
        )
    invalidate_dialogs(account)
    invalidate_messages(account)
    return data


async def delete_message(account: str, chat_id: str, message_id: int):
    async with account_client(account) as client:
        await client.delete_messages(
            await resolve_chat(client, chat_id), message_id, revoke=True
        )
    _delete_media_cache(account, str(peer_id(chat_id)), message_id)
    invalidate_dialogs(account)
    invalidate_messages(account)
    return {"ok": True}


async def send_media_with_client(
    client: Any,
    chat_id: str,
    data: bytes,
    filename: str,
    caption: str,
    reply: int | None,
):
    from pyrogram.enums import ParseMode

    if len(data) > MAX_MEDIA_BYTES:
        raise HTTPException(413, "附件不能超过 20 MiB")
    with BytesIO(data) as stream:
        stream.name = filename
        return message_data(
            await client.send_document(
                await resolve_chat(client, chat_id),
                stream,
                file_name=filename,
                caption=caption,
                reply_to_message_id=reply,
                parse_mode=ParseMode.DISABLED,
            )
        )


async def send_media(
    account: str,
    chat_id: str,
    data: bytes,
    filename: str,
    caption: str,
    reply: int | None,
):
    async with account_client(account) as client:
        data = await send_media_with_client(
            client, chat_id, data, filename, caption, reply
        )
    invalidate_dialogs(account)
    invalidate_messages(account)
    return data


async def download_media(account: str, chat_id: str, message_id: int) -> bytes:
    _, account = checked_account(account)
    _require_valid_session(account)
    peer = str(peer_id(chat_id))
    cached = _read_media_cache(account, peer, message_id)
    if cached is not None:
        return cached

    async with account_client(account) as client:
        resolved_peer = await resolve_chat(client, chat_id)
        cache_key = _message_object_key(account, peer, message_id)
        message = _message_objects.get(cache_key)
        if message is None or getattr(message, "empty", False):
            message = await client.get_messages(resolved_peer, message_id)
            if message is not None and getattr(message, "media", None):
                _message_objects.set(cache_key, message)
        if not message or not getattr(message, "media", None):
            raise HTTPException(404, "消息附件不存在")
        media = next(
            (
                getattr(message, key, None)
                for key in (
                    "document",
                    "video",
                    "audio",
                    "voice",
                    "photo",
                    "animation",
                    "sticker",
                    "video_note",
                )
                if getattr(message, key, None)
            ),
            None,
        )
        if media is None:
            raise HTTPException(400, "该消息类型没有可下载的附件")
        if getattr(media, "file_size", 0) and media.file_size > MAX_MEDIA_BYTES:
            raise HTTPException(413, "附件超过 20 MiB 下载限制")
        data = bytearray()
        # 分块读取并检查实际长度，避免 Telegram 元数据缺失时无限分配内存。
        async for chunk in client.stream_media(message):
            data.extend(chunk)
            if len(data) > MAX_MEDIA_BYTES:
                raise HTTPException(413, "附件超过 20 MiB 下载限制")
        result = bytes(data)
        _write_media_cache(account, peer, message_id, result)
        return result


async def dialog_action(account: str, chat_id: str, action: str):
    async with account_client(account) as client:
        peer = await resolve_chat(client, chat_id)
        methods = {
            "read": "read_chat_history",
            "archive": "archive_chats",
            "unarchive": "unarchive_chats",
        }
        if action in methods:
            await getattr(client, methods[action])(peer)
        elif action in {"pin", "unpin"}:
            from pyrogram import raw

            await client.invoke(
                raw.functions.messages.ToggleDialogPin(
                    peer=raw.types.InputDialogPeer(
                        peer=await client.resolve_peer(peer)
                    ),
                    pinned=action == "pin",
                )
            )
        elif action in {"mute", "unmute"}:
            from pyrogram import raw

            await client.invoke(
                raw.functions.account.UpdateNotifySettings(
                    peer=raw.types.InputNotifyPeer(
                        peer=await client.resolve_peer(peer)
                    ),
                    settings=raw.types.InputPeerNotifySettings(
                        mute_until=2147483647 if action == "mute" else 0
                    ),
                )
            )
        else:
            raise HTTPException(422, "不支持的会话操作")
    invalidate_dialogs(account)
    return {"ok": True}
