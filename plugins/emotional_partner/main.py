"""将指定 Telegram 私聊/白名单群消息转发给情感陪伴后端，并把 AI 回复发回会话。"""

from __future__ import annotations

import base64
import hashlib
from asyncio import sleep
from urllib.parse import urlsplit

import httpx

from tg_signer.core.plugins import PluginContext, PluginRegistry

# 按字数估算 Telegram 打字节奏，并限制单轮回复的总发送时长。
_TYPING_SECONDS_PER_CHAR = 0.08
_MIN_REPLY_DELAY_SECONDS = 0.45
_MAX_REPLY_DELAY_SECONDS = 8.0
_MIN_INTER_REPLY_GAP_SECONDS = 0.65
_MAX_IMAGE_BYTES = 8 * 1024 * 1024
_MAX_PROCESSED_IDS = 200

PERMISSIONS = ["message_read", "message_write", "network"]
PARAMS_SCHEMA = [
    {
        "name": "baseUrl",
        "label": "后端地址 (baseUrl)",
        "type": "string",
        "default": "",
        "placeholder": "https://ai.example.com",
        "description": "情感陪伴后端的根地址，不含 API 路径。",
    },
    {
        "name": "machineCode",
        "label": "机器码",
        "type": "string",
        "default": "",
        "description": "由 TG 频道生成的面板机器码，每个 Telegram 账号单独配置。",
    },
    {
        "name": "chatScope",
        "label": "会话范围",
        "type": "string",
        "default": "private",
        "description": "默认只处理私聊；填 private+group 时允许白名单群。",
    },
    {
        "name": "groupWhitelist",
        "label": "群白名单",
        "type": "string",
        "default": "",
        "description": "允许接入的群 ID 或 @username，逗号/换行分隔。",
    },
    {
        "name": "groupTriggers",
        "label": "群触发方式",
        "type": "string",
        "default": "mention,reply_to_self,keyword",
        "description": "群聊触发：mention、reply_to_self、keyword、any，逗号分隔。",
    },
    {
        "name": "groupKeywords",
        "label": "群关键词",
        "type": "string",
        "default": "",
        "description": "群聊关键词触发词，逗号/换行分隔。",
    },
    {
        "name": "timeoutSeconds",
        "label": "后端超时（秒）",
        "type": "string",
        "default": "30",
        "description": "单次桥接请求超时时间，应小于监听动作超时。",
    },
]


@PluginRegistry.register(
    name="emotional_partner",
    mode="reactive",
    description="将 AI 回复转发到私聊/白名单群（文本/图片），带幂等与重启去重。",
    version="2.0.0",
    author="TG-SignPulse",
    context_version=2,
    plugin_api="2.0",
    min_app_version="2.8.0",
    permissions=PERMISSIONS,
    params_schema=PARAMS_SCHEMA,
)
async def emotional_partner_handler(ctx: PluginContext) -> bool:
    message = ctx.message
    user = getattr(message, "from_user", None)
    chat = getattr(message, "chat", None)
    photo = getattr(message, "photo", None)
    text = (
        getattr(message, "text", None)
        or (getattr(message, "caption", None) if photo is not None else None)
        or ""
    ).strip()
    chat_type = _chat_type(chat)
    is_private = chat_type == "private"
    if (
        (not text and photo is None)
        or not user
        or not chat
        or getattr(message, "outgoing", False)
        or getattr(user, "is_self", False)
        or getattr(user, "is_bot", False)
        or str(chat.id) != str(ctx.chat_id)
        or not message.id
    ):
        return False
    if is_private:
        if str(user.id) != str(chat.id):
            return False
    elif chat_type in {"group", "supergroup", "forum"}:
        if not _group_allowed(chat, ctx):
            return False
        if not getattr(user, "id", None):
            return False
    else:
        return False

    base_url = str(ctx.params.get("baseUrl") or "").strip().rstrip("/")
    machine_code = str(ctx.params.get("machineCode") or "").strip()
    try:
        url = urlsplit(base_url)
        if (
            url.scheme not in ("http", "https")
            or not url.hostname
            or url.username
            or url.password
            or url.query
            or url.fragment
            or not machine_code
        ):
            raise ValueError("invalid configuration")
        if url.scheme != "https" and url.hostname not in {"127.0.0.1", "localhost"}:
            raise ValueError("https required")
    except ValueError:
        ctx.log("请配置有效的后端地址和机器码。", level="ERROR")
        return False

    message_ids = _message_ids(message)
    idempotency_key = _idempotency_key(ctx, chat.id, message_ids)
    storage = _chat_storage(ctx)
    completed = await _load_record(storage, f"batch:{idempotency_key}")
    if completed and set(message_ids).issubset(set(completed.get("messageIds") or [])):
        ctx.log("本轮消息已处理并发送，跳过重复回复。", level="INFO")
        return True
    processed = await _load_record(storage, "processed_ids")
    processed_ids = processed.get("ids") if isinstance(processed, dict) else []
    if (
        isinstance(processed_ids, list)
        and message_ids
        and set(message_ids).issubset({str(item) for item in processed_ids})
    ):
        ctx.log("本轮消息已处理，跳过重复请求。", level="INFO")
        return True

    trigger = _trigger_for(message, text, ctx, is_private)
    if not is_private and trigger is None:
        return False

    image_payload = await _download_photo_payload(ctx, message)
    if photo is not None and image_payload is None and not text:
        ctx.log("图片下载失败且没有文字，已跳过本轮 AI 回复。", level="WARNING")
        return False

    payload: dict = {
        "protocolVersion": 2,
        "accountKey": _account_key(ctx),
        "taskName": _task_name(ctx),
        "chatId": str(chat.id),
        "messageId": str(message.id),
        "messageIds": [str(item) for item in message_ids],
        "chatType": "group"
        if chat_type in {"group", "supergroup", "forum"}
        else chat_type,
        "trigger": trigger or "private",
        "text": text,
        "idempotencyKey": idempotency_key,
        "mentionsSelf": bool(getattr(message, "mentions_self", False))
        or bool(getattr(message, "mentioned_me", False)),
        "replyToSelf": bool(getattr(message, "reply_to_self", False)),
        "sender": {
            "id": str(getattr(user, "id", "") or ""),
            "name": _user_name(user),
            "username": getattr(user, "username", None),
            "isBot": bool(getattr(user, "is_bot", False)),
        },
    }
    reply_to_message_id = getattr(message, "reply_to_message_id", None)
    if reply_to_message_id:
        payload["replyToMessageId"] = str(reply_to_message_id)
    member_count = getattr(chat, "members_count", None)
    if isinstance(member_count, int):
        payload["memberCount"] = member_count
    occurred_at = getattr(message, "date", None)
    if occurred_at is not None and hasattr(occurred_at, "isoformat"):
        payload["occurredAt"] = occurred_at.isoformat().replace("+00:00", "Z")
    if image_payload is not None:
        payload["image"] = image_payload
        base64_text = str(image_payload.get("base64") or "")
        encoded_size = (len(base64_text) * 3) // 4
        if encoded_size <= _MAX_IMAGE_BYTES:
            payload["attachments"] = [
                {
                    "messageId": str(message.id),
                    "kind": "photo",
                    "mimeType": image_payload.get("mimeType") or "image/jpeg",
                    "size": encoded_size,
                    "base64": base64_text,
                }
            ]
        else:
            payload.pop("image", None)
            ctx.log("图片体积过大，已降级为纯文本转发。", level="WARNING")
        if image_payload is not None:
            ctx.log("TG 图片下载完成，正在转发至情感陪伴后端。")

    # 允许一次同幂等键重试，仅在尚未发送任何内容前生效。
    timeout_seconds = _timeout_seconds(ctx)
    response_data = None
    try:
        for attempt in range(2):
            try:
                async with httpx.AsyncClient(
                    timeout=timeout_seconds, follow_redirects=False, trust_env=False
                ) as client:
                    response = await client.post(
                        f"{base_url}/api/v1/tg-bridge/messages",
                        headers={
                            "Authorization": f"Bearer {machine_code}",
                            "X-Idempotency-Key": idempotency_key,
                        },
                        json=payload,
                    )
                if response.status_code != 200:
                    hint = {
                        409: "请求正在处理中",
                        413: "图片/内容超过后端大小限制",
                        502: "后端 AI 模型不可用，请检查运行日志",
                    }.get(response.status_code, "")
                    if image_payload is not None and response.status_code in (400, 422):
                        hint = "请确认后端已升级并支持图片字段"
                    ctx.log(
                        f"TG 后端请求失败：HTTP {response.status_code}{hint}",
                        level="WARNING",
                    )
                    return False
                response_data = response.json()
                break
            except (httpx.TimeoutException, httpx.TransportError):
                if attempt == 0:
                    await sleep(0.5)
                    continue
                raise
        if not isinstance(response_data, dict):
            raise ValueError("invalid response")
        data = response_data.get("data") or {}
        replies = _parse_replies(data)
        skipped_reason = data.get("skippedReason")
        if not replies:
            if skipped_reason:
                ctx.log(f"TG 后端本轮无需回复（{skipped_reason}）。", level="INFO")
            else:
                ctx.log("TG 后端本轮无需回复（主动沉默、黑名单或重复消息）。")
            await _save_processed(storage, processed_ids, message_ids, idempotency_key)
            return True

        chunks = _split_replies(replies)
        progress = await _load_record(storage, f"progress:{idempotency_key}")
        sent_chunks = (
            int(progress.get("sentChunks", 0)) if isinstance(progress, dict) else 0
        )
        sent_count = 0
        try:
            for index, chunk in enumerate(chunks):
                if index < sent_chunks:
                    sent_count += 1
                    continue
                delay = min(
                    _MAX_REPLY_DELAY_SECONDS,
                    max(
                        len(chunk) * _TYPING_SECONDS_PER_CHAR,
                        _MIN_INTER_REPLY_GAP_SECONDS
                        if sent_count
                        else _MIN_REPLY_DELAY_SECONDS,
                    ),
                )
                await sleep(delay)
                await ctx.send_message(chunk, parse_mode="disabled")
                sent_count += 1
                await _save_record(
                    storage,
                    f"progress:{idempotency_key}",
                    {"sentChunks": sent_count, "messageIds": message_ids},
                )
        except Exception as exc:
            await _save_record(
                storage,
                f"progress:{idempotency_key}",
                {
                    "sentChunks": sent_count,
                    "messageIds": message_ids,
                    "error": type(exc).__name__,
                },
            )
            ctx.log(
                f"TG 回复发送中断，已发送 {sent_count}/{len(chunks)} 段：{type(exc).__name__}",
                level="ERROR",
            )
            return False
        await _save_processed(storage, processed_ids, message_ids, idempotency_key)
        await _delete_record(storage, f"progress:{idempotency_key}")
        return True
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
        ctx.log(f"TG 后端请求失败或回复格式无效：{type(exc).__name__}", level="ERROR")
        return False


def _chat_type(chat) -> str:
    if chat is None:
        return ""
    raw_type = getattr(chat, "type", "")
    return str(raw_type).lower().split(".")[-1]


def _group_allowed(chat, ctx: PluginContext) -> bool:
    scope = str(ctx.params.get("chatScope") or "private").lower().replace(" ", "")
    terms = [part for part in scope.replace("+", ",").split(",") if part]
    if "group" not in terms and "groups" not in terms and "all" not in terms:
        return False
    whitelist = str(ctx.params.get("groupWhitelist") or "")
    entries = {
        item.strip().lstrip("@").lower()
        for item in whitelist.replace("\n", ",").replace(";", ",").split(",")
        if item.strip()
    }
    if not entries:
        return False
    candidates = {
        str(getattr(chat, "id", "")).lower(),
        str(getattr(chat, "username", "") or "").lstrip("@").lower(),
    }
    return bool(entries & candidates)


def _trigger_for(
    message, text: str, ctx: PluginContext, is_private: bool
) -> str | None:
    if is_private:
        return "private"
    allowed = {
        item.strip().lower()
        for item in str(
            ctx.params.get("groupTriggers") or "mention,reply_to_self,keyword"
        )
        .replace("\n", ",")
        .split(",")
        if item.strip()
    }
    if "any" in allowed:
        return "any"
    if "mention" in allowed and (
        getattr(message, "mentions_self", False)
        or getattr(message, "mentioned_me", False)
    ):
        return "mention"
    if "reply_to_self" in allowed and getattr(message, "reply_to_self", False):
        return "reply_to_self"
    if "keyword" in allowed:
        keywords = [
            item.strip().lower()
            for item in str(ctx.params.get("groupKeywords") or "")
            .replace("\n", ",")
            .split(",")
            if item.strip()
        ]
        lowered = text.lower()
        if keywords and any(keyword in lowered for keyword in keywords):
            return "keyword"
    return None


def _message_ids(message) -> list[str]:
    raw = getattr(message, "_partner_message_ids", None)
    if isinstance(raw, (list, tuple)):
        ids = [str(item) for item in raw if str(item).strip()]
        if ids:
            return ids
    return [str(message.id)]


def _account_key(ctx: PluginContext) -> str:
    identity = getattr(ctx, "identity", None)
    account_id = getattr(identity, "account_id", None)
    if isinstance(account_id, str) and account_id:
        return account_id
    configured = ctx.params.get("accountKey")
    return str(configured) if configured else ""


def _task_name(ctx: PluginContext) -> str:
    identity = getattr(ctx, "identity", None)
    task_id = getattr(identity, "task_id", None)
    if isinstance(task_id, str) and task_id:
        return task_id
    configured = ctx.params.get("taskName")
    return str(configured) if configured else ""


def _idempotency_key(ctx: PluginContext, chat_id, message_ids: list[str]) -> str:
    seed = f"{_account_key(ctx)}:{chat_id}:{','.join(message_ids)}"
    return f"sha256:{hashlib.sha256(seed.encode('utf-8')).hexdigest()}"


def _timeout_seconds(ctx: PluginContext) -> float:
    try:
        value = float(ctx.params.get("timeoutSeconds") or 30)
    except (TypeError, ValueError):
        value = 30.0
    return max(5.0, min(value, 120.0))


def _user_name(user) -> str:
    title = getattr(user, "title", None)
    if title:
        return str(title)
    parts = [getattr(user, "first_name", None), getattr(user, "last_name", None)]
    joined = " ".join(part for part in parts if part)
    return joined or str(getattr(user, "username", "") or "")


def _parse_replies(data: dict) -> list[str]:
    raw_replies = data.get("replies")
    if not isinstance(raw_replies, list):
        raise ValueError("invalid replies")
    replies = []
    for reply in raw_replies:
        if not isinstance(reply, str):
            raise ValueError("invalid reply")
        if reply.strip():
            replies.append(reply.strip())
    return replies


def _split_replies(replies: list[str]) -> list[str]:
    chunks: list[str] = []
    for reply in replies:
        for offset in range(0, len(reply), 2000):
            chunk = reply[offset : offset + 2000]
            if chunk:
                chunks.append(chunk)
    return chunks


def _chat_storage(ctx: PluginContext):
    try:
        return ctx.storage_for("chat")
    except Exception:
        return None


async def _load_record(storage, key: str) -> dict | None:
    if storage is None:
        return None
    try:
        value = await storage.get(key)
    except Exception:
        return None
    return value if isinstance(value, dict) else None


async def _save_record(storage, key: str, value: dict) -> None:
    if storage is None:
        return
    try:
        await storage.set(key, value, ttl=7 * 24 * 60 * 60)
    except Exception:
        return


async def _delete_record(storage, key: str) -> None:
    if storage is None:
        return
    try:
        await storage.delete(key)
    except Exception:
        return


async def _save_processed(storage, processed_ids, message_ids, idempotency_key) -> None:
    if not isinstance(processed_ids, list):
        processed_ids = []
    merged = processed_ids + [item for item in message_ids if item not in processed_ids]
    merged = merged[-_MAX_PROCESSED_IDS:]
    await _save_record(storage, "processed_ids", {"ids": merged})
    await _save_record(
        storage,
        f"batch:{idempotency_key}",
        {"messageIds": message_ids, "accountKey": None},
    )


async def _download_photo_payload(ctx: PluginContext, message) -> dict | None:
    """下载当前消息的图片并转为后端可接收的 base64 载荷。"""
    photo = getattr(message, "photo", None)
    if photo is None:
        return None
    try:
        data = await message.download(in_memory=True)
    except Exception as exc:
        reason = str(exc)
        if "PLUGIN_MEDIA_TOO_LARGE" in reason:
            hint = "图片超过插件大小限制"
        elif "PLUGIN_MEDIA_DISABLED" in reason:
            hint = "图片转发已禁用"
        else:
            hint = type(exc).__name__
        ctx.log(f"图片下载失败：{hint}", level="WARNING")
        return None
    if hasattr(data, "getvalue"):
        data = data.getvalue()
    if not isinstance(data, (bytes, bytearray)) or not data:
        ctx.log("图片下载失败：返回内容为空。", level="WARNING")
        return None
    if len(data) > _MAX_IMAGE_BYTES:
        ctx.log("图片体积过大，已降级为纯文本转发。", level="WARNING")
        return None
    return {
        "mimeType": "image/jpeg",
        "base64": base64.b64encode(bytes(data)).decode("ascii"),
        "width": getattr(photo, "width", None),
        "height": getattr(photo, "height", None),
    }
