"""将指定 Telegram 私聊消息交给情感陪伴后端处理。"""

import base64
from asyncio import sleep
from urllib.parse import urlsplit

import httpx

from tg_signer.core.plugins import PluginContext, PluginRegistry

# 沿用情感陪伴后端 Telegram Bot 的逐条发送节奏。
_TYPING_SECONDS_PER_CHAR = 0.08
_MIN_REPLY_DELAY_SECONDS = 0.45
_MAX_REPLY_DELAY_SECONDS = 8.0
_MIN_INTER_REPLY_GAP_SECONDS = 0.65

PERMISSIONS = ["message_read", "message_write", "network"]
PARAMS_SCHEMA = [
    {
        "name": "baseUrl",
        "label": "后端地址 (baseUrl)",
        "type": "string",
        "default": "",
        "placeholder": "https://ai.example.com",
        "description": "可信情感陪伴后端的根地址，不含 API 路径。",
    },
    {
        "name": "machineCode",
        "label": "机器码",
        "type": "string",
        "default": "",
        "description": "后端 TG 频道生成的机器码，每个 Telegram 账号单独配置。",
    },
]


@PluginRegistry.register(
    name="emotional_partner",
    mode="reactive",
    description="情感陪伴 AI 回复：转发私聊文本/图片到后端并发送 AI 回复。",
    version="1.1.0",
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
    if (
        (not text and photo is None)
        or not user
        or not chat
        or getattr(message, "outgoing", False)
        or getattr(user, "is_self", False)
        or getattr(user, "is_bot", False)
        or str(chat.type).lower().split(".")[-1] != "private"
        or str(chat.id) != str(ctx.chat_id)
        or str(user.id) != str(chat.id)
        or not message.id
    ):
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
    except ValueError:
        ctx.log("请配置有效的后端地址和机器码。", level="ERROR")
        return False

    image = await _download_photo_payload(ctx, message)
    if photo is not None and image is None and not text:
        ctx.log("图片下载失败且没有文字，已跳过本轮 AI 回复。", level="WARNING")
        return False
    payload = {
        "chatId": str(chat.id),
        "messageId": str(message.id),
        "text": text,
    }
    if image is not None:
        payload["image"] = image
        ctx.log("TG 图片下载完成，正在转发至情感陪伴后端。")

    try:
        async with httpx.AsyncClient(
            timeout=90.0, follow_redirects=False, trust_env=False
        ) as client:
            response = await client.post(
                f"{base_url}/api/v1/tg-bridge/messages",
                headers={"Authorization": f"Bearer {machine_code}"},
                json=payload,
            )
            if response.status_code != 200:
                hint = {
                    502: "；请检查后端 AI 模型配置与日志",
                    413: "；图片可能超过后端大小限制",
                }.get(response.status_code, "")
                if image is not None and response.status_code in (400, 422):
                    hint = "；请确认后端已升级到支持图片的版本"
                ctx.log(
                    f"TG 后端请求失败：HTTP {response.status_code}{hint}",
                    level="WARNING",
                )
                return False
            raw_replies = response.json()["data"]["replies"]
            if not isinstance(raw_replies, list):
                raise ValueError("invalid replies")
            replies = []
            for reply in raw_replies:
                if not isinstance(reply, str):
                    raise ValueError("invalid reply")
                if reply.strip():
                    replies.append(reply.strip())
            if not replies:
                ctx.log("TG 后端本轮无需回复（主动沉默、黑名单或重复消息）。")
                return True
        sent = False
        for reply in replies:
            for offset in range(0, len(reply), 2000):
                chunk = reply[offset : offset + 2000]
                delay = min(
                    _MAX_REPLY_DELAY_SECONDS,
                    max(
                        len(chunk) * _TYPING_SECONDS_PER_CHAR,
                        _MIN_INTER_REPLY_GAP_SECONDS
                        if sent
                        else _MIN_REPLY_DELAY_SECONDS,
                    ),
                )
                # HTTP 返回的是完整回复列表，必须在实际发送每个气泡前等待。
                await sleep(delay)
                await ctx.send_message(chunk, parse_mode="disabled")
                sent = True
        return True
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        ctx.log("TG 后端连接失败或回复格式无效。", level="ERROR")
        return False


async def _download_photo_payload(ctx: PluginContext, message) -> dict | None:
    """下载触发消息的图片并编码为后端可接收的 base64 负载。"""
    photo = getattr(message, "photo", None)
    if photo is None:
        return None
    try:
        data = await message.download(in_memory=True)
    except Exception as exc:
        reason = str(exc)
        if "PLUGIN_MEDIA_TOO_LARGE" in reason:
            hint = "图片超过大小限制"
        elif "PLUGIN_MEDIA_DISABLED" in reason:
            hint = "图片转发已禁用"
        else:
            hint = type(exc).__name__
        ctx.log(f"图片下载失败：{hint}", level="WARNING")
        return None
    if hasattr(data, "getvalue"):
        data = data.getvalue()
    if not isinstance(data, (bytes, bytearray)) or not data:
        ctx.log("图片下载失败：返回的数据为空。", level="WARNING")
        return None
    return {
        "mimeType": "image/jpeg",
        "base64": base64.b64encode(bytes(data)).decode("ascii"),
        "width": getattr(photo, "width", None),
        "height": getattr(photo, "height", None),
    }
