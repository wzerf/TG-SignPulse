import asyncio
import base64
import importlib.util
import json
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pyrogram.enums import ParseMode

from tg_signer.core.plugin_host import PluginProcessHost
from tg_signer.core.plugin_ipc import ProxyMessage, serialize_message_for_worker
from tg_signer.core.plugins import PluginContext, PluginRegistry

PLUGIN_FILE = (
    Path(__file__).resolve().parent.parent / "plugins" / "emotional_partner" / "main.py"
)
PARAMS = {"baseUrl": "https://ai.example.com/", "machineCode": "code-1"}


def load_handler():
    spec = importlib.util.spec_from_file_location(
        "emotional_partner_plugin", PLUGIN_FILE
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.emotional_partner_handler


def build_ctx(*, chat_type="private", chat_id=1001, user_id=1001, text="在吗"):
    outgoing = chat_id != user_id
    message = ProxyMessage(
        {
            "id": 10,
            "text": text,
            "chat": {"id": chat_id, "title": None, "type": chat_type},
            "from_user": {"id": user_id, "username": "u"},
            "outgoing": outgoing,
        }
    )
    ctx = MagicMock()
    ctx.message = message
    ctx.chat_id = chat_id
    ctx.params = dict(PARAMS)
    ctx.log = MagicMock()
    ctx.send_message = AsyncMock()
    return ctx


def http_response(payload):
    return SimpleNamespace(status_code=200, json=lambda: payload)


@pytest.mark.asyncio
async def test_forwards_private_message_and_sends_reply():
    handler = load_handler()
    ctx = build_ctx()
    client = MagicMock()
    client.post = AsyncMock(
        return_value=http_response({"data": {"replies": [" 你好 ", ""]}})
    )

    delay = AsyncMock()
    with (
        patch("httpx.AsyncClient") as factory,
        patch.dict(handler.__globals__, sleep=delay),
    ):
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is True

    url = client.post.await_args.args[0]
    assert url == "https://ai.example.com/api/v1/tg-bridge/messages"
    payload = client.post.await_args.kwargs["json"]
    assert payload["protocolVersion"] == 2
    assert payload["chatId"] == "1001"
    assert payload["messageId"] == "10"
    assert payload["messageIds"] == ["10"]
    assert payload["text"] == "在吗"
    assert payload["idempotencyKey"].startswith("sha256:")
    headers = client.post.await_args.kwargs["headers"]
    assert headers["X-Idempotency-Key"] == payload["idempotencyKey"]
    ctx.send_message.assert_awaited_once_with("你好", parse_mode="disabled")
    delay.assert_awaited_once_with(0.45)


@pytest.mark.asyncio
async def test_splits_long_reply_and_ignores_non_private_chat():
    handler = load_handler()
    ctx = build_ctx()
    client = MagicMock()
    client.post = AsyncMock(
        return_value=http_response({"data": {"replies": ["a" * 4500]}})
    )

    delay = AsyncMock()
    with (
        patch("httpx.AsyncClient") as factory,
        patch.dict(handler.__globals__, sleep=delay),
    ):
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is True

    assert [len(call.args[0]) for call in ctx.send_message.await_args_list] == [
        2000,
        2000,
        500,
    ]
    assert [call.args[0] for call in delay.await_args_list] == [8.0, 8.0, 8.0]

    group_ctx = build_ctx(chat_type="supergroup", chat_id=-100)
    assert await handler(group_ctx) is False
    assert group_ctx.send_message.await_count == 0


@pytest.mark.asyncio
async def test_delays_each_bubble_before_sending():
    handler = load_handler()
    ctx = build_ctx()
    client = MagicMock()
    replies = ["嗯", "好", "明天见" * 10]
    client.post = AsyncMock(return_value=http_response({"data": {"replies": replies}}))
    events = []

    async def wait(seconds):
        events.append(("wait", seconds))

    async def send(text, **kwargs):
        events.append(("send", text))

    ctx.send_message.side_effect = send
    with (
        patch("httpx.AsyncClient") as factory,
        patch.dict(handler.__globals__, sleep=wait),
    ):
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is True

    assert events == [
        ("wait", 0.45),
        ("send", replies[0]),
        ("wait", 0.65),
        ("send", replies[1]),
        ("wait", pytest.approx(2.4)),
        ("send", replies[2]),
    ]


@pytest.mark.asyncio
async def test_returns_false_on_error_without_leaking_code():
    handler = load_handler()
    ctx = build_ctx()
    client = MagicMock()
    client.post = AsyncMock(return_value=SimpleNamespace(status_code=401))

    with patch("httpx.AsyncClient") as factory:
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is False

    logged = " ".join(str(call.args[0]) for call in ctx.log.call_args_list)
    assert "HTTP 401" in logged
    assert PARAMS["machineCode"] not in logged

    ctx.params = {**PARAMS, "machineCode": ""}
    assert await handler(ctx) is False


def test_proxy_message_exposes_direction_flags():
    raw = MagicMock(id=7, text="hi", outgoing=True)
    raw.chat = MagicMock(id=1, title=None, type="private")
    raw.from_user = MagicMock(id=1, username="me", first_name=None, last_name=None)
    raw.from_user.is_self = True
    raw.from_user.is_bot = False

    serialized = serialize_message_for_worker(raw)
    assert serialized["outgoing"] is True
    assert serialized["from_user"]["is_self"] is True

    proxy = ProxyMessage(serialized)
    assert proxy.outgoing is True
    assert proxy.from_user.is_self is True
    assert proxy.from_user.is_bot is False

    assert ParseMode("disabled") is ParseMode.DISABLED


def build_photo_ctx(*, rpc, caption=None):
    message = ProxyMessage(
        {
            "id": 10,
            "text": None,
            "caption": caption,
            "photo": {"file_id": "photo-id", "width": 100, "height": 80},
            "chat": {"id": 1001, "title": None, "type": "private"},
            "from_user": {"id": 1001, "username": "u"},
            "outgoing": False,
        },
        rpc=rpc,
    )
    ctx = MagicMock()
    ctx.message = message
    ctx.chat_id = 1001
    ctx.params = dict(PARAMS)
    ctx.log = MagicMock()
    ctx.send_message = AsyncMock()
    return ctx


@pytest.mark.asyncio
async def test_forwards_photo_only_with_base64_payload():
    handler = load_handler()
    encoded = base64.b64encode(b"jpeg-bytes").decode("ascii")
    rpc = AsyncMock(
        return_value={"mimeType": "image/jpeg", "base64": encoded, "size": 10}
    )
    ctx = build_photo_ctx(rpc=rpc)
    client = MagicMock()
    client.post = AsyncMock(
        return_value=http_response({"data": {"replies": ["看到了"]}})
    )

    with (
        patch("httpx.AsyncClient") as factory,
        patch.dict(handler.__globals__, sleep=AsyncMock()),
    ):
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is True

    payload = client.post.await_args.kwargs["json"]
    assert payload["text"] == ""
    assert payload["image"]["mimeType"] == "image/jpeg"
    assert payload["image"]["base64"] == encoded
    assert payload["image"]["width"] == 100
    rpc.assert_awaited_once_with("download_media", message_id=10)
    ctx.send_message.assert_awaited_once_with("看到了", parse_mode="disabled")


@pytest.mark.asyncio
async def test_photo_caption_is_sent_as_text_with_image():
    handler = load_handler()
    rpc = AsyncMock(
        return_value={"mimeType": "image/jpeg", "base64": "aW1n", "size": 3}
    )
    ctx = build_photo_ctx(rpc=rpc, caption="看看这个")
    client = MagicMock()
    client.post = AsyncMock(return_value=http_response({"data": {"replies": []}}))

    with patch("httpx.AsyncClient") as factory:
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is True

    payload = client.post.await_args.kwargs["json"]
    assert payload["text"] == "看看这个"
    assert "image" in payload


@pytest.mark.asyncio
async def test_photo_download_failure_without_text_skips_request():
    handler = load_handler()
    rpc = AsyncMock(side_effect=RuntimeError("PLUGIN_MEDIA_TOO_LARGE"))
    ctx = build_photo_ctx(rpc=rpc)

    with patch("httpx.AsyncClient") as factory:
        assert await handler(ctx) is False
    factory.assert_not_called()
    ctx.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_empty_success_is_intentional_silence():
    handler = load_handler()
    ctx = build_ctx()
    client = MagicMock()
    client.post = AsyncMock(return_value=http_response({"data": {"replies": []}}))
    delay = AsyncMock()
    with (
        patch("httpx.AsyncClient") as factory,
        patch.dict(handler.__globals__, sleep=delay),
    ):
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is True
    ctx.send_message.assert_not_awaited()
    delay.assert_not_awaited()


@pytest.mark.asyncio
async def test_real_worker_bridge_round_trip():
    async def respond(reader, writer):
        headers = await reader.readuntil(b"\r\n\r\n")
        length = next(
            int(line.split(b":", 1)[1])
            for line in headers.split(b"\r\n")
            if line.lower().startswith(b"content-length:")
        )
        payload = json.loads(await reader.readexactly(length))
        body = json.dumps({"data": {"replies": [payload["text"] + " OK"]}}).encode()
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
            + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            + body
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(respond, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    raw = SimpleNamespace(
        id=10,
        text="你好",
        chat=SimpleNamespace(id=123, type="private"),
        from_user=SimpleNamespace(id=123, is_self=False, is_bot=False),
        outgoing=False,
    )
    app = SimpleNamespace(send_message=AsyncMock(return_value=None))
    ctx = PluginContext(
        app=app,
        chat_id=123,
        message=raw,
        params={"baseUrl": f"http://127.0.0.1:{port}", "machineCode": "testing"},
    )
    try:
        PluginRegistry.load_plugins_from_dir(PLUGIN_FILE.parent.parent)
        host = PluginProcessHost("emotional_partner", ctx=ctx, timeout=15.0)
        assert await host.execute() is True
        app.send_message.assert_awaited_once_with(
            123, "你好 OK", parse_mode=ParseMode.DISABLED
        )
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_real_worker_bridge_forwards_large_photo_bytes():
    """图片走 download_media RPC，且 base64 超过默认 64KB IPC 行限制仍可送达。"""
    captured = {}
    image_bytes = b"\xff\xd8" + b"x" * 200_000

    async def respond(reader, writer):
        headers = await reader.readuntil(b"\r\n\r\n")
        length = next(
            int(line.split(b":", 1)[1])
            for line in headers.split(b"\r\n")
            if line.lower().startswith(b"content-length:")
        )
        payload = json.loads(await reader.readexactly(length))
        captured.update(payload)
        body = json.dumps({"data": {"replies": []}}).encode()
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
            + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            + body
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(respond, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    raw = SimpleNamespace(
        id=10,
        text=None,
        caption=None,
        chat=SimpleNamespace(id=123, type="private"),
        from_user=SimpleNamespace(id=123, is_self=False, is_bot=False),
        outgoing=False,
        photo=SimpleNamespace(
            file_id="photo-file-id",
            file_unique_id="unique-id",
            width=1280,
            height=720,
            file_size=len(image_bytes),
        ),
    )
    app = SimpleNamespace(
        send_message=AsyncMock(return_value=None),
        download_media=AsyncMock(return_value=BytesIO(image_bytes)),
    )
    ctx = PluginContext(
        app=app,
        chat_id=123,
        message=raw,
        params={"baseUrl": f"http://127.0.0.1:{port}", "machineCode": "testing"},
    )
    try:
        PluginRegistry.load_plugins_from_dir(PLUGIN_FILE.parent.parent)
        host = PluginProcessHost("emotional_partner", ctx=ctx, timeout=15.0)
        assert await host.execute() is True
    finally:
        server.close()
        await server.wait_closed()

    assert captured["text"] == ""
    assert base64.b64decode(captured["image"]["base64"]) == image_bytes
    assert captured["image"]["width"] == 1280
    app.download_media.assert_awaited_once_with("photo-file-id", in_memory=True)


@pytest.mark.asyncio
async def test_group_scope_requires_whitelist_and_sends_sender_metadata():
    handler = load_handler()
    message = ProxyMessage(
        {
            "id": 21,
            "text": "MOQ 能降到 300 支吗",
            "chat": {
                "id": -100123,
                "title": "批发群",
                "type": "supergroup",
                "members_count": 356,
            },
            "from_user": {
                "id": 200300,
                "username": "lan_nguyen",
                "first_name": "阮氏",
                "last_name": "兰",
                "is_bot": False,
            },
            "outgoing": False,
            "mentions_self": True,
            "partner_message_ids": [20, 21],
        }
    )
    ctx = MagicMock()
    ctx.message = message
    ctx.chat_id = -100123
    ctx.params = {
        **PARAMS,
        "chatScope": "private+group",
        "groupWhitelist": "@sea_beauty,-100123",
        "groupTriggers": "mention,keyword",
    }
    ctx.log = MagicMock()
    ctx.send_message = AsyncMock()
    ctx.identity = SimpleNamespace(account_id="ops_luna", task_id="ai-private-listen")
    client = MagicMock()
    client.post = AsyncMock(return_value=http_response({"data": {"replies": ["可以"]}}))

    with (
        patch("httpx.AsyncClient") as factory,
        patch.dict(handler.__globals__, sleep=AsyncMock()),
    ):
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is True

    payload = client.post.await_args.kwargs["json"]
    assert payload["accountKey"] == "ops_luna"
    assert payload["taskName"] == "ai-private-listen"
    assert payload["chatType"] == "group"
    assert payload["messageIds"] == ["20", "21"]
    assert payload["trigger"] == "mention"
    assert payload["sender"]["id"] == "200300"
    assert payload["sender"]["username"] == "lan_nguyen"
    assert payload["sender"]["isBot"] is False
    assert payload["memberCount"] == 356
    assert payload["mentionsSelf"] is True

    ctx.params = {**PARAMS, "chatScope": "private"}
    ctx.params["groupWhitelist"] = "-100123"
    assert await handler(ctx) is False
    assert client.post.await_count == 1


@pytest.mark.asyncio
async def test_plugin_idempotency_storage_skips_duplicate_restart():
    handler = load_handler()
    store = {}

    class Storage:
        async def get(self, key, default=None):
            return store.get(key, default)

        async def set(self, key, value, ttl=None):
            store[key] = value

        async def delete(self, key):
            store.pop(key, None)

    ctx = build_ctx()
    ctx.storage_for = lambda scope: Storage()
    ctx.identity = SimpleNamespace(account_id="acc", task_id="task")
    client = MagicMock()
    client.post = AsyncMock(return_value=http_response({"data": {"replies": ["你好"]}}))

    with (
        patch("httpx.AsyncClient") as factory,
        patch.dict(handler.__globals__, sleep=AsyncMock()),
    ):
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is True
        assert await handler(ctx) is True

    assert client.post.await_count == 1
    ctx.send_message.assert_awaited_once_with("你好", parse_mode="disabled")


@pytest.mark.asyncio
async def test_plugin_partial_send_failure_resumes_without_duplicate_chunks():
    handler = load_handler()
    store = {}

    class Storage:
        async def get(self, key, default=None):
            return store.get(key, default)

        async def set(self, key, value, ttl=None):
            store[key] = value

        async def delete(self, key):
            store.pop(key, None)

    ctx = build_ctx()
    ctx.storage_for = lambda scope: Storage()
    ctx.identity = SimpleNamespace(account_id="acc", task_id="task")
    client = MagicMock()
    client.post = AsyncMock(
        return_value=http_response({"data": {"replies": ["a" * 2500]}})
    )
    calls = 0
    succeeded: list[str] = []

    async def send_text(text, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("send failed")
        succeeded.append(f"{text[:1]}{len(text)}")

    ctx.send_message.side_effect = send_text
    with (
        patch("httpx.AsyncClient") as factory,
        patch.dict(handler.__globals__, sleep=AsyncMock()),
    ):
        factory.return_value.__aenter__.return_value = client
        assert await handler(ctx) is False
        assert await handler(ctx) is True

    assert (
        client.post.await_count == 2
    )  # 后端幂等请求仍会命中缓存，但插件按已发送段续发
    # 第一段成功、第二段失败；重试只补发失败的第二段，不重复第一段。
    assert succeeded == ["a2000", "a500"]
    assert [
        call.args[0][:1] + str(len(call.args[0]))
        for call in ctx.send_message.await_args_list
    ] == [
        "a2000",
        "a500",
        "a500",
    ]
