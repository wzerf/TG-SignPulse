from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from backend.api.routes import communications as routes
from backend.core.auth import get_current_user
from backend.services import communications as service


def test_chat_routes_require_auth_and_enabled_setting(monkeypatch):
    settings = {"chat_center_enabled": False}
    monkeypatch.setattr(
        routes,
        "get_config_service",
        lambda: SimpleNamespace(get_global_settings=lambda: settings),
    )
    dialogs = AsyncMock(return_value={"items": [], "has_more": False})
    monkeypatch.setattr(service, "dialogs", dialogs)
    app = FastAPI()
    app.include_router(routes.router, prefix="/api")
    with TestClient(app) as client:
        path = "/api/communications/alpha/dialogs"
        assert client.get(path).status_code == 401
        app.dependency_overrides[get_current_user] = lambda: object()
        assert client.get(path).status_code == 403
        dialogs.assert_not_awaited()
        settings["chat_center_enabled"] = True
        response = client.get(path, params={"kind": "groups", "limit": 10})
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        dialogs.assert_awaited_once_with("alpha", "", 0, 10, False, "groups", False)
        assert client.get(path, params={"limit": 101}).status_code == 422


def test_messages_route_passes_force(monkeypatch):
    monkeypatch.setattr(
        routes,
        "get_config_service",
        lambda: SimpleNamespace(
            get_global_settings=lambda: {"chat_center_enabled": True}
        ),
    )
    messages = AsyncMock(return_value={"items": [], "has_more": False})
    monkeypatch.setattr(service, "messages", messages)
    app = FastAPI()
    app.include_router(routes.router, prefix="/api")
    app.dependency_overrides[get_current_user] = lambda: object()
    with TestClient(app) as client:
        response = client.get(
            "/api/communications/alpha/messages",
            params={"chat_id": "123", "force": True},
        )
        assert response.status_code == 200
        messages.assert_awaited_once_with("alpha", "123", 0, 50, True)


@pytest.mark.asyncio
async def test_duplicated_auth_key_marks_account_invalid_without_deleting(monkeypatch):
    class Duplicate(Exception):
        ID = "AUTH_KEY_DUPLICATED"

    class Client:
        async def __aenter__(self):
            raise Duplicate("AUTH_KEY_DUPLICATED")

        async def __aexit__(self, *_args):
            pass

    service_stub = SimpleNamespace(
        verify_account_proxy=AsyncMock(),
        _build_account_client=lambda account, no_updates: (Client(), None),
    )
    status = Mock()
    monkeypatch.setattr(service, "get_account_status", lambda account: {})
    monkeypatch.setattr(service, "set_account_status", status)
    monkeypatch.setattr(service, "get_account_lock", lambda account: AsyncMock())
    monkeypatch.setattr(service, "get_global_semaphore", lambda: AsyncMock())
    with pytest.raises(HTTPException) as exc:
        async with service._client_for_account(service_stub, "alpha"):
            pass
    assert exc.value.status_code == 409
    assert exc.value.detail == "AUTH_KEY_DUPLICATED"
    status.assert_called_once()
    assert status.call_args.kwargs["needs_relogin"] is True


def test_stored_revoked_session_short_circuits_chat_requests(monkeypatch):
    monkeypatch.setattr(
        service,
        "get_account_status",
        lambda account: {"needs_relogin": True, "code": "AUTH_KEY_DUPLICATED"},
    )
    with pytest.raises(HTTPException) as exc:
        service._require_valid_session("alpha")
    assert exc.value.status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind,expected",
    [
        ("all", "group"),
        ("groups", "supergroup"),
        ("private", "bot"),
        ("channels", "channel"),
    ],
)
async def test_dialog_filter_paginates_matching_types(monkeypatch, kind, expected):
    async def get_dialogs(**kwargs):
        assert kwargs == {"from_archive": True}
        for index, chat_type in enumerate(
            [
                "private",
                "group",
                "supergroup",
                "forum",
                "bot",
                "direct",
                "channel",
                "channel",
                "channel",
            ]
        ):
            yield SimpleNamespace(
                chat=SimpleNamespace(
                    id=-1000000000000 - index, title="Example", type=chat_type
                ),
                unread_messages_count=2,
            )

    @asynccontextmanager
    async def account_client(account):
        assert account == "alpha"
        yield SimpleNamespace(get_dialogs=get_dialogs)

    monkeypatch.setattr(service, "account_client", account_client)
    monkeypatch.setattr(service, "checked_account", lambda account: (None, account))
    monkeypatch.setattr(service, "_require_valid_session", lambda account: None)
    monkeypatch.setattr(service, "_account_identity", lambda account: ("alpha", "1"))
    service._dialog_snapshots.clear()
    page = await service.dialogs("alpha", "example", 1, 1, True, kind)
    assert page["has_more"] is True
    assert page["next_offset"] == 2
    assert page["items"][0]["type"] == expected
    assert page["items"][0]["archived"] is True


@pytest.mark.asyncio
async def test_dialog_pages_reuse_snapshot_and_force_refresh_rescans(monkeypatch):
    calls = 0

    async def get_dialogs(**kwargs):
        for index in range(120):
            yield SimpleNamespace(
                chat=SimpleNamespace(
                    id=-1000000000000 - index,
                    title=f"Chat {index}",
                    type="group",
                    photo=None,
                ),
                unread_messages_count=0,
            )

    @asynccontextmanager
    async def account_client(account):
        nonlocal calls
        calls += 1
        yield SimpleNamespace(get_dialogs=get_dialogs)

    monkeypatch.setattr(service, "account_client", account_client)
    monkeypatch.setattr(service, "checked_account", lambda account: (None, account))
    monkeypatch.setattr(service, "_require_valid_session", lambda account: None)
    monkeypatch.setattr(
        service, "_account_identity", lambda account: ("cache-test", "1")
    )
    service._dialog_snapshots.clear()

    first = await service.dialogs("cache-test", "", 0, 50, False, "all")
    second = await service.dialogs("cache-test", "", 0, 50, False, "all")
    filtered = await service.dialogs("cache-test", "", 0, 50, False, "groups")
    assert calls == 1
    assert len(first["items"]) == len(second["items"]) == len(filtered["items"]) == 50
    assert first["has_more"] is True

    await service.dialogs("cache-test", "", 0, 50, False, "all", True)
    assert calls == 2


@pytest.mark.asyncio
async def test_avatar_uses_dialog_photo_hint_without_get_chat(monkeypatch):
    async def stream_media(photo_id):
        assert photo_id == "photo-id"
        yield b"jpeg"

    client = SimpleNamespace(
        stream_media=stream_media,
        get_chat=AsyncMock(side_effect=AssertionError("unexpected get_chat")),
    )

    @asynccontextmanager
    async def account_client(account):
        yield client

    monkeypatch.setattr(service, "account_client", account_client)
    monkeypatch.setattr(service, "_account_identity", lambda account: ("avatar", "1"))
    service._dialog_photos.clear()
    service._dialog_photos.set(service._photo_key("avatar", "123"), "photo-id")
    assert await service.download_chat_avatar("avatar", "123") == b"jpeg"


def _fake_messages(count: int, chat_id: int = 123):
    return [
        SimpleNamespace(
            id=index,
            chat=SimpleNamespace(id=chat_id),
            from_user=None,
            sender_chat=None,
            text=f"message {index}",
            caption=None,
            date=None,
            outgoing=False,
            media=None,
            reply_to_message_id=None,
            empty=False,
        )
        for index in range(count, 0, -1)
    ]


@pytest.mark.asyncio
async def test_message_page_uses_one_history_rpc_and_avoids_extra_probe(monkeypatch):
    from pyrogram.methods.messages import get_chat_history as history_module

    calls = []

    async def get_chunk(client, chat_id, **kwargs):
        calls.append(kwargs)
        return _fake_messages(51)

    @asynccontextmanager
    async def account_client(account):
        yield SimpleNamespace(in_memory=False)

    monkeypatch.setattr(history_module, "get_chunk", get_chunk)
    monkeypatch.setattr(service, "account_client", account_client)
    page = await service._fetch_message_page("alpha", "123", 0, 50)
    assert calls == [{"offset_id": 0, "limit": 51}]
    assert page["has_more"] is True
    assert page["next_before_id"] == 2
    assert len(page["items"]) == 50


@pytest.mark.asyncio
async def test_message_pages_are_cached_and_force_refresh_bypasses(monkeypatch):
    from pyrogram.methods.messages import get_chat_history as history_module

    calls = 0

    async def get_chunk(client, chat_id, **kwargs):
        return _fake_messages(51)

    @asynccontextmanager
    async def account_client(account):
        nonlocal calls
        calls += 1
        yield SimpleNamespace(in_memory=False)

    monkeypatch.setattr(history_module, "get_chunk", get_chunk)
    monkeypatch.setattr(service, "account_client", account_client)
    monkeypatch.setattr(service, "checked_account", lambda account: (None, account))
    monkeypatch.setattr(service, "_require_valid_session", lambda account: None)
    monkeypatch.setattr(service, "get_account_storage_id", lambda account: "messages")
    service._message_pages.clear()

    first = await service.messages("alpha", "123", 0, 50)
    second = await service.messages("alpha", "123", 0, 50)
    assert calls == 1
    assert first == second
    await service.messages("alpha", "123", 0, 50, True)
    assert calls == 2


@pytest.mark.asyncio
async def test_string_session_recovers_peer_from_account_dialogs():
    async def get_dialogs():
        yield SimpleNamespace(chat=SimpleNamespace(id=-1001234567890))

    client = SimpleNamespace(
        in_memory=True,
        storage=SimpleNamespace(get_peer_by_id=AsyncMock(side_effect=KeyError)),
        get_dialogs=get_dialogs,
    )
    assert await service.resolve_chat(client, "-1001234567890") == -1001234567890


@pytest.mark.asyncio
async def test_upload_limit_closes_file_without_sending(monkeypatch):
    @asynccontextmanager
    async def admit(account):
        yield object()

    monkeypatch.setattr(service, "media_upload_admission", admit)
    monkeypatch.setattr(service, "MAX_MEDIA_BYTES", 4)
    send = AsyncMock()
    monkeypatch.setattr(service, "send_media_with_client", send)
    file = SimpleNamespace(read=AsyncMock(return_value=b"12345"), close=AsyncMock())
    with pytest.raises(HTTPException) as exc:
        await routes.upload("alpha", "12345", file, "", None)
    assert exc.value.status_code == 413
    file.read.assert_awaited_once_with(5)
    file.close.assert_awaited_once()
    send.assert_not_awaited()


def test_message_data_and_dialog_data_include_ai_classification_fields():
    me = SimpleNamespace(id=42, username="luna_ops")
    entities = [
        SimpleNamespace(
            type=SimpleNamespace(value="mention"),
            offset=0,
            length=9,
            user=None,
        ),
        SimpleNamespace(
            type=SimpleNamespace(value="text_mention"),
            offset=11,
            length=5,
            user=SimpleNamespace(id=42, username="luna_ops"),
        ),
    ]
    message = SimpleNamespace(
        id=777,
        chat=SimpleNamespace(
            id=-100123,
            type=SimpleNamespace(value="supergroup"),
            title="东南亚美妆群",
            members_count=356,
        ),
        from_user=SimpleNamespace(
            id=100200300,
            username="lan_nguyen",
            first_name="阮氏",
            last_name="兰",
            is_bot=False,
        ),
        sender_chat=None,
        text="@luna_ops 你好 MOQ 300 https://example.com",
        caption=None,
        date=None,
        edit_date=None,
        outgoing=False,
        media=None,
        entities=entities,
        reply_to_message_id=776,
        service=None,
        forward_from=None,
        forward_from_chat=None,
        forward_sender_name=None,
        forward_origin=None,
        _client=SimpleNamespace(me=me),
    )
    data = service.message_data(message)
    assert data["sender_id"] == "100200300"
    assert data["sender_username"] == "lan_nguyen"
    assert data["sender_is_bot"] is False
    assert data["chat_type"] == "supergroup"
    assert data["chat_title"] == "东南亚美妆群"
    assert data["chat_member_count"] == 356
    assert data["mentions_self"] is True
    assert data["mentions_usernames"] == ["luna_ops"]
    assert data["has_link"] is True
    assert data["is_service"] is False
    assert data["is_forward"] is False

    dialog = SimpleNamespace(
        chat=SimpleNamespace(
            id=-100123,
            title="东南亚美妆群",
            username="sea_beauty",
            type=SimpleNamespace(value="supergroup"),
            members_count=356,
            is_forum=False,
            photo=None,
            first_name=None,
            last_name=None,
        ),
        unread_messages_count=3,
        top_message=None,
    )
    dialog_info = service.dialog_data(dialog, False)
    assert dialog_info["type"] == "supergroup"
    assert dialog_info["member_count"] == 356
    assert dialog_info["is_forum"] is False


@pytest.mark.asyncio
async def test_after_id_incremental_pagination_covers_250_messages_without_gaps(
    monkeypatch,
):
    from pyrogram.methods.messages import get_chat_history as history_module

    all_messages = []
    for item in _fake_messages(250):
        item.id = item.id + 1000
        all_messages.append(item)

    async def get_chunk(client, chat_id, offset_id=0, limit=100):
        pool = [item for item in all_messages if offset_id == 0 or item.id < offset_id]
        pool.sort(key=lambda item: item.id, reverse=True)
        return pool[:limit]

    @asynccontextmanager
    async def account_client(account):
        yield SimpleNamespace(in_memory=False)

    monkeypatch.setattr(history_module, "get_chunk", get_chunk)
    monkeypatch.setattr(service, "account_client", account_client)
    monkeypatch.setattr(service, "checked_account", lambda account: (None, account))
    monkeypatch.setattr(service, "_require_valid_session", lambda account: None)
    monkeypatch.setattr(service, "get_account_storage_id", lambda account: "after-id")
    service._message_pages.clear()

    collected: list[int] = []
    after_id = 1000
    for _ in range(5):
        page = await service.messages("alpha", "123", 0, 100, after_id=after_id)
        collected.extend(item["id"] for item in page["items"])
        if not page["has_more"]:
            break
        after_id = page["next_after_id"]
    assert len(collected) == 250
    assert sorted(collected) == list(range(1001, 1251))
    assert len(set(collected)) == 250


@pytest.mark.asyncio
async def test_send_message_idempotency_key_reuses_previous_result(monkeypatch):
    sent = SimpleNamespace(
        id=991,
        chat=SimpleNamespace(id=123),
        from_user=None,
        sender_chat=None,
        text="hello",
        caption=None,
        date=None,
        outgoing=True,
        media=None,
        reply_to_message_id=None,
        service=None,
    )

    class Client:
        send_message = AsyncMock(return_value=sent)

    @asynccontextmanager
    async def account_client(account):
        yield Client()

    monkeypatch.setattr(service, "account_client", account_client)
    service._send_idempotency.clear()

    first = await service.send_message(
        "alpha", "123", "hello", idempotency_key="idem-1"
    )
    second = await service.send_message(
        "alpha", "123", "hello", idempotency_key="idem-1"
    )
    third = await service.send_message(
        "alpha", "123", "hello", idempotency_key="idem-2"
    )
    assert first == second == third
    assert Client.send_message.await_count == 2


@pytest.mark.asyncio
async def test_floodwait_returns_structured_retry_after(monkeypatch):
    from pyrogram.errors import FloodWait

    class FloodClient:
        async def __aenter__(self):
            raise FloodWait(7)

        async def __aexit__(self, *_args):
            pass

    service_stub = SimpleNamespace(
        verify_account_proxy=AsyncMock(),
        _build_account_client=lambda account, no_updates: (FloodClient(), None),
    )
    monkeypatch.setattr(service, "get_account_status", lambda account: {})
    monkeypatch.setattr(service, "get_account_lock", lambda account: AsyncMock())
    monkeypatch.setattr(service, "get_global_semaphore", lambda: AsyncMock())
    with pytest.raises(HTTPException) as exc:
        async with service._client_for_account(service_stub, "alpha"):
            pass
    assert exc.value.status_code == 429
    assert exc.value.headers["Retry-After"] == "7"
    assert exc.value.detail["code"] == "FLOOD_WAIT"
    assert exc.value.detail["retry_after"] == 7
