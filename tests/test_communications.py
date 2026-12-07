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
        dialogs.assert_awaited_once_with("alpha", "", 0, 10, False, "groups")
        assert client.get(path, params={"limit": 101}).status_code == 422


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
    page = await service.dialogs("alpha", "example", 1, 1, True, kind)
    assert page["has_more"] is True
    assert page["next_offset"] == 2
    assert page["items"][0]["type"] == expected
    assert page["items"][0]["archived"] is True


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
