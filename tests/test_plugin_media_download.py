import base64
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tg_signer.core import plugin_host
from tg_signer.core.plugin_host import PluginProcessHost, plugin_media_max_bytes
from tg_signer.core.plugins import PluginContext


def build_host(*, photo_size=None, payload=b"\xff\xd8jpeg"):
    raw = SimpleNamespace(
        id=1,
        text=None,
        caption=None,
        outgoing=False,
        chat=SimpleNamespace(id=10, type="private"),
        from_user=SimpleNamespace(id=10, is_self=False, is_bot=False),
        photo=SimpleNamespace(
            file_id="photo-file-id",
            file_unique_id="unique-id",
            width=10,
            height=10,
            file_size=photo_size,
        ),
    )
    app = SimpleNamespace(
        download_media=AsyncMock(return_value=BytesIO(payload)),
    )
    ctx = PluginContext(app=app, chat_id=10, message=raw)
    return PluginProcessHost("emotional_partner", ctx=ctx, timeout=5.0), app


@pytest.mark.asyncio
async def test_host_downloads_trigger_photo_as_base64():
    host, app = build_host()
    result = await host._download_trigger_photo(1)

    assert base64.b64decode(result["base64"]) == b"\xff\xd8jpeg"
    assert result["mimeType"] == "image/jpeg"
    assert result["size"] == 6
    app.download_media.assert_awaited_once_with("photo-file-id", in_memory=True)


@pytest.mark.asyncio
async def test_host_rejects_oversized_photo_before_download(monkeypatch):
    monkeypatch.setenv("PLUGIN_MEDIA_MAX_BYTES", "2")
    host, app = build_host(photo_size=100)

    with pytest.raises(ValueError, match="PLUGIN_MEDIA_TOO_LARGE"):
        await host._download_trigger_photo(1)
    app.download_media.assert_not_awaited()


@pytest.mark.asyncio
async def test_host_rejects_downloaded_payload_over_limit(monkeypatch):
    monkeypatch.setenv("PLUGIN_MEDIA_MAX_BYTES", "2")
    host, _ = build_host(payload=b"too-large")

    with pytest.raises(ValueError, match="PLUGIN_MEDIA_TOO_LARGE"):
        await host._download_trigger_photo(1)


@pytest.mark.asyncio
async def test_host_rejects_non_trigger_message_id():
    host, app = build_host()
    with pytest.raises(PermissionError):
        await host._download_trigger_photo(2)
    app.download_media.assert_not_awaited()


def test_media_max_bytes_env_parsing(monkeypatch):
    monkeypatch.delenv("PLUGIN_MEDIA_MAX_BYTES", raising=False)
    assert plugin_media_max_bytes() == plugin_host.PLUGIN_MEDIA_MAX_BYTES_DEFAULT

    monkeypatch.setenv("PLUGIN_MEDIA_MAX_BYTES", "0")
    assert plugin_media_max_bytes() == 0

    monkeypatch.setenv("PLUGIN_MEDIA_MAX_BYTES", "not-a-number")
    assert plugin_media_max_bytes() == plugin_host.PLUGIN_MEDIA_MAX_BYTES_DEFAULT

    monkeypatch.setenv("PLUGIN_MEDIA_MAX_BYTES", str(10**12))
    assert plugin_media_max_bytes() == plugin_host.PLUGIN_MEDIA_MAX_BYTES_CEILING


def test_download_media_rpc_requires_message_read(monkeypatch):
    host, _ = build_host()
    monkeypatch.setattr(
        plugin_host.PluginRegistry,
        "get",
        lambda name: SimpleNamespace(
            source_path=None,
            context_version=2,
            permissions=["message_write"],
            mode="reactive",
        ),
    )

    with pytest.raises(PermissionError):
        host._check_rpc_grant("download_media", {})
