import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from pyrogram.enums import ChatType
from pyrogram.types import Chat, Message, User

from backend.services.keyword_monitor import runtime
from backend.services.keyword_monitor.continue_actions import (
    execute_custom_plugin_continue_action,
)
from backend.services.keyword_monitor.rules import KeywordMonitorRule
from tg_signer.core.plugin_runtime import PluginResult


def rule(account="acc", chat_id=1001, plugin="emotional_partner"):
    return KeywordMonitorRule(
        account_name=account,
        task_name="partner",
        chat_id=chat_id,
        chat_name="private",
        message_thread_id=None,
        sender_filter=None,
        action={
            "match_mode": "any",
            "push_channel": "continue",
            "continue_actions": [{"action": 99, "plugin_name": plugin}],
        },
    )


def message(id, text, chat_id=1001, **kwargs):
    return Message(
        id=id,
        text=text,
        chat=Chat(id=chat_id, type=ChatType.PRIVATE),
        from_user=User(id=chat_id, first_name="user"),
        **kwargs,
    )


def photo_message(id, text=None, chat_id=1001):
    photo = SimpleNamespace(
        file_id=f"photo-{id}",
        file_unique_id=f"unique-{id}",
        width=100,
        height=80,
        file_size=1024,
    )
    return message(id, text, chat_id=chat_id, photo=photo)


@pytest.fixture
def service(monkeypatch, tmp_path):
    monkeypatch.setattr(runtime, "_PARTNER_QUIET_SECONDS", 0.02)
    monkeypatch.setattr(runtime, "_PARTNER_MAX_WAIT_SECONDS", 0.10)
    monkeypatch.setattr(
        runtime, "settings", SimpleNamespace(resolve_workdir=lambda: tmp_path)
    )
    monkeypatch.setattr(
        "backend.services.config.get_config_service",
        lambda: SimpleNamespace(get_global_settings=lambda: {}),
    )
    monkeypatch.setattr(
        "backend.services.keyword_monitor.hits.record_keyword_hit", MagicMock()
    )
    svc = runtime.KeywordMonitorService()
    svc._rules = [rule()]
    svc._execute_continue_actions = AsyncMock()
    return svc


async def drain(service):
    await asyncio.wait_for(
        asyncio.gather(*(b.task for b in service._partner_batches.values())),
        timeout=2,
    )


@pytest.mark.asyncio
async def test_consecutive_messages_are_one_turn_in_message_id_order(service):
    client = MagicMock()
    first = message(10, "刷什么呢")
    second = message(11, "抖音吗")
    # Telegram dispatcher 可能乱序投递；重复消息也不能进入合并正文。
    await service._on_message("acc", client, second)
    await service._on_message("acc", client, first)
    await service._on_message("acc", client, second)
    service._execute_continue_actions.assert_not_awaited()
    await drain(service)

    service._execute_continue_actions.assert_awaited_once()
    args = service._execute_continue_actions.await_args.kwargs
    assert args["message"].id == 11
    assert args["message"].text == "刷什么呢\n抖音吗"
    assert args["variables"]["text"] == "刷什么呢\n抖音吗"
    assert second.text == "抖音吗"
    assert not service._partner_batches


@pytest.mark.asyncio
async def test_isolates_accounts_and_chats_and_ignores_outgoing(service):
    service._rules = [rule(), rule(chat_id=1002), rule(account="other")]
    client = MagicMock()
    await service._on_message("acc", client, message(10, "a"))
    await service._on_message("acc", client, message(11, "b", chat_id=1002))
    await service._on_message("other", client, message(10, "c"))
    await service._on_message("acc", client, message(12, "own", outgoing=True))
    await drain(service)

    assert {
        (
            call.kwargs["account_name"],
            call.kwargs["message"].chat.id,
            call.kwargs["message"].text,
        )
        for call in service._execute_continue_actions.await_args_list
    } == {("acc", 1001, "a"), ("acc", 1002, "b"), ("other", 1001, "c")}


@pytest.mark.asyncio
async def test_messages_during_reply_wait_for_next_turn(service):
    started = asyncio.Event()
    finish = asyncio.Event()

    async def execute(**kwargs):
        if kwargs["message"].id == 10:
            started.set()
            await finish.wait()

    service._execute_continue_actions.side_effect = execute
    client = MagicMock()
    await service._on_message("acc", client, message(10, "第一轮"))
    await asyncio.wait_for(started.wait(), timeout=2)
    await service._on_message("acc", client, message(11, "还有"))
    await service._on_message("acc", client, message(12, "这个呢"))
    assert service._execute_continue_actions.await_count == 1
    finish.set()
    await drain(service)
    assert [
        call.kwargs["message"].text
        for call in service._execute_continue_actions.await_args_list
    ] == ["第一轮", "还有\n这个呢"]


@pytest.mark.asyncio
async def test_stop_cancels_pending_turn(service):
    await service._on_message("acc", MagicMock(), message(10, "pending"))
    assert service._partner_batches
    await service.stop()
    assert not service._partner_batches
    service._execute_continue_actions.assert_not_awaited()


@pytest.mark.asyncio
async def test_other_plugins_still_execute_immediately(service):
    service._rules = [rule(plugin="regex_reply")]
    await service._on_message("acc", MagicMock(), message(10, "hello"))
    service._execute_continue_actions.assert_awaited_once()
    assert not service._partner_batches


@pytest.mark.asyncio
async def test_photo_only_message_reaches_partner_plugin(service):
    await service._on_message("acc", MagicMock(), photo_message(10))
    await drain(service)

    service._execute_continue_actions.assert_awaited_once()
    handled = service._execute_continue_actions.await_args.kwargs["message"]
    assert handled.photo is not None
    assert handled.photo.file_id == "photo-10"
    assert not (handled.text or "").strip()


@pytest.mark.asyncio
async def test_listener_filter_accepts_photo_only_for_partner_any_mode():
    photo = photo_message(10)
    assert await runtime._listener_message_filter([rule()])(None, photo)
    assert not await runtime._listener_message_filter([rule(plugin="regex_reply")])(
        None, photo
    )
    keyword_rule = rule()
    keyword_rule.action["match_mode"] = "contains"
    assert not await runtime._listener_message_filter([keyword_rule])(None, photo)


@pytest.mark.asyncio
async def test_merged_turn_with_photo_keeps_image_base(service):
    await service._on_message("acc", MagicMock(), message(10, "看这个"))
    await service._on_message("acc", MagicMock(), photo_message(11))
    await drain(service)

    handled = service._execute_continue_actions.await_args.kwargs["message"]
    assert handled.photo is not None
    assert handled.id == 11
    assert handled.text == "看这个"


@pytest.mark.asyncio
async def test_consecutive_photos_each_reach_plugin(service):
    client = MagicMock()
    await service._on_message("acc", client, photo_message(10))
    await service._on_message("acc", client, message(11, "第一张"))
    await service._on_message("acc", client, photo_message(12))
    await drain(service)

    assert [
        (call.kwargs["message"].id, call.kwargs["message"].text)
        for call in service._execute_continue_actions.await_args_list
    ] == [(10, "第一张"), (12, None)]


@pytest.mark.asyncio
async def test_photo_only_skipped_for_non_partner_plugin(service):
    service._rules = [rule(plugin="regex_reply")]
    await service._on_message("acc", MagicMock(), photo_message(10))

    service._execute_continue_actions.assert_not_awaited()
    assert not service._partner_batches


@pytest.mark.asyncio
async def test_partner_task_logs_distinguish_picture_forward_and_silence(
    service, monkeypatch
):
    from tg_signer.core.plugins import PluginRegistry

    monkeypatch.setattr(
        PluginRegistry, "get", lambda name: SimpleNamespace(enabled=True)
    )
    monkeypatch.setattr(PluginRegistry, "is_enabled", lambda name: True)
    execute = AsyncMock(
        return_value=PluginResult(
            return_value=True,
            logs=[
                "[INFO] TG 图片下载完成，正在转发至情感陪伴后端。",
                "[INFO] TG 后端本轮无需回复（主动沉默、黑名单或重复消息）。",
            ],
        )
    )
    monkeypatch.setattr(
        "tg_signer.core.plugin_runtime.get_plugin_runtime",
        lambda: SimpleNamespace(execute=execute),
    )
    service._append_rule_log = MagicMock()
    current_rule = rule()
    assert await execute_custom_plugin_continue_action(
        service,
        MagicMock(),
        1001,
        None,
        {"action": 99, "plugin_name": "emotional_partner"},
        photo_message(10),
        log_rule=current_rule,
    )
    logs = [call.args[1] for call in service._append_rule_log.call_args_list]
    assert any("图片下载完成" in line for line in logs)
    assert any("本轮无需回复" in line for line in logs)


@pytest.mark.asyncio
async def test_large_burst_is_split_without_losing_messages(service, monkeypatch):
    monkeypatch.setattr(runtime, "_PARTNER_MAX_BATCH", 2)
    client = MagicMock()
    for index in range(1, 6):
        await service._on_message("acc", client, message(index, str(index)))
    await drain(service)
    assert [
        (call.kwargs["message"].id, call.kwargs["message"].text)
        for call in service._execute_continue_actions.await_args_list
    ] == [(2, "1\n2"), (4, "3\n4"), (5, "5")]
