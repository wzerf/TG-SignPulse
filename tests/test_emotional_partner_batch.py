import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from pyrogram.enums import ChatType
from pyrogram.types import Chat, Message, User

from backend.services.keyword_monitor import runtime
from backend.services.keyword_monitor.rules import KeywordMonitorRule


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
