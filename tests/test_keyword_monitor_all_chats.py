"""关键词监听「所有会话」通配规则测试。"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from backend.services.keyword_monitor import (
    ALL_CHATS_CHAT_ID,
    ALL_CHATS_NAME,
    ANY_MATCH_MODE,
    ANY_MESSAGE_KEYWORD,
    KeywordMonitorRule,
    KeywordMonitorService,
    _match_all_keyword_values,
    select_rules_for_message,
)
from backend.services.sign_task_crud import _validate_all_chats_targets


def _rule(
    task_name: str, chat_id: int, account_name: str = "acc"
) -> KeywordMonitorRule:
    return KeywordMonitorRule(
        account_name=account_name,
        task_name=task_name,
        chat_id=chat_id,
        chat_name=str(chat_id),
        message_thread_id=None,
        sender_filter=None,
        action={"action": 8, "keywords": ["kw"]},
    )


def test_all_chats_rule_matches_any_chat():
    rule = _rule("listen_all", ALL_CHATS_CHAT_ID)
    assert select_rules_for_message(
        [rule], account_name="acc", chat_id=-1001234567890
    ) == [rule]


def test_specific_chat_rule_does_not_match_other_chat():
    rule = _rule("listen_one", -1001234567890)
    assert (
        select_rules_for_message([rule], account_name="acc", chat_id=-1009999999999)
        == []
    )


def test_specific_chat_overrides_all_chats_within_same_task():
    all_rule = _rule("listen_a", ALL_CHATS_CHAT_ID)
    specific = _rule("listen_a", -1001234567890)

    selected = select_rules_for_message(
        [all_rule, specific], account_name="acc", chat_id=-1001234567890
    )

    assert selected == [specific]


def test_all_chats_rules_for_different_tasks_both_match():
    first = _rule("listen_a", ALL_CHATS_CHAT_ID)
    second = _rule("listen_b", ALL_CHATS_CHAT_ID)

    selected = select_rules_for_message(
        [first, second], account_name="acc", chat_id=-1001234567890
    )

    assert selected == [first, second]


def test_all_chats_rule_stays_bound_to_its_account():
    rule = _rule("listen_all", ALL_CHATS_CHAT_ID, account_name="acc")
    assert (
        select_rules_for_message([rule], account_name="other", chat_id=-1001234567890)
        == []
    )


def test_load_rules_normalizes_all_chats_name(monkeypatch):
    service = KeywordMonitorService()
    task = {
        "account_name": "acc",
        "name": "listen_all",
        "enabled": True,
        "chats": [
            {
                "chat_id": ALL_CHATS_CHAT_ID,
                "actions": [{"action": 8, "keywords": ["kw"]}],
            }
        ],
    }
    sign_task_service = MagicMock()
    sign_task_service.list_tasks.return_value = [task]
    monkeypatch.setattr(
        "backend.services.sign_tasks.get_sign_task_service",
        lambda: sign_task_service,
    )

    rules = service._load_rules()

    assert len(rules) == 1
    assert rules[0].chat_id == ALL_CHATS_CHAT_ID
    assert rules[0].chat_name == ALL_CHATS_NAME


def test_all_chats_target_requires_listen_mode():
    with pytest.raises(ValueError, match="仅支持关键词监听"):
        _validate_all_chats_targets(
            [{"chat_id": ALL_CHATS_CHAT_ID}],
            execution_mode="fixed",
        )


def test_all_chats_target_rejects_mixed_chats():
    with pytest.raises(ValueError, match="不能与其他目标会话"):
        _validate_all_chats_targets(
            [
                {"chat_id": ALL_CHATS_CHAT_ID},
                {"chat_id": -1001234567890},
            ],
            execution_mode="listen",
        )


def test_all_chats_target_accepts_single_listen_target():
    _validate_all_chats_targets(
        [{"chat_id": ALL_CHATS_CHAT_ID}],
        execution_mode="listen",
    )


def test_any_match_mode_matches_every_non_empty_text():
    assert _match_all_keyword_values(
        {"match_mode": ANY_MATCH_MODE, "keywords": []},
        "hello",
    ) == [ANY_MESSAGE_KEYWORD]
    assert _match_all_keyword_values(
        {"match_mode": ANY_MATCH_MODE, "keywords": ["ignored"]},
        "hello",
    ) == [ANY_MESSAGE_KEYWORD]
    # 兼容旧文档/CLI 的 `all` 写法
    assert _match_all_keyword_values({"match_mode": "all"}, "hello") == [
        ANY_MESSAGE_KEYWORD
    ]
    assert _match_all_keyword_values({"match_mode": ANY_MATCH_MODE}, "") == []


def test_load_rules_allows_any_mode_without_keywords(monkeypatch):
    service = KeywordMonitorService()
    task = {
        "account_name": "acc",
        "name": "listen_any",
        "enabled": True,
        "chats": [
            {
                "chat_id": -1001234567890,
                "actions": [{"action": 8, "match_mode": ANY_MATCH_MODE}],
            }
        ],
    }
    sign_task_service = MagicMock()
    sign_task_service.list_tasks.return_value = [task]
    monkeypatch.setattr(
        "backend.services.sign_tasks.get_sign_task_service",
        lambda: sign_task_service,
    )

    rules = service._load_rules()

    assert len(rules) == 1
    assert rules[0].action["match_mode"] == ANY_MATCH_MODE
