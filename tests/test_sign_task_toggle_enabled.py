import json
from unittest.mock import Mock

import pytest
from fastapi import BackgroundTasks

from backend.api.routes import sign_tasks_v2
from backend.services.keyword_monitor.rules import ALL_CHATS_CHAT_ID
from backend.services.keyword_monitor.runtime import KeywordMonitorService
from backend.services.sign_tasks import SignTaskService


@pytest.fixture
def service(tmp_path, monkeypatch):
    monkeypatch.setenv("APP_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("APP_SIGNER_WORKDIR", str(tmp_path))
    monkeypatch.setattr("backend.scheduler.add_or_update_sign_task_job", Mock())
    monkeypatch.setattr("backend.scheduler.remove_sign_task_job", Mock())
    from backend.core import config as config_module

    config_module.get_settings.cache_clear()
    svc = SignTaskService()
    monkeypatch.setattr(sign_tasks_v2, "get_sign_task_service", lambda: svc)
    monkeypatch.setattr(
        "backend.services.sign_tasks.get_sign_task_service", lambda: svc
    )
    return svc


@pytest.mark.parametrize("accounts", [["acc"], ["acc", "other"]])
def test_toggle_all_chats_listener(service, accounts):
    service.create_task(
        task_name="listen_all",
        account_name=accounts[0],
        account_names=accounts,
        sign_at="",
        execution_mode="listen",
        chats=[
            {
                "chat_id": ALL_CHATS_CHAT_ID,
                "actions": [{"action": 8, "keywords": ["hello"]}],
            }
        ],
    )
    paths = [service.signs_dir / acc / "listen_all" / "config.json" for acc in accounts]
    before = [json.loads(path.read_text(encoding="utf-8")) for path in paths]
    monitor = KeywordMonitorService()
    assert len(monitor._load_rules()) == len(accounts)

    for enabled in (False, True):
        background = BackgroundTasks()
        result = sign_tasks_v2.toggle_sign_task_enabled(
            "listen_all", background, account_name="acc", current_user={}
        )
        assert result["enabled"] is enabled
        assert all(task["enabled"] is enabled for task in service.list_tasks())
        for path, original in zip(paths, before, strict=True):
            assert json.loads(path.read_text(encoding="utf-8")) == {
                **original,
                "enabled": enabled,
            }
        assert [task.func for task in background.tasks] == [
            sign_tasks_v2._safe_background_sync
        ]
        assert len(monitor._load_rules()) == (len(accounts) if enabled else 0)


@pytest.mark.parametrize("mode,trigger", [("fixed", "09:00"), ("range", "08:00")])
def test_toggle_scheduled_job(service, mode, trigger):
    from backend.scheduler import add_or_update_sign_task_job

    service.create_task(
        task_name="daily",
        account_name="acc",
        sign_at="09:00",
        execution_mode=mode,
        range_start="08:00",
        range_end="10:00",
        jitter_seconds=15,
        chats=[],
    )
    for enabled in (False, True):
        add_or_update_sign_task_job.reset_mock()
        result = service.toggle_task_enabled(account_name="acc", task_name="daily")
        assert result["enabled"] is enabled
        add_or_update_sign_task_job.assert_called_once_with(
            "acc", "daily", trigger, enabled=enabled, jitter=15
        )
