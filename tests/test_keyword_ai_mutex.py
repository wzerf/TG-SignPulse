from backend.services.keyword_monitor.continue_actions import continue_actions


def test_emotional_managed_rule_disables_builtin_ai_actions_only():
    action = {
        "managed_by": "emotional",
        "continue_actions": [
            {"action": 1, "text": "hello"},
            {"action": 4, "prompt": "ocr"},
            {"action": 5, "prompt": "calc"},
            {"action": 6, "prompt": "image"},
            {"action": 7, "prompt": "button"},
            {"action": 99, "plugin_name": "emotional_partner"},
        ],
    }
    result = continue_actions(action)
    assert [item["action"] for item in result] == [1, 99]


def test_default_rule_keeps_ai_actions_when_not_managed_by_emotional():
    action = {
        "continue_actions": [
            {"action": 4, "prompt": "ocr"},
            {"action": 99, "plugin_name": "emotional_partner"},
        ],
    }
    assert [item["action"] for item in continue_actions(action)] == [4, 99]
