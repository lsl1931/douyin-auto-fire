from __future__ import annotations

import importlib.util
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parents[1] / "scripts" / "dashboard.py"
_spec = importlib.util.spec_from_file_location("dashboard", MODULE_PATH)
dashboard = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dashboard)


def test_parse_history_key_handles_colon_in_nickname():
    day, target, message_id = dashboard.parse_history_key("daily-streak:2026-09-18:张三:0-27c8d853c7c1")
    assert (day, target, message_id) == ("2026-09-18", "张三", "0-27c8d853c7c1")

    day, target, message_id = dashboard.parse_history_key("daily-streak:2026-09-18:A:B:0-abc")
    assert (day, target, message_id) == ("2026-09-18", "A:B", "0-abc")


def test_parse_history_key_rejects_non_date_keys():
    assert dashboard.parse_history_key("garbage") is None
    assert dashboard.parse_history_key("2026-09-18:nofriend") is None


def test_aggregate_days_counts_status_and_defaults_unknown():
    history = {
        "t:2026-09-18:甲:0-1": {"status": "success"},
        "t:2026-09-18:乙:0-1": {"status": "unknown"},
        "t:2026-09-17:甲:0-1": {"status": "success"},
        "t:2026-09-17:丙:0-1": {"weird": True},
        "not-a-key": {"status": "success"},
    }
    days = dashboard.aggregate_days(history)
    assert days["2026-09-18"] == {"success": 1, "failed": 0, "unknown": 1}
    assert days["2026-09-17"] == {"success": 1, "failed": 0, "unknown": 1}
    assert len(days) == 2


def test_parse_spark_days_keeps_latest_wins():
    lines = [
        "2026-09-17T21:00:00+08:00 [account1] 续火 张三：第二行='100'",
        "2026-09-18T21:00:00+08:00 [account1] 续火 张三：第二行='1天'",
        "2026-09-18T21:00:00+08:00 [account1] 识别到 1 个火花好友: 张三",
    ]
    parsed = dashboard.parse_spark_days(lines)
    assert parsed["account1"]["张三"] == "1天"
    assert "识别到 1 个火花好友" not in str(parsed)


def test_status_and_render_survive_missing_artifacts(tmp_path):
    # 只有 accounts.json，其余产物全缺 -> 面板显示错误信息而不是抛异常。
    (tmp_path / "config").mkdir(parents=True)
    (tmp_path / "config" / "accounts.json").write_text(
        '{"accounts": [{"id": "account1", "enabled": true}]}', encoding="utf-8"
    )
    status = dashboard.build_status(tmp_path)
    account = status["accounts"][0]
    assert account["error"].startswith("FileNotFoundError")
    assert "account1" in dashboard.render_text(status)
    assert "account1" in dashboard.render_html(status)
