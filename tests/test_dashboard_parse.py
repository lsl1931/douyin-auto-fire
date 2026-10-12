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

def test_classify_tick_requires_real_send_evidence():
    """D4：只有 scan 识别行、没有 history 证据时，不许显示「已发送」。"""
    events = {"run": 1, "skip": 0, "recognized": 1}
    assert dashboard.classify_tick(events, 21, 23, None)[0] == "unsent"
    assert dashboard.classify_tick(events, 21, 23, {"success": 18})[0] == "sent"
    assert dashboard.classify_tick(events, 21, 23, {"success": 17, "unknown": 1})[0] == "partial"
    assert dashboard.classify_tick(events, 21, 23, {"failed": 2})[0] == "failed"
    assert dashboard.classify_tick({"run": 1, "skip": 1, "recognized": 0}, 21, 23, None)[0] == "skipped"
    assert dashboard.classify_tick(None, 22, 21, None)[0] == "pending"
    assert dashboard.classify_tick(None, 21, 22, None)[0] == "not_fired"


def test_hour_evidence_filters_day_and_ignores_missing_timestamps():
    history = {
        "t:2026-09-29:甲:0-1": {"status": "success", "finished_at": "2026-09-29T21:07:53+08:00"},
        "t:2026-09-29:乙:0-1": {"status": "unknown", "started_at": "2026-09-29T22:00:10+08:00"},
        "t:2026-09-28:甲:0-1": {"status": "success", "finished_at": "2026-09-28T23:08:00+08:00"},
        "t:2026-09-29:丙:0-1": {"status": "success"},  # 无时间戳：不计入证据
        "garbage": {"status": "success"},
    }
    evidence = dashboard.hour_evidence(history, "2026-09-29")
    assert evidence[21] == {"success": 1, "failed": 0, "unknown": 0}
    assert evidence[22] == {"success": 0, "failed": 0, "unknown": 1}
    assert 23 not in evidence


def test_build_status_tick_not_green_without_history(tmp_path):
    """回归 D4：scan log 有识别行、history 当天为空 → tick 显示 unsent 而不是 sent。"""
    import json as _json
    from datetime import datetime
    from zoneinfo import ZoneInfo

    today = datetime.now(ZoneInfo(dashboard.SPARK_TZ)).date().isoformat()
    (tmp_path / "config").mkdir(parents=True)
    (tmp_path / "config" / "accounts.json").write_text(
        _json.dumps({"accounts": [{"id": "account1", "enabled": True}]}), encoding="utf-8"
    )
    (tmp_path / "artifacts").mkdir(parents=True)
    (tmp_path / "artifacts" / "spark_scan.log").write_text(
        f"{today}T21:00:05+08:00 [run] 开始（pid=1，dry_run=False）\n"
        f"{today}T21:01:20+08:00 [account1] 识别到 2 个火花好友: A, B\n",
        encoding="utf-8",
    )

    status = dashboard.build_status(tmp_path)
    tick21 = next(tick for tick in status["ticks"] if tick["hour"] == 21)
    assert tick21["state"] == "unsent"
    assert status["accounts"][0]["today"]["has_data"] is False
