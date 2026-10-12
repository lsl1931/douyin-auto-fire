from __future__ import annotations

"""抖音续火花面板（单文件，纯标准库，无前端依赖）。

只读 + 受控写：
  - 读 artifacts/ config/ scripts/ 下的既有产物；
  - **只**能写 config/accounts.json（账号增删）与 config/roster.json（名单策略），其余一律只读；
    刻意不写 config/tasks/（那是 run_spark 每晚重算的产物）也不写 artifacts/（伪造发送台账 = 重复发送）；
  - 不发送任何消息、不碰登录态（storage_state/ 永不删改）。

用法：
    .venv/bin/python scripts/dashboard.py --print               # 命令行摘要
    .venv/bin/python scripts/dashboard.py --host 0.0.0.0 --port 8799

鉴权：PANEL_TOKEN 强制（监听非回环地址且未设 -> 拒绝启动）。
写操作：POST + 一次性 nonce（GET 绝不触发写）。
"""

import argparse
import base64
import hashlib
import html
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import threading
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote, urlparse
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = Path(__file__).resolve().parent
for _extra in (str(PROJECT_ROOT), str(SCRIPTS_DIR)):
    if _extra not in sys.path:
        sys.path.insert(0, _extra)

# app/roster.py 是**纯标准库**模块，import 它不会破坏「面板单文件、无第三方依赖」这个前提。
# 面板和 run_spark 共用同一份 effective()，两边才不会各说一套话。
from app.roster import (  # noqa: E402
    RosterError,
    effective,
    load_roster,
    read_audit,
    remove_entry,
    roster_digest,
    roster_problem,
    set_entry,
)

SPARK_TZ = "Asia/Shanghai"
HEATMAP_DAYS = 14      # 热力格天数
STATE_WARN_DAYS = 25   # 登录态超过这么多天没更新 -> 黄
STATE_BAD_DAYS = 30    # 超过这么多天 -> 红（大概率该重新扫码）
SCAN_LOG_TAIL = 40     # 页面上展示的 scan log 行数
SCAN_LOG_SCAN = 4000   # 解析 tick 时最多回看多少行
DEFAULT_TICK_HOURS = (21, 22, 23)
NONCE_STORE_MAX = 512

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# 对应 run_spark.py 写入 spark_scan.log 的行式：
#   2026-09-18T21:00:38+08:00 [account1] 续火 蔡锦翔：第二行='312'
SCAN_RE = re.compile(r"\[(?P<account>[^\]]+)\] 续火 (?P<name>.+?)：第二行='(?P<spark>[^']*)'")
# 排除名单现在住在环境变量里（见 run_spark.py 的 excluded_friends()），不在源码里。
EXCLUDED_LINE_RE = re.compile(r"^\s*EXCLUDED_FRIENDS\s*=\s*(?P<value>.*)$", re.MULTILINE)
# 运行标记（run_spark.amain 顶部写入，浏览器动作之前）
STAMP_RE = re.compile(r"^(?P<stamp>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:[+-]\d{2}:\d{2})?)")
RUN_MARK = "[run] 开始"
SKIP_MARK = "[跳过]"
# systemd OnCalendar，形如  *-*-* 21,22,23:00:00
ONCAL_RE = re.compile(r"^\s*\*-\*-\*\s+(?P<hours>\d{1,2}(?:,\d{1,2})*):(?P<minute>\d{2}):(?P<second>\d{2})\s*$")
ACCOUNT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


# ── 纯解析（无 IO，可测） ────────────────────────────────────────────────────

def parse_history_key(key: str) -> tuple[str, str, str] | None:
    """'daily-streak:2026-09-18:张三:0-27c8' -> (日期, 好友, 消息 id)。

    好友名可能含冒号，所以先定位 YYYY-MM-DD 那一段，中间全部算名字。
    """
    parts = key.split(":")
    for index, part in enumerate(parts):
        if DATE_RE.match(part) and 0 < index < len(parts) - 2:
            return part, ":".join(parts[index + 1:-1]), parts[-1]
    return None


def aggregate_days(history: dict) -> dict[str, dict[str, int]]:
    """history.json -> {日期: {success/failed/unknown: 条数}}。"""
    days: dict[str, dict[str, int]] = {}
    for key, value in history.items():
        parsed = parse_history_key(key)
        if parsed is None:
            continue
        bucket = days.setdefault(parsed[0], {"success": 0, "failed": 0, "unknown": 0})
        status = value.get("status") if isinstance(value, dict) else None
        bucket[status if status in bucket else "unknown"] += 1
    return days


def parse_spark_days(lines: list[str]) -> dict[str, dict[str, str]]:
    """识别日志 -> {账号: {好友: 火花状态原文}}，同名取最后一次。"""
    out: dict[str, dict[str, str]] = {}
    for line in lines:
        match = SCAN_RE.search(line)
        if match:
            out.setdefault(match["account"], {})[match["name"]] = match["spark"]
    return out


def parse_scan_events(lines: list[str]) -> dict[str, dict[str, int]]:
    """scan log -> {"YYYY-MM-DDTHH": {run/skip/recognized: 条数}}。

    按「日期+小时」分桶，因为一次 tick 触发就落在它自己的那一小时里。
    """
    events: dict[str, dict[str, int]] = {}
    for line in lines:
        stamp = STAMP_RE.match(line)
        if not stamp:
            continue
        bucket_key = stamp["stamp"][:13]  # YYYY-MM-DDTHH
        bucket = events.setdefault(bucket_key, {"run": 0, "skip": 0, "recognized": 0})
        if RUN_MARK in line:
            bucket["run"] += 1
        elif SKIP_MARK in line:
            bucket["skip"] += 1
        elif SCAN_RE.search(line) or "识别到" in line:
            bucket["recognized"] += 1
    return events


def parse_oncalendar_hours(text: str, fallback: tuple[int, ...] = DEFAULT_TICK_HOURS) -> tuple[int, ...]:
    """从 systemd OnCalendar 里取触发小时。解析不出就回退默认值。"""
    for raw in (text or "").splitlines():
        match = ONCAL_RE.match(raw.strip())
        if not match:
            continue
        hours: list[int] = []
        for piece in match["hours"].split(","):
            piece = piece.strip()
            if piece.isdigit() and 0 <= int(piece) <= 23:
                hours.append(int(piece))
        if hours:
            return tuple(sorted(set(hours)))
    return fallback


def classify_tick(
    events: dict[str, int] | None,
    hour: int,
    now_hour: int,
    evidence: dict[str, int] | None = None,
) -> tuple[str, str]:
    """单个 tick 的状态 -> (状态码, 人话)。

    状态码：skipped / sent / partial / failed / unsent / stuck / pending / not_fired

    evidence 是该小时的真实发送证据（来自 history.json）：
    ``{"success": n, "failed": n, "unknown": n}``。scan log 里有识别行只能说明
    "扫描完成"，说明不了"已发送" —— 旧实现把识别行直接判成已发送，会出现
    tick 绿色、账号卡却"今日未跑"的自相矛盾（D4，2026-09-30）。
    """
    if events is None:
        return ("pending", "未到点") if hour > now_hour else ("not_fired", "未触发")
    if events.get("skip"):
        return "skipped", "早退跳过（当天已完成）"
    counts = evidence or {}
    success = int(counts.get("success", 0))
    failed = int(counts.get("failed", 0))
    unknown = int(counts.get("unknown", 0))
    if failed or unknown:
        if success:
            return "partial", f"部分成功（成功 {success} / 失败 {failed} / 待确认 {unknown}）"
        return "failed", f"失败（失败 {failed} / 待确认 {unknown}）"
    if success:
        return "sent", f"已发送（{success} 条）"
    if events.get("recognized"):
        # 扫到了人，但当天 history 里没有任何发送记录：发送阶段没跑或全灭。
        return "unsent", "已扫描，但无发送记录"
    if events.get("run"):
        # 打了运行标记却没有任何后续行 —— 正是「卡在浏览器启动」的特征。
        return "stuck", "卡死（已触发但无任何记录）"
    return "not_fired", "未触发"


# ── IO ──────────────────────────────────────────────────────────────────────

def tail_lines(path: Path, limit: int) -> list[str]:
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return []
    return text.splitlines()[-limit:]


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


# ── 调度（systemd） ─────────────────────────────────────────────────────────

def _systemctl(*args: str) -> str:
    """跑 systemctl 取属性。失败/超时一律返回空串（面板不能因此 500）。"""
    try:
        done = subprocess.run(
            ["systemctl", *args],
            capture_output=True, text=True, timeout=5, check=False,
        )
        return done.stdout if done.returncode == 0 else ""
    except Exception:
        return ""


def read_schedule(timer: str = "douyin-spark.timer") -> dict:
    """读 timer 的 OnCalendar / 下次 / 上次触发。读不到就退回默认。

    面板用户（douyin-spark）实测能读 systemctl，但读不到 journalctl ——
    所以 tick 判定只用 systemctl + spark_scan.log。
    """
    raw = _systemctl("show", timer, "-p", "OnCalendar", "-p", "NextElapseUSecRealtime", "-p", "LastTriggerUSec")
    fields: dict[str, str] = {}
    for line in raw.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            fields[key.strip()] = value.strip()
    calendar = fields.get("OnCalendar", "")
    hours = parse_oncalendar_hours(calendar)
    return {
        "timer": timer,
        "on_calendar": calendar,
        "hours": hours,
        "next_elapse": fields.get("NextElapseUSecRealtime", ""),
        "last_trigger": fields.get("LastTriggerUSec", ""),
        "readable": bool(raw),
    }


def hour_evidence(history: dict, day: str | None = None) -> dict[int, dict[str, int]]:
    """history.json -> {小时: {success/failed/unknown: 条数}}（Asia/Shanghai）。

    复用 parse_history_key 解析键，避免两处各自理解 key 格式；时间戳缺省或
    解析失败的历史条目**不计入证据**（宁可显示「无发送记录」，也不假绿）。
    """
    tz = ZoneInfo(SPARK_TZ)
    buckets: dict[int, dict[str, int]] = {}
    for key, value in (history or {}).items():
        parsed = parse_history_key(key)
        if parsed is None:
            continue
        if day is not None and parsed[0] != day:
            continue
        if not isinstance(value, dict):
            continue
        status = value.get("status") if value.get("status") in ("success", "failed", "unknown") else "unknown"
        stamp = value.get("finished_at") or value.get("started_at")
        if not isinstance(stamp, str) or not stamp:
            continue
        try:
            parsed_time = datetime.fromisoformat(stamp).astimezone(tz)
        except ValueError:
            continue
        bucket = buckets.setdefault(parsed_time.hour, {"success": 0, "failed": 0, "unknown": 0})
        bucket[status] += 1
    return buckets


def read_today_evidence(root: Path, today: str) -> dict[int, dict[str, int]]:
    """当天所有启用账号的逐小时发送证据（合并）。读不到就返回空（不假绿）。"""
    merged: dict[int, dict[str, int]] = {}
    try:
        accounts = read_accounts(root)
    except Exception:
        return merged
    for account in accounts:
        account_id = str(account.get("id") or "").strip()
        if not account_id:
            continue
        try:
            history = read_json(root / "artifacts" / account_id / "history.json")
        except Exception:
            continue
        for hour, counts in hour_evidence(history, today).items():
            bucket = merged.setdefault(hour, {"success": 0, "failed": 0, "unknown": 0})
            for name in bucket:
                bucket[name] += int(counts.get(name, 0))
    return merged

def build_ticks(root: Path, schedule: dict, now: datetime) -> list[dict]:
    """当天每个 tick 的状态。数据源：scan log 分桶 + 当前小时。"""
    lines = tail_lines(root / "artifacts" / "spark_scan.log", SCAN_LOG_SCAN)
    events = parse_scan_events(lines)
    today = now.date().isoformat()
    now_hour = now.hour
    evidence = read_today_evidence(root, today)
    ticks: list[dict] = []
    for hour in schedule["hours"]:
        bucket_key = f"{today}T{hour:02d}"
        code, text = classify_tick(events.get(bucket_key), hour, now_hour, evidence.get(hour))
        ticks.append({"hour": hour, "label": f"{hour:02d}:00", "state": code, "text": text})
    return ticks


# ── 汇总 ────────────────────────────────────────────────────────────────────

def build_account(root: Path, account: dict, today: str, spark_days: dict) -> dict:
    account_id = str(account.get("id", "?"))
    view: dict = {
        "id": account_id,
        "enabled": bool(account.get("enabled", True)),
        "roster": [],
        "days": [],
        "today": None,
        "last_send_day": None,
        "last_run": None,
        "state_age_days": None,
        "excluded": [],
        "missing": [],
        "error": None,
        # 名单策略层（C4/C5）
        "always": [],
        "exclude": [],
        "identified": [],
        "effective": [],
        "conflicts": [],
        "scan_at": None,
        "policy_error": None,
        "policy_digest": "",
    }
    # 热力格只依赖"今天的日期"，不依赖任何文件 —— 先无条件铺满，
    # 这样即使下面读文件抛异常，卡片也能正常渲染（缺数据 = 全灰格）。
    cursor = datetime.now(ZoneInfo(SPARK_TZ)).date()
    for offset in range(HEATMAP_DAYS - 1, -1, -1):
        date = (cursor - timedelta(days=offset)).isoformat()
        view["days"].append({"date": date, "success": 0, "failed": 0, "unknown": 0, "has_data": False})
    view["today"] = next((row for row in view["days"] if row["date"] == today), None)

    try:
        task = read_json(root / "config" / "tasks" / f"{account_id}.json")
        view["roster"] = [str(target.get("name", "?")) for target in task.get("targets", [])]
        history = read_json(root / "artifacts" / account_id / "history.json")
        days = aggregate_days(history)

        for row in view["days"]:
            counts = days.get(row["date"])
            if counts:
                row.update(counts)
                row["has_data"] = True

        send_days = sorted(days)
        view["last_send_day"] = send_days[-1] if send_days else None

        result_path = root / "artifacts" / account_id / "result.json"
        if result_path.is_file():
            result = read_json(result_path)
            view["last_run"] = {"finished_at": result.get("finished_at"), "dry_run": result.get("dry_run")}

        state_path = root / "storage_state" / f"{account_id}.json"
        if state_path.is_file():
            view["state_age_days"] = int((datetime.now().timestamp() - state_path.stat().st_mtime) // 86400)
    except Exception as exc:  # 面板宁可少显示一块，也不能整页 500
        view["error"] = f"{type(exc).__name__}: {exc}"

    # 还缺什么才能跑。独立 try：新账号缺文件是**正常状态**，不能污染上面的 error。
    try:
        if not (root / str(account.get("env_file", f".env.{account_id}"))).is_file():
            view["missing"].append("环境文件")
        if not (root / "storage_state" / f"{account_id}.json").is_file():
            view["missing"].append("登录态（未扫码）")
        if not (root / "config" / "tasks" / f"{account_id}.json").is_file():
            view["missing"].append("任务名单（下次运行自动生成）")
    except Exception:
        pass

    # 排除名单住在环境变量里（见 run_spark.py 的 excluded_friends()）。按账号读它自己的
    # env 文件，取不到再回退顶层 .env —— 名单本来就可以按账号分别配置。
    try:
        for env_path in (
            root / str(account.get("env_file", f".env.{account_id}")),
            root / ".env",
        ):
            if not env_path.is_file():
                continue
            match = EXCLUDED_LINE_RE.search(env_path.read_text(encoding="utf-8", errors="replace"))
            if match:
                raw = match["value"].strip().strip(chr(34)).strip(chr(39))
                view["excluded"] = [n.strip() for n in raw.split(",") if n.strip()]
                break
    except OSError:
        pass

    # ── 名单策略层（C4）：自动识别 / 人工常驻 / 已排除 / 生效 ──────────────
    # 文件坏了也不抛：面板要把问题**显示出来**（横幅），而不是整页 500。
    view["policy_error"] = roster_problem(root)
    view["policy_digest"] = roster_digest(root)
    policy = load_roster(root)          # strict=False：结构坏了返回空策略 + policy_error
    account_policy = policy.get(account_id)
    view["always"] = [
        {"name": entry.name, "reason": entry.reason, "note": entry.note} for entry in account_policy.always
    ]
    view["exclude"] = [
        {"name": entry.name, "reason": entry.reason, "note": entry.note} for entry in account_policy.exclude
    ]

    # 识别层快照由 run_spark 写（面板沙箱里 artifacts/ 只读）。缺它 = 本账号还没跑过。
    snapshot_path = root / "artifacts" / account_id / "scan.json"
    snapshot = None
    if snapshot_path.is_file():
        try:
            snapshot = read_json(snapshot_path)
        except Exception:
            snapshot = None
    if isinstance(snapshot, dict):
        view["scan_at"] = snapshot.get("ts")
        detail = [item for item in (snapshot.get("roster") or []) if isinstance(item, dict)]
        identified = [str(item.get("name", "?")) for item in detail] or [
            str(name) for name in (snapshot.get("identified") or [])
        ]
        view["identified"] = identified
        view["conflicts"] = [str(item.get("name", "?")) for item in detail if item.get("duplicate")]
        # 生效名单预览：和 run_spark 调同一个 effective()，面板不会跟实际发送说两套话。
        names, _ = effective(identified, account_policy, snapshot.get("excluded_env") or [])
        view["effective"] = names

    view["spark_days"] = {name: spark_days.get(name, "") for name in view["roster"]}
    return view


def read_accounts(root: Path) -> list[dict]:
    raw = read_json(root / "config" / "accounts.json")
    accounts = raw.get("accounts") if isinstance(raw, dict) else None
    if not isinstance(accounts, list):
        raise ValueError("config/accounts.json 缺少 accounts 数组")
    return accounts


def build_status(root: Path) -> dict:
    now = datetime.now(ZoneInfo(SPARK_TZ))
    today = now.date().isoformat()
    schedule = read_schedule()
    scan_lines = tail_lines(root / "artifacts" / "spark_scan.log", SCAN_LOG_SCAN)
    spark_by_account = parse_spark_days(scan_lines)
    try:
        accounts = read_accounts(root)
    except Exception as exc:
        return {
            "generated_at": now.isoformat(timespec="seconds"),
            "today": today,
            "accounts": [],
            "scan_log_tail": [],
            "ticks": build_ticks(root, schedule, now),
            "schedule": schedule,
            "config_digest": "",
            "error": f"读不到 config/accounts.json：{exc}",
        }
    return {
        "generated_at": now.isoformat(timespec="seconds"),
        "today": today,
        "timezone": SPARK_TZ,
        "schedule_text": os.environ.get("PANEL_SCHEDULE_TEXT") or (
            "每天 " + " / ".join(f"{h:02d}:00" for h in schedule["hours"]) + "（systemd " + schedule["timer"] + "）"
        ),
        "schedule": schedule,
        "ticks": build_ticks(root, schedule, now),
        "config_digest": _digest(_accounts_path(root)),
        "roster_audit": read_audit(root, limit=8),
        "accounts": [
            build_account(root, account, today, spark_by_account.get(str(account.get("id", "")), {}))
            for account in accounts
        ],
        "scan_log_tail": scan_lines[-SCAN_LOG_TAIL:],
    }
# ── 图标 ────────────────────────────────────────────────────────────────────
#
# 内联成 data URI：面板是单文件、无静态路由，这样 favicon 不需要额外请求，
# 也不会因为多一个静态文件而产生 404。苹果触屏图标用满幅方版（iOS 自己切圆角）。
ICON_SVG = "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 64 64\" width=\"64\" height=\"64\" role=\"img\" aria-label=\"续火花\"><defs><linearGradient id=\"f\" x1=\"0.5\" y1=\"0\" x2=\"0.5\" y2=\"1\"><stop offset=\"0\" stop-color=\"#FFCE5C\"/><stop offset=\".5\" stop-color=\"#FF9500\"/><stop offset=\"1\" stop-color=\"#FF3B30\"/></linearGradient></defs><rect width=\"64\" height=\"64\" rx=\"14.5\" fill=\"url(#f)\"/><path d=\"M32 54C23 54 16 47 16 38 16 30 22 24 25 12 26 22 29 27 31 29 32 22 33 15 35 9 42 18 48 28 48 38 48 47 41 54 32 54Z\" fill=\"#fff\"/></svg>"

ICON_DATA_URI = "data:image/svg+xml," + quote(ICON_SVG, safe="")

# ── 渲染 ────────────────────────────────────────────────────────────────────

# Apple 设计语言。深浅两套跟随系统（prefers-color-scheme），无需 JS 探测。
# 字体栈把 -apple-system 放最前：手机上直接吃到 SF Pro，观感天然"像 Apple"。
CSS = """
:root {
  color-scheme: light dark;
  --bg: #fbfbfd; --elev: #ffffff; --text: #1d1d1f; --text2: #6e6e73; --text3: #86868b;
  --line: #d2d2d7; --line-soft: #e8e8ed; --fill: #f5f5f7;
  --blue: #0071e3; --green: #34c759; --orange: #ff9f0a; --red: #ff3b30; --gray: #8e8e93;
  --radius: 18px; --radius-sm: 12px;
  --shadow: 0 2px 12px rgba(0,0,0,.05), 0 8px 32px rgba(0,0,0,.04);
  --glass: rgba(251,251,253,.72);
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #000; --elev: #1c1c1e; --text: #f5f5f7; --text2: #a1a1a6; --text3: #86868b;
    --line: #38383a; --line-soft: #2c2c2e; --fill: #2c2c2e;
    --blue: #0a84ff; --green: #30d158; --orange: #ff9f0a; --red: #ff453a; --gray: #98989d;
    --shadow: 0 2px 12px rgba(0,0,0,.4), 0 8px 32px rgba(0,0,0,.3);
    --glass: rgba(28,28,30,.72);
  }
}
* { box-sizing: border-box; }
body {
  margin: 0; background: var(--bg); color: var(--text);
  font: 17px/1.47 -apple-system, BlinkMacSystemFont, "SF Pro Text", "PingFang SC", "Noto Sans CJK SC", system-ui, sans-serif;
  -webkit-font-smoothing: antialiased; letter-spacing: -0.01em;
}
.wrap { max-width: 1120px; margin: 0 auto; padding: 0 24px 80px; }
header { position: sticky; top: 0; z-index: 10; background: var(--glass);
  backdrop-filter: saturate(180%) blur(20px); -webkit-backdrop-filter: saturate(180%) blur(20px);
  border-bottom: 1px solid var(--line-soft); }
header .inner { max-width: 1120px; margin: 0 auto; padding: 14px 24px; display: flex; align-items: baseline; gap: 14px; flex-wrap: wrap; }
header .brand { font-size: 21px; font-weight: 600; letter-spacing: -0.02em;
  display: inline-flex; align-items: center; gap: 9px; }
header .logo { border-radius: 7px; display: block; }
header .meta { color: var(--text3); font-size: 13px; }
.hero { padding: 44px 0 6px; }
.hero h1 { font-size: 40px; line-height: 1.08; font-weight: 700; letter-spacing: -0.025em; margin: 0 0 10px; }
.hero .lead { color: var(--text2); font-size: 19px; margin: 0; }
.eyebrow { font-size: 12px; font-weight: 600; letter-spacing: .08em; text-transform: uppercase; color: var(--text3); margin: 0 0 10px; }
section { margin-top: 44px; }
section > h2 { font-size: 24px; font-weight: 600; letter-spacing: -0.02em; margin: 0 0 16px; }
.ticks { display: flex; gap: 12px; flex-wrap: wrap; }
.tick { flex: 1 1 170px; background: var(--elev); border: 1px solid var(--line-soft);
  border-radius: var(--radius); padding: 18px 20px; box-shadow: var(--shadow); }
.tick .h { font-size: 24px; font-weight: 600; font-variant-numeric: tabular-nums; letter-spacing: -0.02em; }
.tick .t { color: var(--text2); font-size: 14px; margin-top: 5px; }
.dot { width: 9px; height: 9px; border-radius: 50%; display: inline-block; margin-right: 7px; vertical-align: middle; }
.d-green { background: var(--green); } .d-blue { background: var(--blue); }
.d-orange { background: var(--orange); } .d-red { background: var(--red); } .d-gray { background: var(--gray); }
.cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 18px; }
.card { background: var(--elev); border: 1px solid var(--line-soft); border-radius: var(--radius);
  padding: 26px 28px; box-shadow: var(--shadow); }
.card.off { opacity: .62; }
.card h3 { font-size: 21px; font-weight: 600; letter-spacing: -0.02em; margin: 0 0 18px;
  display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.kv { display: grid; grid-template-columns: 96px 1fr; gap: 9px 14px; font-size: 15px; }
.kv .k { color: var(--text3); }
.badge { font-size: 12px; font-weight: 600; padding: 3px 10px; border-radius: 999px;
  display: inline-flex; align-items: center; gap: 6px; }
.b-green { background: rgba(52,199,89,.14); color: var(--green); }
.b-blue { background: rgba(0,113,227,.12); color: var(--blue); }
.b-orange { background: rgba(255,159,10,.16); color: var(--orange); }
.b-red { background: rgba(255,59,48,.14); color: var(--red); }
.b-gray { background: var(--fill); color: var(--text2); }
.heat { display: flex; gap: 4px; margin: 18px 0 6px; }
.cell { flex: 1 1 0; height: 30px; border-radius: 7px; min-width: 8px; }
.g0 { background: var(--red); } .g1 { background: var(--orange); }
.g2 { background: #a8d18d; } .g3 { background: var(--green); }
.gx { background: var(--fill); border: 1px solid var(--line-soft); }
.heat-k { font-size: 12px; color: var(--text3); display: flex; justify-content: space-between; }
details { margin-top: 16px; }
summary { cursor: pointer; color: var(--blue); font-size: 15px; }
pre { background: var(--fill); padding: 14px; border-radius: var(--radius-sm); overflow: auto;
  max-height: 380px; font-size: 12px; line-height: 1.5; margin: 12px 0 0;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color: var(--text2); }
.chips { display: flex; flex-wrap: wrap; gap: 7px; margin-top: 12px; }
.chip { font-size: 13px; padding: 5px 12px; border-radius: 999px; background: var(--fill); color: var(--text2); }
form.row { display: flex; gap: 10px; flex-wrap: wrap; align-items: center; margin: 0; }
input[type=text] { font: inherit; padding: 11px 14px; border-radius: var(--radius-sm);
  border: 1px solid var(--line); background: var(--elev); color: var(--text); min-width: 190px; }
input[type=text]:focus { outline: none; border-color: var(--blue); box-shadow: 0 0 0 3px rgba(0,113,227,.18); }
button { font: inherit; font-weight: 500; padding: 11px 20px; border-radius: 999px; border: none;
  cursor: pointer; background: var(--blue); color: #fff;
  transition: transform .12s ease, opacity .12s ease; }
button:hover { opacity: .88; } button:active { transform: scale(.97); }
button.ghost { background: var(--fill); color: var(--text); }
button.danger { background: rgba(255,59,48,.12); color: var(--red); }
.actions { display: flex; gap: 8px; margin-top: 18px; flex-wrap: wrap; }
.note { color: var(--text3); font-size: 13px; margin-top: 12px; line-height: 1.6; }
.flash { margin: 20px 0 0; padding: 14px 18px; border-radius: var(--radius-sm); font-size: 15px; }
.flash.ok { background: rgba(52,199,89,.12); color: var(--green); }
.flash.err { background: rgba(255,59,48,.12); color: var(--red); }
.muted { color: var(--text3); }
footer { margin-top: 64px; padding-top: 26px; border-top: 1px solid var(--line-soft);
  color: var(--text3); font-size: 13px; line-height: 1.75; }
code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px;
  background: var(--fill); padding: 2px 6px; border-radius: 5px; color: var(--text2); }
.group { margin-top: 16px; }
.group h4 { font-size: 13px; font-weight: 600; color: var(--text3); margin: 0 0 2px; }
.chipbtn { font-size: 13px; font-weight: 400; padding: 5px 12px; border-radius: 999px;
  background: var(--fill); color: var(--text2); }
.chipbtn.x { color: var(--red); }
.chipbtn.r { color: var(--green); }
.chipbtn:hover { opacity: .8; }
.roster-add { margin-top: 16px; }
.policy-warn { margin-top: 12px; padding: 10px 14px; border-radius: var(--radius-sm);
  background: rgba(255,149,0,.12); color: var(--orange); font-size: 13px; }
"""
# 注：prefers-reduced-motion 的用户不想要动效，把过渡关掉。
CSS += """
@media (prefers-reduced-motion: reduce) { * { transition: none !important; } }
@media (max-width: 640px) {
  .hero h1 { font-size: 32px; }
  .wrap { padding: 0 16px 56px; }
  header .inner { padding: 12px 16px; }
  .kv { grid-template-columns: 84px 1fr; }
}
"""

TICK_STYLE = {
    "skipped": ("d-gray", "b-gray", "跳过"),
    "sent": ("d-green", "b-green", "已发送"),
    "partial": ("d-orange", "b-orange", "部分成功"),
    "failed": ("d-red", "b-red", "失败"),
    "unsent": ("d-orange", "b-orange", "无发送记录"),
    "stuck": ("d-red", "b-red", "卡死"),
    "pending": ("d-blue", "b-blue", "等待"),
    "not_fired": ("d-orange", "b-orange", "未触发"),
}


def _esc(value) -> str:
    return html.escape(str(value), quote=True)


def _friendly_time(value) -> str:
    """ISO 时间戳 -> 「今天 23:42」。页脚给机器看的格式没人愿意读。"""
    raw = str(value or "")
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return raw or "-"
    today = datetime.now(ZoneInfo(SPARK_TZ)).date()
    if parsed.date() == today:
        return "今天 " + parsed.strftime("%H:%M")
    return parsed.strftime("%Y-%m-%d %H:%M")


def _heat_cell(day: dict) -> str:
    if not day["has_data"]:
        return f'<span class="cell gx" title="{_esc(day["date"] + " 无记录")}"></span>'
    total = day["success"] + day["failed"] + day["unknown"]
    rate = day["success"] / total if total else 0
    if day["failed"] or day["unknown"]:
        grade = "g1" if rate >= 0.6 else "g0"
    else:
        grade = "g3" if rate >= 0.999 else "g2"
    title = f"{day['date']} 成功 {day['success']} / 失败 {day['failed']} / 待确认 {day['unknown']}"
    return f'<span class="cell {grade}" title="{_esc(title)}"></span>'


def _today_badge(view: dict) -> str:
    today = view.get("today") or {}
    if view.get("error"):
        return '<span class="badge b-red">读取异常</span>'
    if not today.get("has_data"):
        return '<span class="badge b-orange">今日未跑</span>'
    if today["failed"] or today["unknown"]:
        return (f'<span class="badge b-red">成功 {today["success"]} · 失败 {today["failed"]}'
                f' · 待确认 {today["unknown"]}</span>')
    return f'<span class="badge b-green">今日已完成 {today["success"]} 人</span>'


def _state_badge(view: dict) -> str:
    age = view.get("state_age_days")
    if age is None:
        return '<span class="badge b-red">无登录态文件</span>'
    if age >= STATE_BAD_DAYS:
        return f'<span class="badge b-red">{age} 天前扫码 · 需重新登录</span>'
    if age >= STATE_WARN_DAYS:
        return f'<span class="badge b-orange">{age} 天前扫码 · 快到期</span>'
    return f'<span class="badge b-gray">{age} 天前扫码</span>'


def _overall_lead(status: dict) -> str:
    accounts = status.get("accounts", [])
    if status.get("error"):
        return _esc(status["error"])
    if not accounts:
        return "还没有配置任何账号。"
    done = [a for a in accounts if a.get("today", {}).get("has_data")
            and not a["today"]["failed"] and not a["today"]["unknown"]]
    stuck = [t for t in status.get("ticks", []) if t["state"] == "stuck"]
    if stuck:
        return f"{stuck[0]['label']} 那次卡死了 —— 后续补跑应已兜住，请看下方时间线。"
    if len(done) == len(accounts):
        return f"今天 {len(accounts)} 个账号都已续完。"
    pending = [a for a in accounts if a["enabled"] and a not in done]
    return f"今天还有 {len(pending)} 个账号没跑完。"


def _roster_chip(account_id: str, name: str, action: str, mark: str, css: str, nonce: str, digest: str) -> str:
    """一颗可点的名单 chip：按钮本身就是那个人的名字 + 一个动作符号。

    digest 必须是 **roster.json** 的摘要（不是 accounts.json 的），否则 CAS 永远失败。
    """
    return (
        f'<form method="post" action="{action}" style="margin:0">'
        f'<input type="hidden" name="nonce" value="{_esc(nonce)}">'
        f'<input type="hidden" name="digest" value="{_esc(digest)}">'
        f'<input type="hidden" name="id" value="{_esc(account_id)}">'
        f'<input type="hidden" name="name" value="{_esc(name)}">'
        f'<button class="{css}" type="submit" title="{_esc(name)}">{_esc(name)} {mark}</button>'
        f"</form>"
    )


def _roster_group(title: str, chips: list[str], empty: str = "空") -> str:
    body = "".join(chips) or f'<span class="muted">{_esc(empty)}</span>'
    return f'<div class="group"><h4>{_esc(title)}</h4><div class="chips">{body}</div></div>'


def _account_card(view: dict, nonce: str, digest: str) -> str:
    last_run = view.get("last_run") or {}
    dry_note = ' <span class="muted">(dry-run)</span>' if last_run.get("dry_run") else ""
    roster = "、".join(
        f"{name}（{spark}）" if spark else name for name, spark in view["spark_days"].items()
    )
    excluded = "、".join(view["excluded"])
    error_row = (f'<div class="k">错误</div><div class="bad">{_esc(view["error"])}</div>'
                 if view.get("error") else "")
    missing = view.get("missing") or []
    missing_html = (
        '<div class="chips">' + "".join(f'<span class="chip">缺：{_esc(m)}</span>' for m in missing) + "</div>"
        if missing else ""
    )
    toggle_label = "停用" if view["enabled"] else "启用"
    account_id = view["id"]
    policy_warn = ""
    if view.get("policy_error"):
        policy_warn = (
            f'<div class="policy-warn">名单文件读不出来：{_esc(view["policy_error"])}'
            "（再保存一次会把内容覆盖掉，建议先自行修好文件）</div>"
        )
    elif view.get("conflicts"):
        policy_warn = (
            f'<div class="policy-warn">同名冲突：{_esc("、".join(view["conflicts"]))}'
            "（发送阶段按昵称定位，只会发给第一个；要跳过请点 ✕ 排除）</div>"
        )
    return (
        f'<div class="card{" off" if not view["enabled"] else ""}">'
        f'<h3>{_esc(account_id)}'
        + ("" if view["enabled"] else ' <span class="badge b-gray">已停用</span>')
        + "</h3>"
        '<div class="kv">'
        f'<div class="k">状态</div><div>{_today_badge(view)}</div>'
        f'<div class="k">名单</div><div>{len(view["roster"])} 人'
        + (f' · 排除 {_esc(excluded)}' if excluded else "") + "</div>"
        f'<div class="k">登录态</div><div>{_state_badge(view)}</div>'
        f'<div class="k">最近发送</div><div>{_esc(view.get("last_send_day") or "无记录")}</div>'
        f'<div class="k">最近运行</div><div>{_esc(_friendly_time(last_run.get("finished_at")) if last_run.get("finished_at") else "无")}{dry_note}</div>'
        + error_row
        + "</div>"
        + missing_html
        + '<div class="heat">' + "".join(_heat_cell(day) for day in view["days"]) + "</div>"
        + (f'<div class="heat-k"><span>{_esc(view["days"][0]["date"])}</span>'
           f'<span>{_esc(view["days"][-1]["date"])}</span></div>' if view["days"] else "")
        + "<details open><summary>名单明细（括号内为识别到的火花状态）</summary>"
        + policy_warn
        + _roster_group(
            f"自动识别 ({len(view['identified'])})",
            [
                _roster_chip(
                    account_id, name, "/roster/exclude", "✕", "chipbtn x", nonce, view["policy_digest"]
                )
                for name in view["identified"]
            ],
            empty="还没跑过识别（下次运行后出现）",
        )
        + _roster_group(
            f"人工常驻 ({len(view['always'])})",
            [
                _roster_chip(
                    account_id, item["name"], "/roster/restore", "✕", "chipbtn x", nonce, view["policy_digest"]
                )
                for item in view["always"]
            ],
            empty="无（识别不到也强制续火的人放这里）",
        )
        + _roster_group(
            f"已排除 ({len(view['exclude'])})",
            [
                _roster_chip(
                    account_id, item["name"], "/roster/restore", "↺", "chipbtn r", nonce, view["policy_digest"]
                )
                for item in view["exclude"]
            ],
            empty="无",
        )
        + '<form class="row roster-add" method="post" action="/roster/always">'
          f'<input type="hidden" name="nonce" value="{_esc(nonce)}">'
          f'<input type="hidden" name="digest" value="{_esc(view["policy_digest"])}">'
          f'<input type="hidden" name="id" value="{_esc(account_id)}">'
          '<input type="text" name="name" placeholder="昵称（精确匹配）" maxlength="64" required>'
          '<button class="ghost" type="submit">添加为常驻</button></form>'
        + f'<div class="note">上次扫描：{_esc(_friendly_time(view["scan_at"]) if view["scan_at"] else "无记录")}'
          f' · 本次生效 <b>{len(view["effective"])}</b> 人 · 名单改动下次运行生效</div>'
        + "</details>"
        + '<div class="actions">'
        + '<form class="row" method="post" action="/accounts/toggle">'
          f'<input type="hidden" name="nonce" value="{_esc(nonce)}">'
          f'<input type="hidden" name="digest" value="{_esc(digest)}">'
          f'<input type="hidden" name="id" value="{_esc(account_id)}">'
          f'<button class="ghost" type="submit">{toggle_label}</button></form>'
        + '<form class="row" method="post" action="/accounts/delete">'
          f'<input type="hidden" name="nonce" value="{_esc(nonce)}">'
          f'<input type="hidden" name="digest" value="{_esc(digest)}">'
          f'<input type="hidden" name="id" value="{_esc(account_id)}">'
          f'<button class="danger" type="submit">删除</button></form>'
        + "</div></div>"
    )


def _audit_line(row: dict) -> str:
    """一行名单变更记录：时间 · 账号 [动作] 名字 · 谁做的。"""
    kind = f'[{row.get("kind", "")}] ' if row.get("kind") else ""
    return (
        f'<div class="note">{_esc(_friendly_time(row.get("ts")))} · '
        f'{_esc(row.get("account", ""))} {_esc(kind)}{_esc(row.get("name", ""))} '
        f'<span class="muted">{_esc(row.get("action", ""))} by {_esc(row.get("actor", ""))}</span></div>'
    )


def render_html(status: dict, nonce: str = "", flash: tuple[str, str] | None = None) -> str:
    schedule = status.get("schedule") or {}
    ticks = status.get("ticks") or []
    tick_cards = []
    for tick in ticks:
        dot, badge, short = TICK_STYLE.get(tick["state"], ("d-gray", "b-gray", tick["state"]))
        tick_cards.append(
            f'<div class="tick"><div class="h">{_esc(tick["label"])}</div>'
            f'<div class="t"><span class="dot {dot}"></span>{_esc(tick["text"])}</div>'
            f'<div style="margin-top:12px"><span class="badge {badge}">{_esc(short)}</span></div></div>'
        )
    if not tick_cards:
        tick_cards.append('<div class="tick"><div class="t muted">读不到调度信息</div></div>')

    digest = status.get("config_digest", "")
    cards = "".join(_account_card(v, nonce, digest) for v in status.get("accounts", []))
    if not cards:
        cards = '<div class="card"><p class="muted">还没有账号。用下面的表单添加第一个。</p></div>'

    flash_html = ""
    if flash:
        kind, message = flash
        flash_html = f'<div class="flash {"ok" if kind == "ok" else "err"}">{_esc(message)}</div>'

    tail = "\n".join(status.get("scan_log_tail", []))
    audit_rows = status.get("roster_audit") or []
    audit_html = "".join(_audit_line(row) for row in audit_rows) or '<p class="muted">暂无记录</p>'
    last_trigger = _esc(_friendly_time(schedule.get("last_trigger")))
    next_elapse = _esc(_friendly_time(schedule.get("next_elapse")))

    return (
        "<!doctype html><html lang=zh><head><meta charset=utf-8>"
        '<meta name=viewport content="width=device-width,initial-scale=1">'
        "<title>抖音续火花</title>"
        + f"<link rel=icon type=image/svg+xml href={ICON_DATA_URI}>"
        + f"<link rel=apple-touch-icon href={ICON_DATA_URI}>"
        + '<meta name=theme-color content="#FF9500" media="(prefers-color-scheme: light)">'
        + '<meta name=theme-color content="#1c1c1e" media="(prefers-color-scheme: dark)">'
        + '<meta name=apple-mobile-web-app-title content="续火花">'
        + '<meta name=apple-mobile-web-app-capable content=yes>'
        f"<style>{CSS}</style></head><body>"
        "<header><div class=inner><span class=brand>"
        + f"<img class=logo src={ICON_DATA_URI} alt=\"\" width=26 height=26>"
        + "续火花</span>"
        + f"<span class=meta>上次触发 {last_trigger} · 下次 {next_elapse}</span></div></header>"
        "<div class=wrap>"
        '<div class=hero><p class=eyebrow>抖音火花</p>'
        f"<h1>{_esc(_overall_lead(status))}</h1>"
        f'<p class=lead>{_esc(status.get("schedule_text", ""))}</p></div>'
        + flash_html
        + '<section><h2>今晚的补跑时刻</h2><div class=ticks>' + "".join(tick_cards) + "</div>"
        + '<p class=note>三个时刻任一成功即可；当天已完成后，后续时刻会直接跳过（不会重复发送）。「已发送」以 history 的真实记录为准 —— 只扫描到人、没有发送记录会显示「无发送记录」。</p></section>'
        + '<section><h2>账号</h2><div class=cards>' + cards + "</div></section>"
        + '<section><h2>添加账号</h2>'
        + '<form class="row" method="post" action="/accounts/add">'
        + f'<input type="hidden" name="nonce" value="{_esc(nonce)}">'
        + f'<input type="hidden" name="digest" value="{_esc(digest)}">'
        + '<input type="text" name="id" placeholder="账号 id，如 account3" autocomplete=off required>'
        + '<label class=note style="margin:0"><input type="checkbox" name="make_env" value="1" checked> 同时生成 .env 模板</label>'
        + "<button type=submit>添加</button></form>"
        + '<p class=note>新账号默认<strong>停用</strong>，不会立刻参与发送。'
        + "添加后还需要在服务器上为该账号<strong>扫码</strong>生成登录态 —— 面板不代做这件事。"
        + "删除账号不会删除它的登录态与发送历史（避免同一天重复发送）。</p></section>"
        + "<section><details><summary>识别日志（最近 "
        + str(SCAN_LOG_TAIL) + " 行）</summary><pre>" + _esc(tail) + "</pre></details></section>"
        + "<section><details><summary>名单变更记录（最近 8 条）</summary>" + audit_html
        + "</details></section>"
        + "<footer>面板可写范围仅限 <code>config/accounts.json</code>（账号增删）与 "
        + "<code>config/roster.json</code>（名单策略，可选新建 <code>.env.&lt;id&gt;</code>）；"
        + "<code>storage_state/</code> 与 <code>artifacts/</code> 全程只读。<br>"
        f'生成于 {_esc(_friendly_time(status.get("generated_at")))} · '
        + "数据源：history.json · result.json · spark_scan.log · scan.json · roster.json · systemd timer</footer>"
        + "</div></body></html>"
    )


def render_text(status: dict) -> str:
    lines = [
        f"抖音续火花 · {status.get('generated_at', '-')} · {status.get('schedule_text', status.get('timezone', ''))}"
    ]
    if status.get("error"):
        lines.append(f"错误：{status['error']}")
    for tick in status.get("ticks", []):
        lines.append(f"  {tick['label']}  {tick['text']}")
    for view in status.get("accounts", []):
        today = view.get("today") or {}
        state_age = view["state_age_days"]
        lines.append(
            f"[{view['id']}] 今日 成功{today.get('success', 0)} / 失败{today.get('failed', 0)} / "
            f"待确认{today.get('unknown', 0)}"
            f"{'（今日未跑）' if not today.get('has_data') else ''}"
            f" · 名单 {len(view['roster'])} 人"
            f" · 登录态 {state_age if state_age is not None else '?'} 天前"
            f" · 最近发送 {view.get('last_send_day') or '无'}"
            + (f" · 读取错误 {view['error']}" if view.get("error") else "")
        )
    return "\n".join(lines)
# ── 账号写入（受控） ────────────────────────────────────────────────────────

class PanelError(Exception):
    """写操作失败。message 会原样显示给用户，必须是人话。"""


def _accounts_path(root: Path) -> Path:
    return root / "config" / "accounts.json"


def _digest(path: Path) -> str:
    """文件内容摘要，用于写入前的乐观并发校验。"""
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return ""


def read_accounts_raw(root: Path) -> dict:
    raw = read_json(_accounts_path(root))
    if not isinstance(raw, dict) or not isinstance(raw.get("accounts"), list):
        raise PanelError("config/accounts.json 结构不对（需要 {\"accounts\": [...]}）")
    return raw


def write_accounts_raw(root: Path, raw: dict, expect_digest: str | None = None) -> None:
    """原子写 accounts.json。expect_digest 给了就先校验没被别人改过。"""
    path = _accounts_path(root)
    if expect_digest is not None and _digest(path) != expect_digest:
        raise PanelError("配置在提交期间被改动过，请刷新页面后重试")
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(raw, ensure_ascii=False, indent=2) + "\n"
    handle, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=".accounts.", suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(payload)
        os.replace(tmp_name, path)     # 同目录 rename 是原子的
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def validate_account_id(account_id: str) -> str:
    """id 决定文件名，所以必须白名单化 —— 这样路径穿越在结构上不可能。"""
    account_id = (account_id or "").strip()
    if not ACCOUNT_ID_RE.match(account_id):
        raise PanelError("账号 id 只能包含字母、数字、下划线和短横线，长度 1-32")
    return account_id


# 面板的 systemd 沙箱只放开 config/ 一个可写路径，所以新账号的 env 必须落在 config/ 下，
# accounts.json 里的 env_file 也指向这里。（老账号的 .env.accountN 在项目根，照旧不动。）
ENV_TEMPLATE = """# {account_id} —— 由面板生成，请补齐登录态路径
DOUYIN_STORAGE_STATE=storage_state/{account_id}.json
TASK_CONFIG=config/tasks/{account_id}.json
HEADLESS=true
TRACE=false
"""


def env_path_for(root: Path, account_id: str) -> Path:
    return root / "config" / f".env.{account_id}"


def env_rel_for(account_id: str) -> str:
    return f"config/.env.{account_id}"


def add_account(root: Path, account_id: str, make_env: bool, expect_digest: str | None) -> str:
    account_id = validate_account_id(account_id)
    raw = read_accounts_raw(root)
    existing = {str(item.get("id")) for item in raw["accounts"] if isinstance(item, dict)}
    if account_id in existing:
        raise PanelError(f"账号 {account_id} 已存在")

    raw["accounts"].append({
        "id": account_id,
        "enabled": False,               # 新增即停用：还没扫码，启用也跑不了
        "env_file": env_rel_for(account_id),
    })
    write_accounts_raw(root, raw, expect_digest)

    notes = [f"已添加 {account_id}（默认停用）"]
    if make_env:
        env_path = env_path_for(root, account_id)
        if env_path.exists():
            notes.append("env 已存在，未覆盖")
        else:
            try:
                env_path.write_text(ENV_TEMPLATE.format(account_id=account_id), encoding="utf-8")
                notes.append(f"已生成 {env_rel_for(account_id)}")
            except OSError as exc:
                notes.append(f"env 生成失败：{exc}")
    notes.append("还需要扫码生成登录态，之后才能启用")
    return "；".join(notes)


def toggle_account(root: Path, account_id: str, expect_digest: str | None) -> str:
    account_id = validate_account_id(account_id)
    raw = read_accounts_raw(root)
    for item in raw["accounts"]:
        if isinstance(item, dict) and str(item.get("id")) == account_id:
            item["enabled"] = not bool(item.get("enabled", True))
            state = "启用" if item["enabled"] else "停用"
            write_accounts_raw(root, raw, expect_digest)
            if item["enabled"] and not (root / "storage_state" / f"{account_id}.json").is_file():
                return f"已{state} {account_id}，但它还没有登录态 —— 下次运行会识别失败并跳过"
            return f"已{state} {account_id}"
    raise PanelError(f"找不到账号 {account_id}")


def delete_account(root: Path, account_id: str, expect_digest: str | None) -> str:
    """只从 accounts.json 移除。绝不删 storage_state / artifacts / tasks。"""
    account_id = validate_account_id(account_id)
    raw = read_accounts_raw(root)
    target = next((item for item in raw["accounts"]
                   if isinstance(item, dict) and str(item.get("id")) == account_id), None)
    if target is None:
        raise PanelError(f"找不到账号 {account_id}")

    # 当天还有没发完的人时拒绝删除 —— 否则"以为删了"，但那些人的火花就断了。
    task_path = root / "config" / "tasks" / f"{account_id}.json"
    if task_path.is_file():
        try:
            task = read_json(task_path)
            history = read_json(root / "artifacts" / account_id / "history.json")
            task_id = str(task.get("task_id", "daily-streak"))
            today = datetime.now(ZoneInfo(SPARK_TZ)).date().isoformat()
            pending = []
            for entry in task.get("targets", []):
                name = str(entry.get("name", ""))
                prefix = f"{task_id}:{today}:{name}:"
                if name and not any(key.startswith(prefix) for key in history):
                    pending.append(name)
            if pending:
                # 必须报出具体是谁 —— 只说"还有 1 人"，用户没法判断该怎么做。
                shown = "、".join(pending[:5]) + ("…" if len(pending) > 5 else "")
                raise PanelError(
                    f"{account_id} 今天还有 {len(pending)} 人未发送（{shown}），先别删 —— "
                    f"删了这些人今天的火花会断。等它们跑完，或改用「停用」。"
                )
        except PanelError:
            raise
        except Exception:
            pass    # 读不出来就不拦（宁可放过，也不因为解析问题挡住用户）

    raw["accounts"] = [item for item in raw["accounts"]
                       if not (isinstance(item, dict) and str(item.get("id")) == account_id)]
    write_accounts_raw(root, raw, expect_digest)
    return f"已删除 {account_id}（登录态与发送历史保留，以防重复发送）"


# ── 名单写操作（C5） ─────────────────────────────────────────────────────────
#
# 与账号增删共用同一套安全积木：一次性 nonce + roster.json 的 digest 乐观锁 + 原子写。
# 刻意只碰 config/roster.json：
#   · 不写 config/tasks/ —— 那是 run_spark 每晚重算的产物，面板写它会和 21:00 的运行抢文件；
#   · 不碰 artifacts/    —— 面板沙箱里本就只读，防的就是伪造发送台账造成重复发送。

# 名单写的进程内串行锁：ThreadingHTTPServer 是多线程的，而 roster.json 还不存在时
# digest 为空 —— 那一刻乐观锁没有可比版本，靠这把锁保证「读 → 改 → 写」不交错。
_ROSTER_LOCK = threading.Lock()


def _roster_mutation(root: Path, form: dict, digest: str | None, action: str, actor: str = "panel") -> str:
    account_id = form.get("id", [""])[0]
    name = form.get("name", [""])[0]
    # RosterError 是 ValueError，不转成 PanelError 的话会被兜底成「操作失败：RosterError: …」，
    # 而它的 message 本来就是写给人看的（「已经在排除名单里了」这类）。
    try:
        with _ROSTER_LOCK:
            if action == "always":
                return set_entry(
                    root,
                    account_id,
                    "always",
                    name,
                    note=form.get("note", [""])[0],
                    expect_digest=digest,
                    actor=actor,
                )
            if action == "exclude":
                return set_entry(
                    root,
                    account_id,
                    "exclude",
                    name,
                    reason=form.get("reason", [""])[0] or "面板排除",
                    expect_digest=digest,
                    actor=actor,
                )
            return remove_entry(root, account_id, name, expect_digest=digest, actor=actor)
    except RosterError as exc:
        raise PanelError(str(exc)) from exc


# ── HTTP ────────────────────────────────────────────────────────────────────

# 一次性 nonce：GET 时发放，POST 时消费。防 CSRF —— 浏览器会自动带上 Basic 凭据，
# 所以「凭据够用」不等于「请求可信」。写操作一律 POST，且必须带未经使用的 nonce。
_NONCES: dict[str, float] = {}
_NONCE_LOCK = threading.Lock()


def issue_nonce() -> str:
    token = secrets.token_urlsafe(24)
    with _NONCE_LOCK:
        if len(_NONCES) > NONCE_STORE_MAX:
            for stale in sorted(_NONCES, key=_NONCES.get)[:NONCE_STORE_MAX // 2]:
                _NONCES.pop(stale, None)
        _NONCES[token] = datetime.now().timestamp()
    return token


def consume_nonce(token: str) -> bool:
    with _NONCE_LOCK:
        return _NONCES.pop(token or "", None) is not None


class Handler(BaseHTTPRequestHandler):
    root = PROJECT_ROOT
    server_version = "douyin-panel"

    def _authorized(self) -> bool:
        token = os.environ.get("PANEL_TOKEN", "").strip()
        if not token:
            return True
        header = self.headers.get("Authorization", "")
        if header.startswith("Bearer "):
            return secrets.compare_digest(header[7:].strip(), token)
        if header.startswith("Basic "):
            try:
                decoded = base64.b64decode(header[6:]).decode("utf-8", "replace")
            except Exception:
                return False
            return secrets.compare_digest(decoded.split(":", 1)[-1], token)
        return False

    def _send(self, code: int, content_type: str, body: str, extra: dict | None = None) -> None:
        payload = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(payload)

    def _redirect(self, location: str, flash: tuple[str, str]) -> None:
        # 303 让浏览器改回 GET，刷新不会重复提交。
        from urllib.parse import quote
        separator = "&" if "?" in location else "?"
        self._send(303, "text/plain", "", {
            "Location": f"{location}{separator}f={flash[0]}&m={quote(flash[1])}",
        })

    def _unauthorized(self) -> None:
        self._send(401, "text/plain", "需要鉴权", {"WWW-Authenticate": 'Basic realm="douyin-spark"'})

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/healthz":      # 给 systemd / 探活用，不含业务数据，也不需要鉴权
            self._send(200, "text/plain", "ok")
            return
        if not self._authorized():
            self._unauthorized()
            return
        try:
            status = build_status(self.root)
        except Exception as exc:    # 读不出也要看得见，而不是白屏
            self._send(500, "text/plain", f"面板读取出错：{type(exc).__name__}: {exc}")
            return
        query = parse_qs(parsed.query)
        flash = None
        if query.get("m"):
            flash = (query.get("f", ["ok"])[0], query["m"][0])
        if path == "/api/status":
            self._send(200, "application/json", json.dumps(status, ensure_ascii=False, indent=2))
        elif path in ("/", "/index.html"):
            self._send(200, "text/html", render_html(status, nonce=issue_nonce(), flash=flash))
        else:
            self._send(404, "text/plain", "not found")

    def do_POST(self) -> None:
        if not self._authorized():
            self._unauthorized()
            return
        path = urlparse(self.path).path
        routes = {
            "/accounts/add": add_account,
            "/accounts/toggle": toggle_account,
            "/accounts/delete": delete_account,
        }
        # 名单路由单独一张表：它们的表单多一个 name 字段，且 digest 校验的是 roster.json。
        roster_routes = {
            "/roster/always": "always",
            "/roster/exclude": "exclude",
            "/roster/restore": "restore",
        }
        handler = routes.get(path)
        if handler is None and path not in roster_routes:
            self._send(404, "text/plain", "not found")
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > 8192:
                raise PanelError("请求体异常")
            form = parse_qs(self.rfile.read(length).decode("utf-8", "replace"))
            if not consume_nonce(form.get("nonce", [""])[0]):
                raise PanelError("表单已过期或被重复提交，请刷新页面后重试")
            account_id = form.get("id", [""])[0]
            # digest 来自**页面渲染时**，不是现在现算 —— 否则窗口只有微秒级，等于没校验。
            # 另一个标签页先改过配置的话，这里的比对就会失败并让用户刷新重试。
            digest = form.get("digest", [""])[0] or None
            if path == "/accounts/add":
                message = handler(self.root, account_id, bool(form.get("make_env")), digest)
            elif path in roster_routes:
                message = _roster_mutation(
                    self.root, form, digest, roster_routes[path], actor=f"panel:{self.client_address[0]}"
                )
            else:
                message = handler(self.root, account_id, digest)
        except PanelError as exc:
            self._redirect("/", ("err", str(exc)))
            return
        except Exception as exc:
            self._redirect("/", ("err", f"操作失败：{type(exc).__name__}: {exc}"))
            return
        self._redirect("/", ("ok", message))

    def log_message(self, fmt, *args):     # 默认会往 stderr 打每一行请求，太吵
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description="抖音续火花面板")
    parser.add_argument("--root", default=str(PROJECT_ROOT), help="项目根目录（默认脚本上级）")
    parser.add_argument("--host", default=os.environ.get("PANEL_BIND", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PANEL_PORT", "8799")))
    parser.add_argument("--print", dest="print_only", action="store_true", help="只打印一次命令行摘要后退出")
    args = parser.parse_args()

    root = Path(args.root).resolve()
    if args.print_only:
        print(render_text(build_status(root)))
        return 0

    # 公网监听时必须设 token：history.json 与 spark_scan.log 里是好友真实昵称，
    # 而且这个面板能改账号配置 —— 不能裸奔。
    if args.host not in ("127.0.0.1", "localhost", "::1") and not os.environ.get("PANEL_TOKEN", "").strip():
        print("拒绝启动：监听非回环地址必须设 PANEL_TOKEN。", file=sys.stderr)
        return 2

    Handler.root = root
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    auth = "token" if os.environ.get("PANEL_TOKEN", "").strip() else "none(loopback)"
    print(f"[panel] http://{args.host}:{args.port} root={root} auth={auth}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())