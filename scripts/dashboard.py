from __future__ import annotations

"""抖音续火花只读面板（单文件，纯标准库，无前端依赖）。

只**读** artifacts/ 与 config/ 下的既有产物：不写文件、不发消息、不碰登录态。

用法：
    .venv/bin/python scripts/dashboard.py --print              # 命令行摘要，不开端口
    .venv/bin/python scripts/dashboard.py --host 127.0.0.1 --port 8799

鉴权：环境变量 PANEL_TOKEN（未设且监听非回环地址时拒绝启动 —— history.json 里是
好友真实昵称，不能裸奔在公网上）。可选 PANEL_SCHEDULE_TEXT 改页脚文案。
"""

import argparse
import base64
import html
import json
import os
import re
import sys
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SPARK_TZ = "Asia/Shanghai"
HEATMAP_DAYS = 14      # 热力格天数
STATE_WARN_DAYS = 25   # 登录态超过这么多天没更新 -> 黄
STATE_BAD_DAYS = 30    # 超过这么多天 -> 红（大概率该重新扫码）
SCAN_LOG_TAIL = 400

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# 对应 run_spark.py 写入 spark_scan.log 的行式：
#   2026-09-18T21:00:38+08:00 [account1] 续火 蔡锦翔：第二行='312'
SCAN_RE = re.compile(r"\[(?P<account>[^\]]+)\] 续火 (?P<name>.+?)：第二行='(?P<spark>[^']*)'")
EXCLUDED_RE = re.compile(r"EXCLUDED_FRIENDS: set\[str\] = \{(?P<body>[^}]*)\}")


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


def tail_lines(path: Path, limit: int) -> list[str]:
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return []
    return text.splitlines()[-limit:]


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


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
        "error": None,
    }
    try:
        task = read_json(root / "config" / "tasks" / f"{account_id}.json")
        view["roster"] = [str(target.get("name", "?")) for target in task.get("targets", [])]
        history = read_json(root / "artifacts" / account_id / "history.json")
        days = aggregate_days(history)

        cursor = datetime.now(ZoneInfo(SPARK_TZ)).date()
        for offset in range(HEATMAP_DAYS - 1, -1, -1):
            date = (cursor - timedelta(days=offset)).isoformat()
            counts = days.get(date)
            row = {"date": date, "success": 0, "failed": 0, "unknown": 0, "has_data": counts is not None}
            if counts:
                row.update(counts)
            view["days"].append(row)
        view["today"] = next((row for row in view["days"] if row["date"] == today), None)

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

    # 排除名单住在 run_spark.py 里（单一真源），这里只做展示用的源码解析。
    # ponytail: run_spark.py 改了写法这里就显示不出来；要更稳就把名单挪进 config。
    try:
        match = EXCLUDED_RE.search((root / "scripts" / "run_spark.py").read_text(encoding="utf-8"))
        if match:
            view["excluded"] = re.findall(r'''['"]([^'"]+)['"]''', match["body"])
    except OSError:
        pass

    view["spark_days"] = {name: spark_days.get(name, "") for name in view["roster"]}
    return view


def build_status(root: Path) -> dict:
    now = datetime.now(ZoneInfo(SPARK_TZ))
    today = now.date().isoformat()
    scan_lines = tail_lines(root / "artifacts" / "spark_scan.log", SCAN_LOG_TAIL)
    spark_by_account = parse_spark_days(scan_lines)
    try:
        accounts = read_json(root / "config" / "accounts.json").get("accounts", [])
    except Exception as exc:
        return {
            "generated_at": now.isoformat(timespec="seconds"),
            "today": today,
            "accounts": [],
            "scan_log_tail": [],
            "error": f"读不到 config/accounts.json：{exc}",
        }
    return {
        "generated_at": now.isoformat(timespec="seconds"),
        "today": today,
        "timezone": SPARK_TZ,
        "schedule_text": os.environ.get("PANEL_SCHEDULE_TEXT", "每天 21:00（systemd douyin-spark.timer）"),
        "accounts": [
            build_account(root, account, today, spark_by_account.get(str(account.get("id", "")), {}))
            for account in accounts
        ],
        "scan_log_tail": scan_lines[-40:],
    }


# ── 渲染 ────────────────────────────────────────────────────────────────────

CSS = """
:root { color-scheme: dark; }
body { font: 14px/1.5 "Noto Sans CJK SC", ui-sans-serif, system-ui; margin: 24px; background: #14161a; color: #e6e6e6; }
h1 { font-size: 18px; margin: 0 0 4px; }
.sub { color: #8a8f98; margin-bottom: 18px; }
.cards { display: flex; gap: 16px; flex-wrap: wrap; }
.card { background: #1c1f26; border: 1px solid #2a2e37; border-radius: 10px; padding: 14px 16px; min-width: 340px; flex: 1 1 360px; }
.card h2 { font-size: 15px; margin: 0 0 8px; }
.kvs { display: grid; grid-template-columns: auto 1fr; gap: 2px 10px; }
.k { color: #8a8f98; }
.ok { color: #4ec97a; } .warn { color: #e0b341; } .bad { color: #ef6d6d; } .muted { color: #6b7078; }
table { border-collapse: collapse; margin-top: 12px; width: 100%; }
th, td { border-bottom: 1px solid #262a32; padding: 4px 8px; text-align: left; font-variant-numeric: tabular-nums; }
.cell { width: 24px; height: 18px; border-radius: 4px; display: inline-block; background: #23262d; margin-right: 2px; }
.g0 { background: #ef6d6d; } .g1 { background: #b8863b; } .g2 { background: #6f9a4a; } .g3 { background: #4ec97a; }
details { margin-top: 12px; }
pre { background: #101216; padding: 10px; overflow: auto; max-height: 420px; font-size: 12px; }
.badge { font-size: 12px; padding: 1px 6px; border-radius: 999px; border: 1px solid #2a2e37; }
"""


def _esc(value) -> str:
    return html.escape(str(value), quote=True)


def _heat_cell(day: dict) -> str:
    if not day["has_data"]:
        return f'<span class="cell" title="{_esc(day["date"] + " 无记录")}"></span>'
    total = day["success"] + day["failed"] + day["unknown"]
    rate = day["success"] / total if total else 0
    if day["failed"] or day["unknown"]:
        grade = "g1" if rate >= 0.6 else "g0"
    else:
        grade = "g3" if rate >= 0.999 else "g2"
    title = f"{day['date']} 成功 {day['success']} / 失败 {day['failed']} / 待确认 {day['unknown']}"
    return f'<span class="cell {grade}" title="{_esc(title)}"></span>'


def _today_line(view: dict) -> str:
    today = view.get("today") or {}
    if not today.get("has_data"):
        return '<span class="badge warn">今日未跑</span>'
    if today["failed"] or today["unknown"]:
        return f'<span class="badge bad">今日 成功 {today["success"]} / 失败 {today["failed"]} / 待确认 {today["unknown"]}</span>'
    return f'<span class="badge ok">今日已完成 {today["success"]} 人</span>'


def _state_line(view: dict) -> str:
    age = view.get("state_age_days")
    if age is None:
        return '<span class="bad">无登录态文件</span>'
    if age >= STATE_BAD_DAYS:
        return f'<span class="bad">{age} 天前扫码（需要重新登录）</span>'
    if age >= STATE_WARN_DAYS:
        return f'<span class="warn">{age} 天前扫码，快到期</span>'
    return f'<span class="ok">{age} 天前扫码</span>'


def render_html(status: dict) -> str:
    cards = []
    for view in status.get("accounts", []):
        last_run = view.get("last_run") or {}
        roster = "、".join(
            f"{name}（{spark}）" if spark else name for name, spark in view["spark_days"].items()
        )
        excluded = "、".join(view["excluded"])
        dry_note = ' <span class="muted">(dry-run)</span>' if last_run.get("dry_run") else ""
        error_row = f'<div class=k>读取错误</div><div class=bad>{_esc(view["error"])}</div>' if view.get("error") else ""
        cards.append(
            "<div class=card><h2>"
            + _esc(view["id"])
            + (' <span class=muted>(已停用)</span>' if not view["enabled"] else "")
            + "</h2><div class=kvs>"
            + f'<div class=k>状态</div><div>{_today_line(view)}</div>'
            + f'<div class=k>名单</div><div>{_esc(len(view["roster"]))} 人'
            + (f" · 排除 {_esc(excluded)}" if excluded else "") + "</div>"
            + f'<div class=k>登录态</div><div>{_state_line(view)}</div>'
            + f'<div class=k>最近发送</div><div>{_esc(view.get("last_send_day") or "无记录")}</div>'
            + f'<div class=k>最近一次运行</div><div>{_esc(last_run.get("finished_at") or "无")}{dry_note}</div>'
            + error_row
            + "</div>"
            + f"<table><tr><th>近 {HEATMAP_DAYS} 天</th><td>"
            + "".join(_heat_cell(day) for day in view["days"])
            + "</td></tr></table>"
            + "<details><summary>名单明细（括号内为识别到的火花状态）</summary>"
            + f"<div>{_esc(roster) or '<span class=muted>空</span>'}</div></details>"
            + "</div>"
        )

    parts = [
        "<!doctype html><html lang=zh><head><meta charset=utf-8>",
        '<meta http-equiv="refresh" content="60"><title>抖音续火花面板</title>',
        f"<style>{CSS}</style></head><body>",
        "<h1>🔥 抖音续火花</h1>",
        f'<div class=sub>生成于 {_esc(status.get("generated_at", "-"))} · '
        f'{_esc(status.get("schedule_text", ""))} · 页面每 60 秒自动刷新</div>',
    ]
    if status.get("error"):
        parts.append(f'<div class=bad>{_esc(status["error"])}</div>')
    parts.append('<div class="cards">' + "".join(cards) + "</div>")
    tail = "\n".join(status.get("scan_log_tail", []))
    parts.append(
        f"<details><summary>spark_scan.log（最近 40 行，名单识别过程）</summary><pre>{_esc(tail)}</pre></details>"
    )
    parts.append(
        '<div class=sub style="margin-top:18px">面板只读，不会发送任何消息。数据源：'
        "artifacts/&lt;账号&gt;/history.json · result.json · config/tasks/&lt;账号&gt;.json</div>"
    )
    parts.append("</body></html>")
    return "".join(parts)


def render_text(status: dict) -> str:
    lines = [
        f"抖音续火花 · {status.get('generated_at', '-')} · {status.get('schedule_text', status.get('timezone', ''))}"
    ]
    if status.get("error"):
        lines.append(f"错误：{status['error']}")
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


# ── HTTP ────────────────────────────────────────────────────────────────────

class Handler(BaseHTTPRequestHandler):
    root = PROJECT_ROOT

    def _authorized(self) -> bool:
        token = os.environ.get("PANEL_TOKEN", "").strip()
        if not token:
            return True
        header = self.headers.get("Authorization", "")
        if header.startswith("Bearer "):
            return header[7:].strip() == token
        if header.startswith("Basic "):
            try:
                decoded = base64.b64decode(header[6:]).decode("utf-8", "replace")
            except Exception:
                return False
            return decoded.split(":", 1)[-1] == token
        return False

    def _send(self, code: int, content_type: str, body: str) -> None:
        payload = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path == "/healthz":  # 给 systemd / 探活用，不含业务数据
            self._send(200, "text/plain", "ok")
            return
        if not self._authorized():
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="douyin-spark"')
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        try:
            status = build_status(self.root)
        except Exception as exc:  # 读不出也要看得见，而不是白屏
            self._send(500, "text/plain", f"面板读取出错：{type(exc).__name__}: {exc}")
            return
        if path == "/api/status":
            self._send(200, "application/json", json.dumps(status, ensure_ascii=False, indent=2))
        elif path in ("/", "/index.html"):
            self._send(200, "text/html", render_html(status))
        else:
            self._send(404, "text/plain", "not found")


def main() -> int:
    parser = argparse.ArgumentParser(description="抖音续火花只读面板")
    parser.add_argument("--root", default=str(PROJECT_ROOT), help="项目根目录（默认脚本上级）")
    parser.add_argument("--host", default=os.environ.get("PANEL_BIND", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PANEL_PORT", "8799")))
    parser.add_argument("--print", dest="print_only", action="store_true", help="只打印一次命令行摘要后退出")
    args = parser.parse_args()

    root = Path(args.root).resolve()
    if args.print_only:
        print(render_text(build_status(root)))
        return 0

    if args.host not in ("127.0.0.1", "localhost", "::1") and not os.environ.get("PANEL_TOKEN", "").strip():
        print("拒绝启动：监听非回环地址必须设 PANEL_TOKEN（history.json 含好友真实昵称）。", file=sys.stderr)
        return 2

    Handler.root = root
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    auth = "token" if os.environ.get("PANEL_TOKEN", "").strip() else "none(loopback)"
    print(f"[panel] http://{args.host}:{args.port} root={root} auth={auth}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
