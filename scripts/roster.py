from __future__ import annotations

"""名单管理 CLI：不经过面板也能改名单（SSH / 排障 / 迁移用）。

面板（scripts/dashboard.py）是日常入口；这个脚本补三种面板做不到或不好做的事：
  1. `import-env`：把历史遗留在 `.env.accountN` 里的 EXCLUDED_FRIENDS 一次性搬进
     config/roster.json（幂等，可重复跑）；
  2. `effective`：离线看「今晚到底会发给谁」—— 和 run_spark 调同一个 effective()；
  3. `list / add / exclude / restore`：面板连不上时（内网换了、服务挂了）的兜底。

用法：
    python scripts/roster.py list
    python scripts/roster.py effective --account account1
    python scripts/roster.py add     --account account1 --name 张三 [--note "备注"]
    python scripts/roster.py exclude --account account1 --name 李四 [--reason "不想发"]
    python scripts/roster.py restore --account account1 --name 李四 [--kind always|exclude]
    python scripts/roster.py import-env [--account account1] [--dry-run]

退出码：0 成功；1 名单文件坏了（RosterError）；2 参数/账号问题。
"""

import argparse
import json
import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.accounts import load_accounts  # noqa: E402
from app.config import ConfigError  # noqa: E402
from app.roster import (  # noqa: E402
    AccountRoster,
    RosterError,
    effective,
    import_legacy,
    load_roster,
    remove_entry,
    roster_problem,
    set_entry,
)


def _accounts(account_id: str | None) -> list[str]:
    """列出要处理的账号 id。--account 给定时先校验它真的在 accounts.json 里。"""
    try:
        accounts = load_accounts(PROJECT_ROOT / "config" / "accounts.json")
    except ConfigError as exc:
        raise RosterError(f"读不到账号配置：{exc}") from exc
    if accounts is None:
        raise RosterError("没有 config/accounts.json（本项目要求多账号模式）")
    ids = [account.id for account in accounts]
    if account_id:
        if account_id not in ids:
            raise RosterError(f"账号 {account_id} 不在 accounts.json 里（或已停用）：{', '.join(ids) or '无'}")
        return [account_id]
    return ids


def _scan_snapshot(account_id: str) -> dict | None:
    path = PROJECT_ROOT / "artifacts" / account_id / "scan.json"
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


EXCLUDED_LINE_RE = re.compile(r"^\s*EXCLUDED_FRIENDS\s*=\s*(?P<value>.*)$", re.MULTILINE)


def _excluded_names(env_path: Path) -> list[str]:
    """读一个账号环境文件里的 EXCLUDED_FRIENDS。

    迁移路径要比运行时**更宽容**：用户手上的老文件常有引号、多余空格、中文逗号，
    python-dotenv 遇到 `A="x", y` 这种写法会直接放弃解析（连行都不返回），
    所以 dotenv 拿不到时退回正则 —— 否则这些人的名单根本搬不过来。
    """
    raw: str | None = None
    try:
        from dotenv import dotenv_values

        raw = dotenv_values(env_path).get("EXCLUDED_FRIENDS")
    except Exception:
        raw = None
    if raw is None:
        match = EXCLUDED_LINE_RE.search(env_path.read_text(encoding="utf-8", errors="replace"))
        raw = match["value"] if match else ""
    names: list[str] = []
    for chunk in str(raw).replace("，", ",").split(","):
        value = chunk.strip().strip('"').strip("'").strip()
        if value:
            names.append(value)
    return names


def _print_roster(account_id: str, account_roster: AccountRoster) -> None:
    def line(kind: str, entries: list) -> None:
        names = "、".join(
            f"{entry.name}" + (f"（{entry.reason}）" if entry.reason else "") for entry in entries
        )
        print(f"  {kind}（{len(entries)}）：{names or '无'}")

    print(f"[{account_id}]")
    line("人工常驻", account_roster.always)
    line("已排除  ", account_roster.exclude)
    snapshot = _scan_snapshot(account_id)
    if snapshot:
        identified = [str(item.get("name", "?")) for item in (snapshot.get("roster") or [])]
        names, _ = effective(identified or snapshot.get("identified") or [], account_roster, snapshot.get("excluded_env") or [])
        print(f"  上次扫描：{snapshot.get('ts')}，识别 {len(identified)} 人，本次生效 {len(names)} 人")
    else:
        print("  上次扫描：无记录（还没跑过，scan.json 由 run_spark 生成）")


def cmd_list(args) -> int:
    if roster_problem(PROJECT_ROOT):
        print(f"⚠️  {roster_problem(PROJECT_ROOT)}", file=sys.stderr)
    roster = load_roster(PROJECT_ROOT)
    for account_id in _accounts(args.account):
        _print_roster(account_id, roster.get(account_id))
    return 0


def cmd_effective(args) -> int:
    roster = load_roster(PROJECT_ROOT, strict=True)
    for account_id in _accounts(args.account):
        snapshot = _scan_snapshot(account_id)
        if not snapshot:
            print(f"[{account_id}] 没有 scan.json，无法离线推算生效名单（下次运行后可用）", file=sys.stderr)
            continue
        detail = [item for item in (snapshot.get("roster") or []) if isinstance(item, dict)]
        identified = [str(item.get("name", "?")) for item in detail] or [
            str(name) for name in (snapshot.get("identified") or [])
        ]
        names, notes = effective(identified, roster.get(account_id), snapshot.get("excluded_env") or [])
        print(f"[{account_id}] 本次生效 {len(names)} 人：{'、'.join(names) or '（空）'}")
        for note in notes:
            print(f"  {note}")
    return 0


def cmd_add(args) -> int:
    _accounts(args.account)          # 账号必须真实存在，否则就是在写过一会儿没人读的孤儿名单
    print(set_entry(PROJECT_ROOT, args.account, "always", args.name, note=args.note or "", actor="cli"))
    return 0


def cmd_exclude(args) -> int:
    _accounts(args.account)
    print(
        set_entry(
            PROJECT_ROOT,
            args.account,
            "exclude",
            args.name,
            reason=args.reason or "cli 排除",
            actor="cli",
        )
    )
    return 0


def cmd_restore(args) -> int:
    _accounts(args.account)
    kind = None if args.kind == "both" else args.kind
    print(remove_entry(PROJECT_ROOT, args.account, args.name, kind=kind, actor="cli"))
    return 0


def cmd_import_env(args) -> int:
    """把 EXCLUDED_FRIENDS 搬进 roster.json。幂等：已有的跳过，返回新增条数。"""
    total = 0
    for account_id in _accounts(args.account):
        account = next(
            item
            for item in (load_accounts(PROJECT_ROOT / "config" / "accounts.json") or [])
            if item.id == account_id
        )
        env_path = PROJECT_ROOT / account.env_file
        if not env_path.is_file():
            print(f"[{account_id}] 没有环境文件 {account.env_file}，跳过")
            continue
        names = _excluded_names(env_path)
        if not names:
            print(f"[{account_id}] EXCLUDED_FRIENDS 为空，无需迁移")
            continue
        if args.dry_run:
            print(f"[{account_id}] 将迁移 {len(names)} 人：{'、'.join(names)}")
            continue
        added = import_legacy(PROJECT_ROOT, account_id, names, reason="从 EXCLUDED_FRIENDS 迁移")
        total += added
        print(f"[{account_id}] 迁移完成：新增 {added} 条，原有 {len(names) - added} 条已在名单里")
    if not args.dry_run:
        print(f"\n共新增 {total} 条。EXCLUDED_FRIENDS 仍会生效（取并集），确认无误后可从 .env 里删掉。")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="抖音续火花名单管理（策略层 config/roster.json）")
    sub = parser.add_subparsers(dest="command", required=True)

    def with_account(sp) -> None:
        sp.add_argument("--account", help="只处理这个账号（默认全部启用账号）")

    listing = sub.add_parser("list", help="打印各账号的名单与上次扫描概览")
    with_account(listing)
    listing.set_defaults(func=cmd_list)

    eff = sub.add_parser("effective", help="离线推算「今晚会发给谁」（读 scan.json + roster.json）")
    with_account(eff)
    eff.set_defaults(func=cmd_effective)

    add = sub.add_parser("add", help="加入人工常驻（识别不到也发）")
    add.add_argument("--account", required=True)
    add.add_argument("--name", required=True)
    add.add_argument("--note", default="")
    add.set_defaults(func=cmd_add)

    exclude = sub.add_parser("exclude", help="加入排除名单（识别到也不发）")
    exclude.add_argument("--account", required=True)
    exclude.add_argument("--name", required=True)
    exclude.add_argument("--reason", default="")
    exclude.set_defaults(func=cmd_exclude)

    restore = sub.add_parser("restore", help="从名单里移除（恢复默认行为）")
    restore.add_argument("--account", required=True)
    restore.add_argument("--name", required=True)
    restore.add_argument("--kind", choices=("always", "exclude", "both"), default="both")
    restore.set_defaults(func=cmd_restore)

    imp = sub.add_parser("import-env", help="把 .env.accountN 里的 EXCLUDED_FRIENDS 迁进 roster.json")
    with_account(imp)
    imp.add_argument("--dry-run", action="store_true", help="只打印将要迁移什么")
    imp.set_defaults(func=cmd_import_env)
    return parser


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except RosterError as exc:
        print(f"错误：{exc}", file=sys.stderr)
        return 1
    except ConfigError as exc:
        print(f"配置错误：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
