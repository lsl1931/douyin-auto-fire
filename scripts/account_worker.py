from __future__ import annotations

"""单账号 worker：由 run_spark.py 以子进程方式调用（nickname / scan / send）。

父进程用子进程做"一个账号的一次浏览器动作"，超时可以真的 kill 进程组。
理由（D3，2026-09-30 线上核对）：asyncio.wait_for 在 Python 3.9 上遇到不可取消的
await 会一起挂住 —— 09-29 22:00 那次 900s"超时"后，被取消的任务仍在跑，直到进程
退出才把 page.goto 的异常吐出来。只有独立进程 + kill 才是真上界。

用法：
    python scripts/account_worker.py nickname --account account1
    python scripts/account_worker.py scan     --account account1
    python scripts/account_worker.py send     --account account1 [--dry-run]

stdout 只输出约定 JSON（nickname / scan，scan 为 v2）；日志走 stderr 与 artifacts/。
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for extra in (str(PROJECT_ROOT), str(PROJECT_ROOT / "scripts")):
    if extra not in sys.path:
        sys.path.insert(0, extra)

from app.accounts import load_accounts  # noqa: E402
from app.browser import AuthenticationError, RiskControlError, SearchBoxNotReadyError  # noqa: E402
from app.config import ConfigError, load_settings  # noqa: E402
from app.history import AlreadyRunningError  # noqa: E402


def _find_account(account_id: str):
    accounts = load_accounts() or []
    for account in accounts:
        if account.id == account_id:
            return account
    raise ConfigError(f"账号不存在或未启用: {account_id}")


async def _nickname(account) -> dict:
    import run_spark

    state = PROJECT_ROOT / "storage_state" / f"{account.id}.json"
    if not state.is_file():
        return {"name": None}
    return {"name": await run_spark._own_nickname(state)}


async def _scan(account) -> dict:
    import run_spark

    outcome = await run_spark.scan_account_detail(account)
    # v2：除旧的 friends/logs 外多带 identified / roster / excluded，
    # 让父进程能在**不重复开浏览器**的前提下做名单策略裁决（见 app/roster.py）。
    return {
        "v": 2,
        "friends": outcome.friends,
        "identified": outcome.identified,
        "roster": outcome.detail,
        "excluded": sorted(outcome.legacy_excluded),
        "logs": outcome.logs,
    }


def _send(account, dry_run: bool) -> int:
    from app.account_runner import account_env
    from app.history import run_lock
    from app.main import _configure_logging, run

    with account_env(
        PROJECT_ROOT / account.env_file,
        defaults={"ARTIFACTS_DIR": f"artifacts/{account.id}"},
    ):
        settings = load_settings(None)
        _configure_logging(settings.artifacts_dir, label=account.id, reset=True)
        with run_lock(settings.artifacts_dir / "run.lock"):
            code = asyncio.run(run(dry_run=dry_run))
    return 0 if code == 0 else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="抖音续火花单账号 worker")
    parser.add_argument("action", choices=("nickname", "scan", "send"))
    parser.add_argument("--account", required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    # 好友名含 emoji 时，Windows 默认 GBK 控制台会让 print 抛 UnicodeEncodeError。
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    try:
        account = _find_account(args.account)
    except ConfigError as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 2

    try:
        if args.action == "nickname":
            print(json.dumps(asyncio.run(_nickname(account)), ensure_ascii=False))
            return 0
        if args.action == "scan":
            print(json.dumps(asyncio.run(_scan(account)), ensure_ascii=False))
            return 0
        return _send(account, args.dry_run)
    except (ConfigError, AuthenticationError, RiskControlError, SearchBoxNotReadyError, AlreadyRunningError) as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"错误: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
