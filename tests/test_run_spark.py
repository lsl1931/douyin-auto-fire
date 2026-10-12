"""run_spark 的回归测试：env 隔离（D5）、同名冲突（D7）、子进程超时/重试（D3）、早退语义（D1）。

这些用例不打开真实浏览器：浏览器层被替换成假的 session/page。
"""
from __future__ import annotations

import json
import os
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
for extra in (str(REPO_ROOT), str(REPO_ROOT / "scripts")):
    if extra not in sys.path:
        sys.path.insert(0, extra)

import run_spark  # noqa: E402
from app.accounts import Account  # noqa: E402
from app.history import History  # noqa: E402
from app.main import _message_id  # noqa: E402
from app.models import Message  # noqa: E402


class _FakePage:
    async def wait_for_timeout(self, ms: int) -> None:
        return None


class _FakeSession:
    page = _FakePage()


def _patch_browser(monkeypatch, chats_by_account: dict[str, list[dict]]) -> None:
    @asynccontextmanager
    async def fake_open_douyin(settings):
        yield _FakeSession()

    async def fake_open_private_messages(page) -> None:
        return None

    async def fake_fetch_chats(page):
        state = os.environ.get("DOUYIN_STORAGE_STATE", "")
        for account_id, chats in chats_by_account.items():
            if account_id in state:
                return chats
        return []

    monkeypatch.setattr(run_spark, "open_douyin", fake_open_douyin)
    monkeypatch.setattr(run_spark, "open_private_messages", fake_open_private_messages)
    monkeypatch.setattr(run_spark, "_load_fetch_chats", lambda: fake_fetch_chats)


def _make_account(root: Path, account_id: str, extra_env: str = "") -> Account:
    (root / f".env.{account_id}").write_text(
        f"DOUYIN_STORAGE_STATE=storage_state/{account_id}.json\n"
        f"TASK_CONFIG=config/tasks/{account_id}.json\n"
        f"{extra_env}",
        encoding="utf-8",
    )
    return Account(id=account_id, enabled=True, env_file=Path(f".env.{account_id}"))


@pytest.mark.asyncio
async def test_scan_account_does_not_leak_env(monkeypatch, tmp_path: Path) -> None:
    """D5 回归：account1 的 EXCLUDED_FRIENDS 不得泄漏给 account2 的扫描。"""
    monkeypatch.setattr(run_spark, "PROJECT_ROOT", tmp_path)
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("EXCLUDED_FRIENDS", raising=False)
    _patch_browser(
        monkeypatch,
        {
            "account1": [{"name": "Y", "lines": ["Y", "100"]}],
            "account2": [
                {"name": "X", "lines": ["X", "200"]},
                {"name": "Y", "lines": ["Y", "300"]},
            ],
        },
    )
    account1 = _make_account(tmp_path, "account1", "EXCLUDED_FRIENDS=X\n")
    account2 = _make_account(tmp_path, "account2")

    friends1, _ = await run_spark.scan_account(account1)
    friends2, logs2 = await run_spark.scan_account(account2)

    assert friends1 == ["Y"]
    assert friends2 == ["X", "Y"]
    assert "EXCLUDED_FRIENDS" not in os.environ
    assert not any("排除 X" in line for line in logs2)


@pytest.mark.asyncio
async def test_duplicate_name_is_reported_and_first_wins(monkeypatch, tmp_path: Path) -> None:
    """D7 回归：同名不同会话要被显式告警，且绝不双发。"""
    monkeypatch.setattr(run_spark, "PROJECT_ROOT", tmp_path)
    monkeypatch.chdir(tmp_path)
    _patch_browser(
        monkeypatch,
        {
            "account1": [
                {"name": "同名", "lines": ["同名", "100"], "duplicate_name": True},
                {"name": "同名", "lines": ["同名", "200"], "duplicate_name": True},
            ]
        },
    )
    account = _make_account(tmp_path, "account1")

    friends, logs = await run_spark.scan_account(account)

    assert friends == ["同名"]
    assert any("[同名冲突]" in line for line in logs)


def test_run_worker_timeout_kills_and_raises(monkeypatch) -> None:
    """D3 回归：worker 挂住时必须被 kill，不能像 wait_for 那样一起挂。"""
    sleep_cmd = [sys.executable, "-c", "import time; time.sleep(30)"]
    monkeypatch.setattr(run_spark, "_worker_command", lambda *args, **kwargs: sleep_cmd)

    started = time.monotonic()
    with pytest.raises(TimeoutError, match="kill 进程组"):
        run_spark._run_worker("scan", "account1", 0.8)
    assert time.monotonic() - started < 20


@pytest.mark.asyncio
async def test_scan_retries_once_after_timeout(monkeypatch) -> None:
    calls: list[str] = []

    def fake_worker(action, account_id, timeout, extra=None):
        calls.append(action)
        if len(calls) == 1:
            raise TimeoutError("第一次超时（已 kill 进程组）")
        return 0, json.dumps({"friends": ["A"], "logs": ["ok"]}), ""

    monkeypatch.setattr(run_spark, "_run_worker", fake_worker)
    account = Account(id="account1", enabled=True, env_file=Path(".env.account1"))

    outcome = await run_spark._scan_account_bounded(account)

    assert outcome.friends == ["A"]
    assert outcome.logs == ["ok"]
    assert calls == ["scan", "scan"]


@pytest.mark.asyncio
async def test_send_accounts_marks_timeout_failed_and_continues(monkeypatch, capsys) -> None:
    # _send_accounts 内部才 import，patch 真正的模块（app.main）才生效。
    import app.main as main_module

    monkeypatch.setattr(main_module, "_configure_logging", lambda *args, **kwargs: None)

    def fake_worker(action, account_id, timeout, extra=None):
        if account_id == "account1":
            raise TimeoutError("send 超过 900s 未完成（已 kill 进程组）")
        return 0, "", ""

    monkeypatch.setattr(run_spark, "_run_worker", fake_worker)
    accounts = [
        Account(id="account1", enabled=True, env_file=Path(".env.account1")),
        Account(id="account2", enabled=True, env_file=Path(".env.account2")),
    ]

    code = await run_spark._send_accounts(accounts)

    assert code == 1
    out = capsys.readouterr().out
    assert "[account1] failed" in out
    assert "[account2] success" in out


def test_account_run_pending_semantics(monkeypatch, tmp_path: Path) -> None:
    """早退语义（K1/A）：成功后当天不再跑；unknown 占位同样算"已处理"；释放后重新待跑。"""
    monkeypatch.setattr(run_spark, "PROJECT_ROOT", tmp_path)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "config" / "tasks").mkdir(parents=True)
    (tmp_path / "artifacts" / "account1").mkdir(parents=True)
    account = _make_account(tmp_path, "account1")
    (tmp_path / "config" / "tasks" / "account1.json").write_text(
        json.dumps(
            {
                "timezone": "Asia/Shanghai",
                "task_id": "daily-streak",
                "targets": [
                    {"name": "好友A", "messages": [{"type": "douyin_sticker", "sticker": "续火花"}]}
                ],
                "stickers": {"续火花": {}},
                "prevent_duplicates": True,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    assert run_spark.account_run_pending(account) is True  # 什么都没发 → 待处理

    history = History(tmp_path / "artifacts" / "account1" / "history.json")
    key = history.key(
        "daily-streak",
        history.run_date("Asia/Shanghai"),
        "好友A",
        _message_id(0, Message(type="douyin_sticker", sticker="续火花")),
    )

    history.reserve(key)  # 失败但占位在（unknown，可能已发出）
    assert run_spark.account_run_pending(account) is False

    history.release(key)  # 确认没发出 → 释放占位
    assert run_spark.account_run_pending(account) is True
