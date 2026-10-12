import os
import time
from pathlib import Path

import pytest

from app.history import AlreadyRunningError, History, run_lock


def test_history_persists_success(tmp_path: Path) -> None:
    path = tmp_path / "history.json"
    history = History(path)
    key = history.key("task", history.run_date("Asia/Shanghai"), "好友A", "0-abc")

    history.mark_success(key)

    assert History(path).contains(key)


def test_corrupt_history_fails_closed(tmp_path: Path) -> None:
    path = tmp_path / "history.json"
    path.write_text("{broken", encoding="utf-8")

    with pytest.raises(ValueError, match="发送历史损坏"):
        History(path)


def test_run_lock_rejects_second_process(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"

    with run_lock(path):
        with pytest.raises(AlreadyRunningError):
            with run_lock(path):
                pass

    assert not path.exists()


# ---------- 陈旧锁接管 ----------
# SIGTERM / kill -9 / OOM / 断电都不会执行 run_lock 的 finally，锁会留在原地。
# 没有接管的话，该账号此后每晚都报「已有任务正在运行」，永久停摆，只能人工删锁。


def test_stale_lock_is_taken_over(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    path.write_text("999999", encoding="ascii")
    old = time.time() - 7200  # 两小时前留下的锁
    os.utime(path, (old, old))

    with run_lock(path):
        assert path.read_text(encoding="ascii") == str(os.getpid())

    assert not path.exists()


def test_fresh_lock_is_not_stolen(tmp_path: Path) -> None:
    # 新鲜的活锁必须照旧拦住 —— 否则就是并发发送，名单里每人收两条。
    path = tmp_path / "run.lock"
    path.write_text("999999", encoding="ascii")  # mtime 就是刚刚

    with pytest.raises(AlreadyRunningError):
        with run_lock(path):
            pass

    assert path.exists()


def test_run_lock_does_not_remove_foreign_lock(tmp_path: Path) -> None:
    # 释放时只删自己的锁：内容已被改成别人的 PID 时不能替对方解锁。
    path = tmp_path / "run.lock"
    path.write_text("999999", encoding="ascii")
    old = time.time() - 7200
    os.utime(path, (old, old))

    with run_lock(path):
        path.write_text("999998", encoding="ascii")
        now = time.time()
        os.utime(path, (now, now))

    assert path.exists()
    assert path.read_text(encoding="ascii") == "999998"

def test_release_removes_placeholder(tmp_path: Path) -> None:
    """确定没发出时释放占位：当天后续 tick 会重新尝试（K1/A，D1）。"""
    path = tmp_path / "history.json"
    history = History(path)
    key = history.key("task", history.run_date("Asia/Shanghai"), "好友A", "0-abc")

    history.reserve(key)
    assert History(path).contains(key)

    history.release(key)

    assert not History(path).contains(key)
    history.release(key)  # 再释放一次是 no-op（幂等）
