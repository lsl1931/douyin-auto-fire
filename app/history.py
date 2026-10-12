from __future__ import annotations

import json
import os
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Iterator
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


class AlreadyRunningError(RuntimeError):
    pass


# 锁龄超过这个秒数即视为陈旧锁（持有它的进程已经不在了）。
# 必须**严格大于** systemd 的 TimeoutStartSec（生产 unit 里是 20min），否则可能抢走一个
# 仍在正常运行的锁 —— 那就是并发发送，名单里每个人会收到两条消息。
STALE_LOCK_SECONDS = 30 * 60


class History:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.entries = self._load()

    def run_date(self, timezone: str) -> str:
        try:
            return datetime.now(ZoneInfo(timezone)).date().isoformat()
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f"未知时区: {timezone}，请安装 tzdata 或修正配置") from exc

    def key(self, task_id: str, run_date: str, target: str, message_id: str) -> str:
        return f"{task_id}:{run_date}:{target}:{message_id}"

    def contains(self, key: str) -> bool:
        return key in self.entries

    def reserve(self, key: str) -> None:
        self.entries[key] = {"status": "unknown", "started_at": datetime.now().astimezone().isoformat()}
        self._save()

    def mark_success(self, key: str) -> None:
        self.entries[key] = {"status": "success", "finished_at": datetime.now().astimezone().isoformat()}
        self._save()

    def release(self, key: str) -> None:
        """撤销占位（仅用于「确定没发出」）。

        发送动作尚未触发就失败时，reserve() 写下的 unknown 会让当晚后续 tick
        把该好友当成"已处理"跳过 —— 补跑网对失败者失效（2026-09-30 实测）。
        确定没发出的失败必须释放，交给下一个 tick 重试；结果不确定的保持占位。
        """
        if key in self.entries:
            del self.entries[key]
            self._save()

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.entries, ensure_ascii=False, indent=2), encoding="utf-8")
        temporary.replace(self.path)

    def _load(self) -> dict:
        try:
            value = json.loads(self.path.read_text(encoding="utf-8"))
            return value if isinstance(value, dict) else {}
        except FileNotFoundError:
            return {}
        except json.JSONDecodeError as exc:
            raise ValueError(f"发送历史损坏，为避免重复发送，任务已停止: {self.path}") from exc


def _try_acquire(path: Path) -> int | None:
    """独占创建锁文件；已被占用时返回 None。"""
    try:
        return os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        return None


def _read_lock_pid(path: Path) -> int | None:
    try:
        return int(path.read_text(encoding="ascii", errors="ignore").strip())
    except (OSError, ValueError):
        return None


def _lock_is_stale(path: Path, stale_after_seconds: int) -> bool:
    """已存在的锁能否被接管。判据只有锁龄。

    不看 PID：探测进程存活在 Windows 上没有安全写法（os.kill(pid, 0) 在那边会真的
    结束那个进程），而这套代码 Windows 和 Linux 都要跑。

    锁龄判据在本项目里是充分的：systemd 的 TimeoutStartSec 给单次运行设了上界
    （生产 20min），健康的一次实测只要 1~2 分钟，所以锁龄 > 30min 就等价于
    "上一轮那个进程已经没了"。这同时覆盖 kill -9、OOM、断电 —— 那些场景 finally 根本不会执行。
    """
    try:
        age = time.time() - path.stat().st_mtime
    except OSError:
        # 判定期间锁被别的进程释放了：不算陈旧，交给后面的重抢处理。
        return False
    return age > stale_after_seconds


def _remove_lock(path: Path, owner_pid: int | None = None) -> None:
    """删除锁。给了 owner_pid 时只删自己的锁，避免替接管者解锁。"""
    if owner_pid is not None:
        recorded = _read_lock_pid(path)
        if recorded is not None and recorded != owner_pid:
            return
    try:
        path.unlink()
    except FileNotFoundError:
        pass


@contextmanager
def run_lock(path: Path, stale_after_seconds: int = STALE_LOCK_SECONDS) -> Iterator[None]:
    """单实例锁，陈旧锁可自动接管。

    上一轮被 SIGTERM 杀掉时不会执行 finally，锁会留在原地；没有接管机制的话，
    该账号从此每晚都报"已有任务正在运行"而**永久停摆**，只能人工删锁。
    活锁行为不变，仍然拦住第二个进程。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = _try_acquire(path)
    if descriptor is None and _lock_is_stale(path, stale_after_seconds):
        _remove_lock(path)
        # 只重抢一次：够用，且避免两个进程互相拆锁。
        descriptor = _try_acquire(path)
    if descriptor is None:
        raise AlreadyRunningError(f"已有任务正在运行；如确认没有进程，请删除 {path}")
    try:
        os.write(descriptor, str(os.getpid()).encode("ascii"))
        os.close(descriptor)
        yield
    finally:
        _remove_lock(path, owner_pid=os.getpid())
