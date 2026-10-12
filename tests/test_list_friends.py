"""list_friends.fetch_chats 的回归测试：同名冲突判定（D7 修正版）。

2026-09-30 线上实测：同一会话被虚拟滚动重复渲染时，抖动的只是第 3/4 行
（在线状态 ↔ 消息预览/头像挂件），第二行（火花数/日期）稳定；而真正的重名
好友（如两个「小辞」）第二行不同。因此判定键必须是（昵称, 第二行）。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "scripts"))

import list_friends  # noqa: E402


class _FakePage:
    """虚拟列表假页面：每轮读 rounds[min(轮次, 最后一轮)]。"""

    def __init__(self, rounds: list[list[str]], bottom_after: int = 1) -> None:
        self._rounds = [list(round_) for round_ in rounds]
        self._bottom_after = bottom_after
        self._evaluates = 0

    def locator(self, selector):
        index = min(self._evaluates, len(self._rounds) - 1)
        texts = self._rounds[index]

        class _Row:
            def __init__(self, text: str) -> None:
                self._text = text

            async def is_visible(self) -> bool:
                return True

            async def inner_text(self, timeout=None) -> str:
                return self._text

        class _Rows:
            async def count(self) -> int:
                return len(texts)

            def nth(self, position: int) -> "_Row":
                return _Row(texts[position])

        return _Rows()

    async def evaluate(self, script, arg):
        self._evaluates += 1
        if self._evaluates > self._bottom_after:
            return {"before": 0, "after": 100, "max": 100}
        return {"before": 0, "after": 10, "max": 100}

    async def wait_for_timeout(self, ms) -> None:
        return None


@pytest.mark.asyncio
async def test_same_chat_rerendered_is_not_a_duplicate() -> None:
    """第 3/4 行抖动（在线状态 ↔ 头像挂件）不算重名。"""
    page = _FakePage(
        [
            ["陈杨涛\n474\n昨天 23:02\n[桂兔绣月]"],
            ["陈杨涛\n474\n昨天 23:02\n10分钟内在线"],
        ]
    )

    rows = await list_friends.fetch_chats(page)

    assert [row["name"] for row in rows] == ["陈杨涛"]
    assert rows[0]["duplicate_name"] is False


@pytest.mark.asyncio
async def test_real_duplicate_name_is_flagged() -> None:
    """两个不同会话同名（第二行不同）→ 两条都保留并标记，交给上层告警。"""
    page = _FakePage(
        [
            ["小辞\n09/14\n对方回复或关注你之前，只能发送一条文字消息。"],
            ["小辞\n09/10\n➕了"],
        ]
    )

    rows = await list_friends.fetch_chats(page)

    assert [row["name"] for row in rows] == ["小辞", "小辞"]
    assert all(row["duplicate_name"] is True for row in rows)
