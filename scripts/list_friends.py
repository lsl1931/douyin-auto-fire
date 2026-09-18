from __future__ import annotations

"""只读抓取抖音聊天列表，供 run_spark.py 做动态火花好友识别。

设计要点（照 SKILL.md 复刻，非上游原有代码）：
- 只读：不点开会话、不发消息，仅读取列表行文本。
- 输出 UTF-8 JSON 到 stdout，便于人工查看与管道消费。
- 选择器来源与 app/douyin.py 的会话行一致；抖音改版时优先改这里。

单独运行：
    .\.venv\Scripts\python.exe scripts\list_friends.py [--env-file .env.account1]
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.browser import open_douyin, open_private_messages
from app.config import load_settings

# 会话行容器。与 app/douyin.py 的 _search_result 用同一组，避免两处漂移。
CHAT_ROW_SELECTORS = (
    '[data-e2e="conversation-item"]',
    '[class*="conversationConversationItem"]',
    '[class*="conversation-item"]',
    '[class*="ConversationItem"]',
)

# 列表渲染是虚拟滚动，等待一会儿让首屏行稳定。
LIST_SETTLE_MS = 2_500


async def _first_present_row(page):
    """返回第一个能匹配到行的 locator（含 selector 名，便于排障）。"""
    for selector in CHAT_ROW_SELECTORS:
        rows = page.locator(selector)
        try:
            if await rows.count() > 0:
                return selector, rows
        except Exception:
            continue
    return None, None


async def fetch_chats(page) -> list[dict]:
    """读取聊天列表，返回 [{name, lines, raw}]。

    name 取行文本第一行；lines 保留全部行，识别规则在 run_spark.py 里判断，
    这样识别策略变化时不必改抓取层。
    """
    selector, rows = await _first_present_row(page)
    if rows is None:
        return []

    chats: list[dict] = []
    seen: set[str] = set()
    for index in range(await rows.count()):
        row = rows.nth(index)
        try:
            if not await row.is_visible():
                continue
            raw = (await row.inner_text()).strip()
        except Exception:
            continue
        if not raw:
            continue
        lines = [line.strip() for line in raw.splitlines() if line.strip()]
        if not lines:
            continue
        name = lines[0]
        if name in seen:
            continue
        seen.add(name)
        chats.append({"name": name, "lines": lines, "raw": raw, "selector": selector})
    return chats


async def _main(env_file: str | None) -> int:
    settings = load_settings(env_file)
    async with open_douyin(settings) as session:
        page = session.page
        await open_private_messages(page)
        await page.wait_for_timeout(LIST_SETTLE_MS)
        chats = await fetch_chats(page)

    print(json.dumps({"count": len(chats), "chats": chats}, ensure_ascii=False, indent=2))
    return 0


def main() -> int:
    # Windows 控制台/重定向默认 GBK，而好友名常含 emoji 与生僻字，
    # 直接 print 会抛 UnicodeEncodeError 并把已抓到的一半数据丢掉。
    # 统一把标准输出改成 UTF-8；写文件时也一样。
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    parser = argparse.ArgumentParser(description="只读导出抖音聊天列表")
    parser.add_argument("--env-file", default=None, help="账号环境文件，如 .env.account1")
    args = parser.parse_args()
    return asyncio.run(_main(args.env_file))


if __name__ == "__main__":
    raise SystemExit(main())
