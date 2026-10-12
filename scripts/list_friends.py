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


# 会话列表是虚拟滚动：DOM 里只保留可见区域的行，底部会话必须滚动才会渲染。
# 不滚动就会漏人——实测 account1 首屏只有 16 行，滚到底共 25 行，其中火花好友 18 个，
# 底部的「二十」「小帅」两个火花好友因此长期漏续。
SCROLL_STEP_PX = 350
MAX_SCROLL_STEPS = 80

# 从首个会话行向上找可滚动祖先并滚动。用 scrollHeight/clientHeight 判断，
# 不依赖具体类名（类名会随抖音改版变化）。找不到可滚动祖先时返回 None。
_SCROLL_JS = """(dy) => {
  const first = document.querySelector('[data-e2e="conversation-item"]');
  if (!first) return null;
  let node = first.parentElement;
  while (node) {
    if (node.scrollHeight > node.clientHeight + 20) {
      const before = node.scrollTop;
      node.scrollTop = before + dy;
      return {before: before, after: node.scrollTop, max: node.scrollHeight - node.clientHeight};
    }
    node = node.parentElement;
  }
  return null;
}"""


async def _read_rows(page, selector: str) -> list[dict]:
    """读取当前 DOM 中可见的会话行。"""
    rows = page.locator(selector)
    chats: list[dict] = []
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
        chats.append({"name": lines[0], "lines": lines, "raw": raw, "selector": selector})
    return chats


async def fetch_chats(page) -> list[dict]:
    """读取聊天列表（含滚动加载），返回 [{name, lines, raw}]。

    name 取行文本第一行；lines 保留全部行，识别规则在 run_spark.py 里判断，
    这样识别策略变化时不必改抓取层。
    """
    selector, rows = await _first_present_row(page)
    if rows is None:
        return []

    # 去重键 =（昵称, 第二行）。第二行是火花数/日期这类稳定字段：
    #   - 同一会话被虚拟滚动重复渲染时，抖动的是第 3/4 行（在线状态 ↔ 消息预览/头像挂件），
    #     第二行不变 —— 按整行文本去重会把这些当成两个会话（2026-09-30 线上实测 6 例假重复）；
    #   - 真重名（两个不同好友用同一个昵称）的第二行通常不同，例如 '09/14' vs '09/10'，
    #     仍会被识别出来并告警，避免其中一个永远收不到续火花。
    chats: dict[tuple[str, str], dict] = {}
    stagnant = 0
    at_bottom = 0
    for _ in range(MAX_SCROLL_STEPS):
        before = len(chats)
        for chat in await _read_rows(page, selector):
            lines = chat["lines"]
            second = lines[1] if len(lines) > 1 else ""
            chats.setdefault((chat["name"], second), chat)
        stagnant = 0 if len(chats) > before else stagnant + 1

        state = await page.evaluate(_SCROLL_JS, SCROLL_STEP_PX)
        if state is None:
            break  # 列表不可滚动，读一遍就够了
        # 触底后不立刻停：虚拟列表在触底时会再补渲染一批，多等两轮确认没有新行。
        if state["after"] >= state["max"] - 1:
            at_bottom += 1
            if at_bottom >= 3 and stagnant >= 2:
                break
        else:
            at_bottom = 0
        if stagnant >= 4:
            break  # 连续多轮没有新行，判定收敛
        await page.wait_for_timeout(500)
    rows = list(chats.values())
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["name"]] = counts.get(row["name"], 0) + 1
    for row in rows:
        row["duplicate_name"] = counts[row["name"]] > 1
    return rows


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
