from __future__ import annotations

"""登录脚本：轮询 sessionid cookie 自动检测登录成功。

与原版（扫码后回终端按 Enter）的区别：本机是多账号矩阵，扫码过程常被打断，
按 Enter 的时机很容易错。这里改为轮询 cookie：只要 sessionid 出现就认为登录成功，
最长等 5 分钟，中途填验证码也不用回到终端。

用法：
    .\.venv\Scripts\python.exe scripts\login.py [输出文件]

**扫码前务必确认手机抖音 App 已切换到目标账号。**
输出默认 storage-state.json；保存后由人工移动到 storage_state/accountN.json。
"""

import asyncio
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from playwright.async_api import async_playwright

DOUYIN_URL = "https://www.douyin.com/"
LOGIN_POLL_TIMEOUT_SECONDS = 300
LOGIN_POLL_INTERVAL_SECONDS = 2
# 抖音登录态的核心 cookie。它出现即表示扫码（含验证码）已完成。
SESSION_COOKIE_NAME = "sessionid"


async def _has_session_cookie(context) -> bool:
    try:
        cookies = await context.cookies(DOUYIN_URL)
    except Exception:
        return False
    return any(
        cookie.get("name") == SESSION_COOKIE_NAME and cookie.get("value")
        for cookie in cookies
    )


async def login(output: Path) -> int:
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(headless=False)
        context = await browser.new_context(locale="zh-CN")
        page = await context.new_page()
        await page.goto(DOUYIN_URL, wait_until="domcontentloaded")

        print("请在浏览器中扫码登录（可含验证码）。")
        print(f"最长等待 {LOGIN_POLL_TIMEOUT_SECONDS // 60} 分钟，登录成功会自动保存并关闭，无需回到终端。")

        deadline = asyncio.get_running_loop().time() + LOGIN_POLL_TIMEOUT_SECONDS
        while True:
            if await _has_session_cookie(context):
                break
            if asyncio.get_running_loop().time() >= deadline:
                await browser.close()
                print(f"等待超时（{LOGIN_POLL_TIMEOUT_SECONDS}s）仍未检测到登录态，请重试。")
                return 1
            await page.wait_for_timeout(LOGIN_POLL_INTERVAL_SECONDS * 1000)

        # 登录态落盘前再回一次首页，确保 cookie 完整（部分 cookie 在跳转后才写入）。
        await page.goto(DOUYIN_URL, wait_until="domcontentloaded")
        await page.wait_for_timeout(1_000)

        temporary = output.with_suffix(output.suffix + ".tmp")
        temporary.parent.mkdir(parents=True, exist_ok=True)
        await context.storage_state(path=str(temporary))
        await browser.close()

        temporary.replace(output)
        print(f"登录状态已保存到 {output}")
        return 0


def main() -> int:
    output = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("storage-state.json")
    return asyncio.run(login(output))


if __name__ == "__main__":
    raise SystemExit(main())
