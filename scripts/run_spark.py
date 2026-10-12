from __future__ import annotations

"""动态识别火花好友 + 发送续火花表情（照 SKILL.md 复刻）。

上游 douyin-auto-fire 只发 config.json 里静态的 friends 列表；本机是 4 账号矩阵，
火花好友会变（重燃中 / 快消失 / 已熄灭），手维护名单必然漏发。本脚本每次运行
先只读抓聊天列表，按会话文本识别火花好友，再刷新任务配置后交给上游发送逻辑。

识别规则（SKILL.md §动态名单识别）——取会话行的**第二行**：
  - `重燃中 X/3`（重燃队列）        -> 续火
  - `N 天后消失` 或纯数字 `N`（火花天数）-> 续火
  - 时间（如 `12:36`）/ 在线状态     -> 不发

安全约束（不要绕过）：
  - 排除名单由 EXCLUDED_FRIENDS 环境变量提供（逗号分隔），命中的人即使被识别到也不续。
    名单走配置而不是写进源码 —— 好友昵称是真实数据，不该固化在代码里。
  - 宁漏勿错：抓取异常 / 列表为空 / 识别为 0 时，保留旧名单并**中止发送**（退出码 1）。
  - 双账号登录态 SHA256 去重：两个账号共用同一登录态时拒绝发送（退出码 1）。
    此防御为 2026-09 的真实事故而设——account2 误用主号副本导致同一批人收到重复消息。

用法：
    .\.venv\Scripts\python.exe scripts\run_spark.py --dry-run   # 只识别不发
    .\.venv\Scripts\python.exe scripts\run_spark.py             # 识别并发送
"""

import argparse
import asyncio
import hashlib
import json
import logging
import os
import signal
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.accounts import load_accounts
from app.browser import open_douyin, open_private_messages
from app.config import ConfigError, load_settings
from app.roster import RosterError, effective, load_roster

LOGGER = logging.getLogger("douyin_sender")

# ── 排除名单 ─────────────────────────────────────────────────────────────────
# 动态识别到也不续。改 config 里的 targets 没用 —— 每次运行都会被识别结果覆盖，
# 所以名单只能从运行环境读：环境变量 EXCLUDED_FRIENDS，逗号分隔。
#
# 刻意**不写死在源码里**：好友昵称是真实数据，一旦进源码就会跟着 git 历史走，
# 以后想公开仓库就得重写历史。env 文件本来就在 .gitignore 里。
#
# ⚠️ 必须运行时读，不能写成模块级 os.environ —— 那会在 import 时求值，
# 早于 scan_account() 里的 load_dotenv，永远读到空集合（静默失效）。
def excluded_friends() -> set[str]:
    """从 EXCLUDED_FRIENDS 环境变量解析排除名单（逗号分隔，忽略空白）。"""
    raw = os.environ.get("EXCLUDED_FRIENDS", "")
    return {name.strip() for name in raw.split(",") if name.strip()}

SCAN_LOG_NAME = "spark_scan.log"
DEFAULT_TASK_ID = "daily-streak"
# 列表渲染等待。
LIST_SETTLE_MS = 2_500

# 浏览器动作的兜底上界（秒）。没有上界时，一次偶发挂起会让 systemd 在 20min 砍掉整个
# tick，连补跑窗口一起吞掉（2026-09-27 三连挂就是这么丢掉 account2 的）；有上界则降级
# 成「本账号失败」，同一 tick 的后续账号照跑。
# 健康耗时：昵称检查 ~20-90s、识别 ~75s、一次发送 100-450s（18 人实测 442s）。
NICKNAME_TIMEOUT_SECONDS = 120
SCAN_TIMEOUT_SECONDS = 240
SEND_TIMEOUT_SECONDS = 900


def _load_fetch_chats():
    """延迟导入 list_friends，避免 check_webhook 之类的旁路副作用。"""
    scripts_dir = Path(__file__).resolve().parent
    if str(scripts_dir) not in sys.path:
        sys.path.insert(0, str(scripts_dir))
    from list_friends import fetch_chats

    return fetch_chats


# ── 识别规则 ─────────────────────────────────────────────────────────────────

def _is_spark_line(line: str) -> bool:
    """会话行第二行是否表示「还有火花」。"""
    text = line.strip()
    if not text:
        return False

    # 重燃中 X/3
    if text.startswith("重燃中"):
        return True

    # N 天后消失 —— 明确还有火花但快灭了。
    if "天后消失" in text:
        return True

    # 纯数字（火花天数）。排除时间 HH:MM 与含冒号的其它状态。
    if ":" in text or "：" in text:
        return False
    return text.isdigit()


def classify_chat(chat: dict) -> tuple[bool, str]:
    """返回 (是否火花好友, 判定依据)。取第二行，缺失时视为非火花。"""
    lines = chat.get("lines") or []
    if len(lines) < 2:
        return False, "只有一行，无法判定"
    second = lines[1]
    if _is_spark_line(second):
        return True, f"第二行={second!r}"
    return False, f"第二行={second!r} 非火花状态"


def scan_log_path() -> Path:
    """识别日志与产物同放 artifacts/。"""
    return PROJECT_ROOT / "artifacts" / SCAN_LOG_NAME


def _append_scan_log(lines: list[str]) -> None:
    path = scan_log_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().astimezone().isoformat(timespec="seconds")
    with path.open("a", encoding="utf-8") as handle:
        for line in lines:
            handle.write(f"{stamp} {line}\n")


# ── 登录态去重 ───────────────────────────────────────────────────────────────
#
# 两道检查，缺一不可：
#
#   1. 文件级（便宜）：两份 storage_state 字节完全相同 —— 典型的"复制错了"。
#   2. 账号级（贵，但唯一可靠）：真正打开抖音读一次「自己的昵称」。
#
# 第 2 道是必需的，因为第 1 道抓不到最常见的失误：**同一个账号扫了两次码**。
# 每次扫码抖音都会签发新的 sessionid / uid_tt，所以两个文件字节不同、
# cookie 也不同，第 1 道会放行 —— 而实际是同一个人。此时两个账号各自
# 持有独立的 artifacts/<id>/history.json，互不知情，于是名单里的每个人
# 都会收到两条消息。这正是 2026-09 那起 11 人重复收消息事故的机制。


def _sha256_of(path: Path) -> str | None:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None


def check_storage_state_files(accounts) -> str | None:
    """文件级检查：两份登录态字节完全相同 -> 返回错误说明。

    （保留这道便宜检查：它在"误把 A 的文件复制成 B"时立刻拦下，
    不必浪费两次页面访问。但它拦不住"同账号扫两次"。）
    """
    digests: dict[str, str] = {}
    for account in accounts:
        state = PROJECT_ROOT / "storage_state" / f"{account.id}.json"
        if not state.is_file():
            continue
        digest = _sha256_of(state)
        if digest is None:
            continue
        if digest in digests:
            return (
                f"账号 {account.id} 与 {digests[digest]} 的登录态文件完全相同（SHA256 一致），"
                "很可能其中一个复制错了。已拒绝发送——请重新为对应账号扫码登录。"
            )
        digests[digest] = account.id
    return None


async def _own_nickname(state_path: Path) -> str | None:
    """打开抖音「我的主页」读取自己的昵称。读不到返回 None（不阻断流程）。"""
    from playwright.async_api import async_playwright

    # 与 app/browser.py 一致地尊重 BROWSER_PATH：服务器上 Playwright 自带的浏览器未下载，
    # 这里若忽略它就会因为找不到可执行文件而抛异常 -> 返回 None -> 去重检查静默失效。
    launch_kwargs = {"headless": True}
    browser_path = os.environ.get("BROWSER_PATH")
    if browser_path:
        launch_kwargs["executable_path"] = browser_path

    try:
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(**launch_kwargs)
            try:
                context = await browser.new_context(
                    locale="zh-CN", storage_state=str(state_path)
                )
                page = await context.new_page()
                await page.goto(
                    "https://www.douyin.com/user/self",
                    wait_until="domcontentloaded",
                    timeout=60_000,
                )
                await page.wait_for_timeout(4_000)
                # 昵称文字可能晚于 DOM 挂载（服务器上实测：h1 已在但 inner_text 为空，
                # 于是三道选择器全落空 -> 返回 None -> 去重检查静默失效）。
                # 等稳定的 [data-e2e="user-info"] 出现，取它文本第一行即昵称。
                try:
                    info = page.locator('[data-e2e="user-info"]').first
                    await info.wait_for(state="attached", timeout=15_000)
                    text = (await info.inner_text(timeout=3_000)).strip()
                    first_line = text.splitlines()[0].strip() if text else ""
                    if first_line:
                        return first_line
                except Exception:
                    pass
                for selector in ('[data-e2e="user-name"]', "h1", '[class*="nickname"]'):
                    try:
                        locator = page.locator(selector).first
                        if await locator.count():
                            text = (await locator.inner_text(timeout=2_000)).strip()
                            if text:
                                return text
                    except Exception:
                        continue
                title = (await page.title()).strip()
                # 「X的抖音 - 抖音」-> X
                if title.endswith("的抖音 - 抖音"):
                    return title[: -len("的抖音 - 抖音")]
                return title or None
            finally:
                await browser.close()
    except Exception:
        return None


# ── 单账号 worker 子进程 ─────────────────────────────────────────────────────
# 隔离层：每个账号的浏览器动作都在自己的进程里跑，超时可以 kill 整个进程组。
# 为什么不用 asyncio.wait_for：Python 3.9 下它会等被取消的任务真正结束，卡在
# 不可取消的 await 上一样挂住（09-29 线上 900s 超时后任务仍在跑，见
# evidence/production-20260930.md）。


def _worker_command(action: str, account_id: str, extra: list[str] | None = None) -> list[str]:
    return [
        sys.executable,
        str(PROJECT_ROOT / "scripts" / "account_worker.py"),
        action,
        "--account",
        account_id,
        *(extra or []),
    ]


def _kill_process_tree(proc: subprocess.Popen) -> None:
    """超时后连子孙一起杀（Chromium 是 worker 的子进程）。"""
    if os.name == "posix":
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            return
        except (ProcessLookupError, PermissionError, OSError):
            pass
    try:
        proc.kill()
    except Exception:
        pass


def _run_worker(
    action: str,
    account_id: str,
    timeout: float,
    extra: list[str] | None = None,
) -> tuple[int, str, str]:
    """跑一次 worker，返回 (退出码, stdout, stderr)；超时抛 TimeoutError。"""
    proc = subprocess.Popen(
        _worker_command(action, account_id, extra),
        cwd=str(PROJECT_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        start_new_session=(os.name == "posix"),
    )
    try:
        out, err = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        _kill_process_tree(proc)
        try:
            proc.communicate(timeout=30)
        except Exception:
            pass
        raise TimeoutError(f"{action} 超过 {timeout:.0f}s 未完成（已 kill 进程组）") from None
    return proc.returncode, out or "", err or ""


def _parse_worker_json(stdout: str, label: str) -> dict:
    try:
        payload = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise ConfigError(f"{label}不是有效 JSON: {stdout.strip()[:200]}") from exc
    if not isinstance(payload, dict):
        raise ConfigError(f"{label}必须是 JSON 对象")
    return payload


def _worker_error_message(stdout: str, stderr: str) -> str:
    """取 worker 最后一行非空输出作为人话错误（优先 stderr）。"""
    for text in (stderr, stdout):
        lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
        if lines:
            return lines[-1][:300]
    return "无输出"


async def _worker_nickname(account) -> str | None:
    """读账号昵称（独立子进程）。读不到返回 None —— 原有 fail-open 语义不变。"""
    try:
        code, out, err = await asyncio.to_thread(
            _run_worker, "nickname", account.id, NICKNAME_TIMEOUT_SECONDS
        )
    except TimeoutError as exc:
        print(f"账号 {account.id}: 昵称检查失败（{exc}），跳过该检查。", file=sys.stderr)
        return None
    if code != 0:
        print(f"账号 {account.id}: 昵称检查失败（{_worker_error_message(out, err)}），跳过该检查。", file=sys.stderr)
        return None
    try:
        payload = _parse_worker_json(out, "昵称结果")
    except ConfigError:
        return None
    name = payload.get("name")
    return name if isinstance(name, str) and name.strip() else None

async def check_accounts_distinct(accounts) -> str | None:
    """账号级检查：真正读昵称，发现同一账号被登录两次就返回错误说明。

    昵称读不到（网络/页面改版/未登录）时不阻断——宁可漏过一道网，
    也不要因为读不到名字就永远发不出去。那种情况由文件级检查兜底。
    """
    seen: dict[str, str] = {}
    for account in accounts:
        state = PROJECT_ROOT / "storage_state" / f"{account.id}.json"
        if not state.is_file():
            continue
        name = await _worker_nickname(account)
        if not name:
            continue
        if name in seen:
            return (
                f"账号 {account.id} 与 {seen[name]} 登录的是**同一个抖音账号**（昵称：{name}）。"
                "两边各有独立的 history.json，互不知情，继续跑会让名单里的每个人收到两条消息。"
                "已拒绝发送——请在手机上切换到另一个账号后重新扫码。"
            )
        seen[name] = account.id
    return None


# ── 配置刷新 ─────────────────────────────────────────────────────────────────

def write_task_config(task_path: Path, friends: list[str]) -> None:
    """把识别出的名单写回账号任务配置，保持其它键不变。"""
    if task_path.is_file():
        raw = json.loads(task_path.read_text(encoding="utf-8"))
    else:
        raw = {}
    raw.setdefault("timezone", "Asia/Shanghai")
    raw.setdefault("task_id", DEFAULT_TASK_ID)
    raw.setdefault("send_interval_seconds", {"min": 3, "max": 8})
    raw.setdefault("continue_on_error", True)
    # 防重复永远开：每人每天一条。
    raw["prevent_duplicates"] = True
    raw.setdefault("target_open_retries", 1)
    raw.setdefault("target_open_timeout_seconds", 15)
    raw.setdefault(
        "stickers",
        {"续火花": {"category": "常用", "accessible_name": "续火花", "fallback_index": 0}},
    )
    raw["targets"] = [
        {"name": name, "messages": [{"type": "douyin_sticker", "sticker": "续火花"}]}
        for name in friends
    ]
    task_path.parent.mkdir(parents=True, exist_ok=True)
    task_path.write_text(json.dumps(raw, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def write_scan_snapshot(root: Path, account, outcome: ScanOutcome) -> Path:
    """把本次识别结果落盘给面板看（识别层 artifacts/<id>/scan.json）。

    写入者只能是 run_spark：面板的 systemd 沙箱里 artifacts/ 是**只读**的（刻意如此，
    面板能改 history.json 就等于能造出重复发送）。原子写，避免面板读到半份 JSON。
    """
    path = root / "artifacts" / account.id / "scan.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "v": 2,
        "ts": datetime.now().astimezone().isoformat(timespec="seconds"),
        "account": account.id,
        "roster": outcome.detail,
        "identified": outcome.identified,
        "excluded_env": sorted(outcome.legacy_excluded),
    }
    tmp_path = path.with_name(path.name + ".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp_path, path)
    return path


@dataclass
class ScanOutcome:
    """一次识别阶段的完整产物。

    `friends` 是**旧契约**（已按 EXCLUDED_FRIENDS 过滤），保留它是为了不破坏既有调用点；
    策略层要的是 `identified`（未过滤）+ `legacy_excluded`，这样 effective() 才能把
    「roster 排除」和「环境变量排除」放在同一处裁决，而不是两处各教一遍。
    """

    friends: list[str]                 # 过滤后：可以进 tasks 的候选
    identified: list[str]              # 本次识别到的全部火花好友（未按 env 过滤）
    detail: list[dict]                 # 与 identified 同序：[{name, reason, duplicate}]
    legacy_excluded: set[str]          # 被 EXCLUDED_FRIENDS 命中的人
    logs: list[str]                    # 识别阶段的日志行


def parse_scan_payload(payload: dict) -> ScanOutcome:
    """解析 worker 回传的识别结果。

    v2（本机）带 identified / roster / excluded；v1（老 worker）只有 friends + logs ——
    这里做兼容回退，灰度期间新旧混跑都不会炸。
    """
    friends = [str(name) for name in (payload.get("friends") or [])]
    identified = [str(name) for name in (payload.get("identified") or friends)]
    detail = [item for item in (payload.get("roster") or []) if isinstance(item, dict)]
    if not detail:
        detail = [{"name": name, "reason": "", "duplicate": False} for name in identified]
    legacy = {str(name) for name in (payload.get("excluded") or [])}
    logs = [str(line) for line in (payload.get("logs") or [])]
    return ScanOutcome(
        friends=friends,
        identified=identified,
        detail=detail,
        legacy_excluded=legacy,
        logs=logs,
    )


async def scan_account_detail(account) -> ScanOutcome:
    """抓一次聊天列表，返回完整识别产物。抓取失败抛异常，由调用方按「宁漏勿错」处理。"""
    from app.account_runner import account_env

    env_path = PROJECT_ROOT / account.env_file
    if not env_path.is_file():
        raise ConfigError(f"账号 {account.id} 的环境文件不存在: {env_path}")

    # 按账号临时应用 env，结束后完整还原。此前用 load_dotenv(override=True) 直接改进程
    # 环境，account1 的 EXCLUDED_FRIENDS / TASK_CONFIG / ARTIFACTS_DIR 会泄漏给后面的账号
    # （2026-09-30 实测：account2 会把 account1 排除的人一起排除掉）。
    with account_env(env_path, defaults={"ARTIFACTS_DIR": f"artifacts/{account.id}"}):
        settings = load_settings(None)
        fetch_chats = _load_fetch_chats()

        async with open_douyin(settings) as session:
            page = session.page
            await open_private_messages(page)
            await page.wait_for_timeout(LIST_SETTLE_MS)
            chats = await fetch_chats(page)

        if not chats:
            raise ConfigError(f"账号 {account.id}: 聊天列表为空，可能是登录失效或页面改版")

        identified: list[str] = []
        detail: list[dict] = []
        friends: list[str] = []
        legacy_excluded: set[str] = set()
        logs: list[str] = [f"[{account.id}] 抓取到 {len(chats)} 个会话"]
        # 环境变量只读一次，别放进循环里逐行重复读。
        exclusions = excluded_friends()
        reported_conflicts: set[str] = set()
        for chat in chats:
            name = chat["name"]
            # 同名不同会话：发送阶段按昵称定位，静默丢一个 = 对方永远收不到。
            # 本次保持 first-wins（绝不双发），但必须留下可查的告警。
            if chat.get("duplicate_name") and name not in reported_conflicts:
                reported_conflicts.add(name)
                logs.append(
                    f"[{account.id}] [同名冲突] {name} 有多个同名会话，本次只对第一个续火，"
                    "另一个可能漏发，请人工确认"
                )
            is_spark, reason = classify_chat(chat)
            if not is_spark:
                continue
            if name in identified:
                continue
            identified.append(name)
            detail.append(
                {"name": name, "reason": reason, "duplicate": bool(chat.get("duplicate_name"))}
            )
            if name in exclusions:
                # 环境变量命中的行在这里记录（带判定依据）；策略层不再重复刷屏。
                legacy_excluded.add(name)
                logs.append(f"[{account.id}] 排除 {name}（EXCLUDED_FRIENDS）：{reason}")
                continue
            friends.append(name)
            logs.append(f"[{account.id}] 续火 {name}：{reason}")

        # 「一个火花好友都没识别到」按 identified 判：全部被排除属于**策略**问题，
        # 交给调用方的 effective() 决定要不要发，不该在这里当成抓取失败。
        if not identified:
            raise ConfigError(f"账号 {account.id}: 识别到 0 个火花好友，保留旧名单并中止")
    return ScanOutcome(
        friends=friends,
        identified=identified,
        detail=detail,
        legacy_excluded=legacy_excluded,
        logs=logs,
    )


async def scan_account(account) -> tuple[list[str], list[str]]:
    """兼容旧契约：返回 (已按 EXCLUDED_FRIENDS 过滤的名单, 日志行)。

    保留它是为了不打断 CLI 与既有测试；run_spark 内部走 scan_account_detail()。
    """
    outcome = await scan_account_detail(account)
    return outcome.friends, outcome.logs


async def _scan_account_bounded(account) -> ScanOutcome:
    """识别阶段的真上界：独立子进程 + 超时 kill 进程组，超时后重试一次。

    线上实测（2026-09-28/29）：21:00 的第一轮扫描经常整轮超时，而紧随其后的新
    浏览器只要 33s —— 超时先把挂住的进程组杀干净，再换一个进程重试，比把整个
    tick 让给下一个小时划算。
    """
    try:
        code, out, err = await asyncio.to_thread(
            _run_worker, "scan", account.id, SCAN_TIMEOUT_SECONDS
        )
    except TimeoutError:
        LOGGER.warning(
            "账号 %s: 识别阶段超过 %ss（已 kill 进程组），重试一次",
            account.id,
            SCAN_TIMEOUT_SECONDS,
        )
        try:
            code, out, err = await asyncio.to_thread(
                _run_worker, "scan", account.id, SCAN_TIMEOUT_SECONDS
            )
        except TimeoutError:
            raise ConfigError(
                f"识别阶段两次都超过 {SCAN_TIMEOUT_SECONDS}s（已 kill 进程组），本账号跳过"
            ) from None
    if code != 0:
        raise ConfigError(f"识别失败（exit={code}）：{_worker_error_message(out, err)}")
    payload = _parse_worker_json(out, "识别结果")
    return parse_scan_payload(payload)



# ── 补跑早退 ────────────────────────────────────────────────────────────────
# timer 在 21:00 / 22:00 / 23:00 各触发一次；第一次跑完后两次没有活干。
# 早退是为了不让每次补跑都白开 4 轮浏览器会话（纯给风控送素材），不是为了省时间。
#
# 判定必须**失败开放**：只要有任何一步说不准（配置读不到、history 损坏、时区未知），
# 就返回 True 让它照常跑完整流程，由既有的「宁漏勿错」逻辑兜底。
# 早退失败最多多跑一轮；误早退是**当天漏发**，代价不对称。


def account_run_pending(account) -> bool:
    """该账号当天是否还有没处理完的目标。任何不确定都返回 True（照常运行）。

    刻意复用 load_settings / load_task / app.main._message_id —— 早退和真正发送必须
    对「同一条消息」算出同一个 key，重实现 hash 是静默失效的经典来源。
    """
    from app.account_runner import account_env
    from app.config import load_settings, load_task
    from app.history import History
    from app.main import _message_id

    try:
        with account_env(
            PROJECT_ROOT / account.env_file,
            defaults={"ARTIFACTS_DIR": f"artifacts/{account.id}"},
        ):
            settings = load_settings(None)
            task = load_task(settings)
            history = History(settings.artifacts_dir / "history.json")
            run_date = history.run_date(task.timezone)

            for target in task.targets:
                for index, message in enumerate(target.messages):
                    key = history.key(task.task_id, run_date, target.name, _message_id(index, message))
                    if not history.contains(key):
                        return True
        return False
    except Exception as exc:
        print(f"账号 {account.id}: 无法判断当天是否已完成（{exc}），照常运行。", file=sys.stderr)
        return True


async def amain(dry_run: bool) -> int:
    # 运行标记：必须写在**任何浏览器动作之前**，且必须写。
    # 面板靠它区分「卡在浏览器启动」与「这一时刻根本没触发」—— 两者在日志里
    # 都是零记录，只靠后面的识别行无法分辨（2026-09-20 21:00 那次就是卡死）。
    _append_scan_log([f"[run] 开始（pid={os.getpid()}，dry_run={dry_run}）"])

    # 父进程自己的日志（artifacts/run.log）。识别/调度阶段的异常文本可能含好友真名，
    # 统一走 LOGGER；发送阶段进入账号后会用该账号的 aliases 重新配置。
    from app.main import _configure_logging

    _configure_logging(Path("artifacts"), label="spark", reset=True)

    accounts = load_accounts()
    if accounts is None:
        print("没有 config/accounts.json，本脚本要求多账号模式；请先配置。")
        return 2
    if not accounts:
        print("没有启用任何账号，本次任务跳过")
        return 0

    # 补跑早退：当天已完成的账号逐个跳过，一个浏览器都不开。
    # 放在登录态检查之前，因为那道检查本身就要开浏览器读昵称，比早退贵得多。
    # 必须**按账号**而不是「全部完成才早退」：2026-09-27 的教训是 account1 21:00
    # 就跑完了，22:00 的补跑仍把它送进发送流程，它的浏览器一挂，account2 的补跑窗口
    # 就没了。dry-run 不早退 —— 用户显式要诊断时应该拿到完整输出。
    if not dry_run:
        pending = []
        skipped_ids: list[str] = []
        for account in accounts:
            if account_run_pending(account):
                pending.append(account)
            else:
                skipped_ids.append(account.id)
        if not pending:
            line = f"[跳过] 当天目标已全部处理完成，不开浏览器。"
            _append_scan_log([line])
            print(line)
            return 0
        if skipped_ids:
            # 刻意不用 [跳过] 前缀：面板按它判定「整个 tick 早退」，
            # 而这行只表示单个账号被跳过，本 tick 还要跑其它账号。
            line = f"[跳过账号] {'、'.join(skipped_ids)} 当天已完成，本次不跑。"
            _append_scan_log([line])
            print(line)
        accounts = pending

    # 发送前的两道登录态检查。都只在真的可能要发送时才有意义，
    # 所以放在 dry-run 也照跑——dry-run 正是用来提前暴露这个问题的。
    problem = check_storage_state_files(accounts)
    if problem:
        _append_scan_log([f"[拒绝发送] {problem}"])
        print(problem, file=sys.stderr)
        return 1

    problem = await check_accounts_distinct(accounts)
    if problem:
        _append_scan_log([f"[拒绝发送] {problem}"])
        print(problem, file=sys.stderr)
        return 1

    all_logs: list[str] = []
    planned: list[tuple[object, ScanOutcome]] = []
    for account in accounts:
        try:
            outcome = await _scan_account_bounded(account)
        except Exception as exc:
            # 单个账号失败（登录失效、环境文件缺失、页面改版…）只隔离该账号，
            # 不拖垮其它账号——否则 account1 没扫码会让 account2 永远不发。
            all_logs.append(f"[{account.id}] 识别失败，本账号跳过：{exc}")
            LOGGER.warning("账号 %s 识别失败，跳过该账号：%s", account.id, exc)
            continue
        all_logs.extend(outcome.logs)
        all_logs.append(
            f"[{account.id}] 识别到 {len(outcome.identified)} 个火花好友: "
            + ", ".join(outcome.identified)
        )
        planned.append((account, outcome))

    if not planned:
        _append_scan_log(all_logs)
        print("没有任何账号识别成功，本次不发送。", file=sys.stderr)
        return 1

    # 策略层：名单读不出来就**不发**。roster.json 是「谁不能收到消息」的最后一道闸，
    # 它坏了还照发 = 把用户明确排除的人又发一遍；宁可今晚空跑（宁漏勿错）。
    try:
        roster = load_roster(PROJECT_ROOT, strict=True)
    except RosterError as exc:
        all_logs.append(f"[拒绝发送] 名单策略读不出来：{exc}")
        _append_scan_log(all_logs)
        print(f"名单策略读不出来：{exc}", file=sys.stderr)
        return 1

    # 生效名单 = (识别结果 ∪ 人工常驻) − 排除。说明行攒好一起落 scan log，别刷两遍。
    effective_plan: list[tuple[object, ScanOutcome, list[str]]] = []
    for account, outcome in planned:
        names, notes = effective(outcome.identified, roster.get(account.id), outcome.legacy_excluded)
        all_logs.extend(f"[{account.id}] {note}" for note in notes)
        if not names:
            all_logs.append(f"[{account.id}] 排除后没有可发送的人，保留旧名单并跳过本账号")
            continue
        effective_plan.append((account, outcome, names))

    _append_scan_log(all_logs)

    if not effective_plan:
        print("没有任何账号产出可发送名单，本次不发送。", file=sys.stderr)
        return 1

    # 只为识别成功的账号刷新名单（不重复抓取，用上一步的结果）。
    for account, outcome, names in effective_plan:
        task_path = PROJECT_ROOT / "config" / "tasks" / f"{account.id}.json"
        write_task_config(task_path, names)
        write_scan_snapshot(PROJECT_ROOT, account, outcome)
        print(f"账号 {account.id}: {len(names)} 个火花好友 -> {task_path.name}")
        for name in names:
            print(f"  - {name}")

    if dry_run:
        print("\n--dry-run：走完整发送链路，但不实际发消息。")

    # 逐账号发送：只跑识别成功的账号，沿用上游的串行 + 失败隔离语义。
    return await _send_accounts([account for account, _, _ in effective_plan], dry_run=dry_run)


async def _send_accounts(accounts, dry_run: bool = False) -> int:
    """按账号串行发送（每账号一个独立子进程，超时 kill 进程组）。

    只遍历本脚本筛过的账号，从而跳过识别失败的账号；子进程内部复用上游的
    account_env / run_lock / run 原语，退出码语义与原来的 code 一致。
    """
    from app.main import _configure_logging

    summary: list[tuple[str, str]] = []
    extra = ["--dry-run"] if dry_run else []
    for account in accounts:
        # 父进程自己的告警落到该账号的 run.log（子进程会往同一个文件追加）。
        _configure_logging(Path("artifacts") / account.id, label=account.id, reset=True)
        try:
            code, out, err = await asyncio.to_thread(
                _run_worker, "send", account.id, SEND_TIMEOUT_SECONDS, extra
            )
            if code == 0:
                summary.append((account.id, "success"))
            else:
                summary.append((account.id, "failed"))
                # 不把子进程 stderr 原文抄进父进程日志：那是脱敏前的文本，可能带好友真名。
                # 失败原因看 artifacts/<id>/run.log（子进程写、带别名脱敏）或 journald。
                LOGGER.warning(
                    "账号 %s 发送失败（exit=%s），原因见 artifacts/%s/run.log",
                    account.id,
                    code,
                    account.id,
                )
        except Exception as exc:
            summary.append((account.id, "failed"))
            LOGGER.warning("账号 %s 发送失败：%s", account.id, exc)

    for account_id, status in summary:
        print(f"[{account_id}] {status}")
    return 1 if any(s != "success" for _, s in summary) else 0


def main() -> int:
    # 好友名含 emoji 时，Windows 默认 GBK 控制台会让 print 抛 UnicodeEncodeError，
    # 因此先统一标准输出为 UTF-8（与 list_friends.py 同一处理）。
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    parser = argparse.ArgumentParser(description="抖音自动续火花（动态名单）")
    parser.add_argument("--dry-run", action="store_true", help="只识别火花好友，不发送")
    args = parser.parse_args()
    return asyncio.run(amain(args.dry_run))


if __name__ == "__main__":
    raise SystemExit(main())