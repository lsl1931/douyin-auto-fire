"""C2/C3 回归：worker 协议 v2、策略层接线、扫描快照，以及那条最容易踩的日志耦合。

不打开真实浏览器：识别阶段被替换成假的 ScanOutcome，发送阶段被替换成假的记录器。
"""
from __future__ import annotations

import json
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
for extra in (str(REPO_ROOT), str(REPO_ROOT / "scripts")):
    if extra not in sys.path:
        sys.path.insert(0, extra)

import dashboard  # noqa: E402  （面板必须能被 import：它只依赖标准库 + app.roster）
import run_spark  # noqa: E402
from app.accounts import Account  # noqa: E402
from app.roster import AccountRoster, Entry, Roster, effective, save_roster  # noqa: E402


# ── worker 协议 ──────────────────────────────────────────────────────────────

def test_v1_payload_is_still_understood() -> None:
    """灰度期新旧混跑：老 worker 只回 friends/logs，父进程不能炸。"""
    outcome = run_spark.parse_scan_payload({"friends": ["A", "B"], "logs": ["ok"]})

    assert outcome.friends == ["A", "B"]
    assert outcome.identified == ["A", "B"]          # v1 没有 identified，回退成 friends
    assert outcome.legacy_excluded == set()
    assert [item["name"] for item in outcome.detail] == ["A", "B"]
    assert outcome.logs == ["ok"]


def test_v2_payload_carries_detail_and_env_exclusions() -> None:
    payload = {
        "v": 2,
        "friends": ["A"],
        "identified": ["A", "B"],
        "roster": [
            {"name": "A", "reason": "第二行='3'", "duplicate": False},
            {"name": "B", "reason": "第二行='9'", "duplicate": True},
        ],
        "excluded": ["B"],
        "logs": ["捕获 3 个会话"],
    }

    outcome = run_spark.parse_scan_payload(payload)

    assert outcome.friends == ["A"]
    assert outcome.identified == ["A", "B"]
    assert outcome.legacy_excluded == {"B"}
    assert outcome.detail[1]["duplicate"] is True


def test_worker_scan_payload_shape_is_v2(monkeypatch, tmp_path: Path) -> None:
    """account_worker._scan 的 stdout 契约：v2 且带 identified/roster/excluded。"""
    import account_worker

    async def fake_detail(account):
        return run_spark.ScanOutcome(
            friends=["A"],
            identified=["A", "B"],
            detail=[{"name": "A", "reason": "第二行='3'", "duplicate": False}],
            legacy_excluded={"B"},
            logs=["x"],
        )

    monkeypatch.setattr(run_spark, "scan_account_detail", fake_detail)
    account = Account(id="account1", enabled=True, env_file=Path(".env.account1"))

    import asyncio

    payload = asyncio.run(account_worker._scan(account))

    assert payload["v"] == 2
    assert payload["friends"] == ["A"]
    assert payload["identified"] == ["A", "B"]
    assert payload["excluded"] == ["B"]
    assert payload["roster"][0]["name"] == "A"


# ── 识别阶段 ─────────────────────────────────────────────────────────────────

class _FakePage:
    async def wait_for_timeout(self, ms: int) -> None:
        return None


class _FakeSession:
    page = _FakePage()


def _patch_browser(monkeypatch, chats: list[dict]) -> None:
    @asynccontextmanager
    async def fake_open_douyin(settings):
        yield _FakeSession()

    async def fake_fetch_chats(page):
        return chats

    monkeypatch.setattr(run_spark, "open_douyin", fake_open_douyin)
    monkeypatch.setattr(run_spark, "open_private_messages", lambda page: _noop())
    monkeypatch.setattr(run_spark, "_load_fetch_chats", lambda: fake_fetch_chats)


async def _noop() -> None:
    return None


def _make_account(root: Path, account_id: str, extra_env: str = "") -> Account:
    (root / f".env.{account_id}").write_text(
        f"DOUYIN_STORAGE_STATE=storage_state/{account_id}.json\n"
        f"TASK_CONFIG=config/tasks/{account_id}.json\n"
        f"{extra_env}",
        encoding="utf-8",
    )
    return Account(id=account_id, enabled=True, env_file=Path(f".env.{account_id}"))


@pytest.mark.asyncio
async def test_scan_detail_keeps_env_excluded_people_visible(monkeypatch, tmp_path: Path) -> None:
    """被 EXCLUDED_FRIENDS 命中的人不再「静默消失」：要在 identified/detail 里留痕。"""
    monkeypatch.setattr(run_spark, "PROJECT_ROOT", tmp_path)
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("EXCLUDED_FRIENDS", raising=False)
    _patch_browser(
        monkeypatch,
        [
            {"name": "X", "lines": ["X", "200"], "duplicate_name": False},
            {"name": "Y", "lines": ["Y", "300"], "duplicate_name": False},
            {"name": "Z", "lines": ["Z", "12:36"], "duplicate_name": False},   # 时间行 → 非火花
        ],
    )
    account = _make_account(tmp_path, "account1", "EXCLUDED_FRIENDS=X\n")

    outcome = await run_spark.scan_account_detail(account)

    assert outcome.identified == ["X", "Y"]          # 识别到的全在
    assert outcome.friends == ["Y"]                  # 旧契约：env 过滤后
    assert outcome.legacy_excluded == {"X"}
    assert [item["name"] for item in outcome.detail] == ["X", "Y"]
    assert outcome.detail[1]["reason"].startswith("第二行=")
    assert any("排除 X" in line for line in outcome.logs)

    # 兼容壳仍返回旧契约
    friends, logs = await run_spark.scan_account(account)
    assert friends == ["Y"] and logs == outcome.logs


# ── 面板的日志耦合（最容易被无声破坏的地方） ─────────────────────────────────

def test_policy_log_lines_never_match_panel_scan_re() -> None:
    """面板靠 SCAN_RE 解析「续火 X：第二行='…'」来显示火花状态。

    策略说明行（人工保留 / 已排除 / 策略冲突）一旦混进这个正则，面板上的
    「火花状态」就会显示成别的东西 —— 这条用例把它钉死。
    """
    account_roster = AccountRoster(
        always=[Entry(name="人工甲")],
        exclude=[Entry(name="被排除", reason="不想发")],
    )
    names, notes = effective(["识别一", "被排除"], account_roster, ())
    lines = [f"[account1] 续火 识别一：第二行='12'"] + [f"[account1] {note}" for note in notes]

    assert names == ["识别一", "人工甲"]
    assert notes, "用例本身要保证至少产生了一条策略说明行"
    assert dashboard.SCAN_RE.search(lines[0]), "识别行必须仍然能被面板解析"
    for line in lines[1:]:
        assert not dashboard.SCAN_RE.search(line), f"策略行混进了面板正则：{line}"
    assert dashboard.parse_spark_days(lines[1:]) == {}


# ── 扫描快照 ─────────────────────────────────────────────────────────────────

def test_write_scan_snapshot_is_atomic_and_complete(tmp_path: Path) -> None:
    outcome = run_spark.ScanOutcome(
        friends=["A"],
        identified=["A", "B"],
        detail=[
            {"name": "A", "reason": "第二行='3'", "duplicate": False},
            {"name": "B", "reason": "第二行='9'", "duplicate": True},
        ],
        legacy_excluded={"B"},
        logs=[],
    )
    account = Account(id="account1", enabled=True, env_file=Path(".env.account1"))

    path = run_spark.write_scan_snapshot(tmp_path, account, outcome)

    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["v"] == 2
    assert payload["account"] == "account1"
    assert payload["identified"] == ["A", "B"]
    assert payload["excluded_env"] == ["B"]
    assert payload["roster"][1]["duplicate"] is True
    assert payload.get("ts")
    assert not list(path.parent.glob("*.tmp")), "原子写的临时文件不能留下"


# ── amain：策略层接线（端到端，但不碰浏览器） ────────────────────────────────

def _patch_amain(monkeypatch, outcome: run_spark.ScanOutcome, account: Account):
    """把 amain 里除了「策略裁决 + 写文件」以外的部分全部替换掉。"""
    import app.main as main_module

    sent: list[list[str]] = []
    logged: list[str] = []

    monkeypatch.setattr(main_module, "_configure_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(run_spark, "_append_scan_log", lambda lines: logged.extend(lines))
    monkeypatch.setattr(run_spark, "load_accounts", lambda: [account])
    monkeypatch.setattr(run_spark, "check_storage_state_files", lambda accounts: None)

    async def fake_distinct(accounts):
        return None

    async def fake_scan(target):
        return outcome

    async def fake_send(accounts, dry_run: bool = False):
        sent.append([item.id for item in accounts])
        return 0

    monkeypatch.setattr(run_spark, "check_accounts_distinct", fake_distinct)
    monkeypatch.setattr(run_spark, "_scan_account_bounded", fake_scan)
    monkeypatch.setattr(run_spark, "_send_accounts", fake_send)
    return sent, logged


@pytest.mark.asyncio
async def test_amain_writes_effective_names_into_tasks(monkeypatch, tmp_path: Path) -> None:
    """端到端：识别 3 人 → 排除 1 人 → 常驻补 1 人 → tasks 里就是这 3 人。"""
    monkeypatch.setattr(run_spark, "PROJECT_ROOT", tmp_path)
    monkeypatch.chdir(tmp_path)
    account = Account(id="account1", enabled=True, env_file=Path(".env.account1"))
    outcome = run_spark.ScanOutcome(
        friends=["甲", "乙"],
        identified=["甲", "乙", "丙"],
        detail=[
            {"name": "甲", "reason": "第二行='3'", "duplicate": False},
            {"name": "乙", "reason": "第二行='9'", "duplicate": False},
            {"name": "丙", "reason": "第二行='20'", "duplicate": False},
        ],
        legacy_excluded=set(),
        logs=["[account1] 抓取到 3 个会话"],
    )
    save_roster(
        tmp_path,
        Roster(
            accounts={
                "account1": AccountRoster(
                    always=[Entry(name="丁", added_at="2026-10-01T00:00:00+08:00")],
                    exclude=[Entry(name="丙", reason="不想发")],
                )
            }
        ),
    )
    sent, logged = _patch_amain(monkeypatch, outcome, account)

    code = await run_spark.amain(dry_run=True)

    assert code == 0
    assert sent == [["account1"]]
    raw = json.loads((tmp_path / "config" / "tasks" / "account1.json").read_text(encoding="utf-8"))
    assert [target["name"] for target in raw["targets"]] == ["甲", "乙", "丁"]
    assert raw["prevent_duplicates"] is True
    assert (tmp_path / "artifacts" / "account1" / "scan.json").is_file()
    assert any("[已排除] 丙" in line for line in logged)
    assert any("[人工保留] 丁" in line for line in logged)


@pytest.mark.asyncio
async def test_amain_refuses_to_send_when_roster_is_broken(monkeypatch, tmp_path: Path) -> None:
    """宁漏勿错：名单读不出来就整晚不发 —— 排除名单坏掉时「多发」比「漏发」严重得多。"""
    monkeypatch.setattr(run_spark, "PROJECT_ROOT", tmp_path)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "config").mkdir(parents=True, exist_ok=True)
    (tmp_path / "config" / "roster.json").write_text("{ 这不是 JSON", encoding="utf-8")
    account = Account(id="account1", enabled=True, env_file=Path(".env.account1"))
    outcome = run_spark.ScanOutcome(
        friends=["甲"], identified=["甲"], detail=[{"name": "甲", "reason": "", "duplicate": False}],
        legacy_excluded=set(), logs=[],
    )
    sent, logged = _patch_amain(monkeypatch, outcome, account)

    code = await run_spark.amain(dry_run=True)

    assert code == 1
    assert sent == [], "名单坏了绝不能进发送流程"
    assert not (tmp_path / "config" / "tasks" / "account1.json").exists()
    assert any("[拒绝发送]" in line for line in logged)


@pytest.mark.asyncio
async def test_amain_skips_account_when_everyone_is_excluded(monkeypatch, tmp_path: Path) -> None:
    """全员被排除 ⇒ 保留旧名单、跳过该账号，而不是写一份空 targets 让发送阶段报错。"""
    monkeypatch.setattr(run_spark, "PROJECT_ROOT", tmp_path)
    monkeypatch.chdir(tmp_path)
    account = Account(id="account1", enabled=True, env_file=Path(".env.account1"))
    outcome = run_spark.ScanOutcome(
        friends=["甲"], identified=["甲"], detail=[{"name": "甲", "reason": "", "duplicate": False}],
        legacy_excluded=set(), logs=[],
    )
    save_roster(
        tmp_path,
        Roster(accounts={"account1": AccountRoster(exclude=[Entry(name="甲", reason="屏蔽")])}),
    )
    sent, logged = _patch_amain(monkeypatch, outcome, account)

    code = await run_spark.amain(dry_run=True)

    assert code == 1
    assert sent == []
    assert not (tmp_path / "config" / "tasks" / "account1.json").exists()
    assert any("保留旧名单并跳过本账号" in line for line in logged)
