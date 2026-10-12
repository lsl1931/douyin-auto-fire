"""策略层（app/roster.py）的单元测试。

重点守三件事：
  1. 空策略 + EXCLUDED_FRIENDS 的行为必须与改造前**逐元素一致**（灰度上线的前提）；
  2. exclude 永远赢，always 只追加、不改顺序（tasks 的 diff 才最小）；
  3. 名称原样保存（不做 NFKC），否则发送阶段按昵称定位会失配。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
for extra in (str(REPO_ROOT), str(REPO_ROOT / "scripts")):
    if extra not in sys.path:
        sys.path.insert(0, extra)

from app.roster import (  # noqa: E402
    AccountRoster,
    Entry,
    Roster,
    RosterError,
    append_audit,
    effective,
    import_legacy,
    load_roster,
    read_audit,
    remove_entry,
    roster_digest,
    roster_path,
    roster_problem,
    save_roster,
    set_entry,
    validate_name,
)


# ── effective()：生效名单计算 ────────────────────────────────────────────────

def test_empty_roster_and_no_legacy_equals_pure_scan() -> None:
    """没策略、没环境变量 ⇒ 名单就是识别结果本身，顺序不变。"""
    names, notes = effective(["A", "B", "C"], AccountRoster(), ())
    assert names == ["A", "B", "C"]
    assert notes == []


def test_empty_roster_with_legacy_excludes_matches_old_behavior() -> None:
    """回归保护：空 roster + EXCLUDED_FRIENDS == 改造前 scan_account() 的输出。"""
    scan = ["X", "Y", "Z"]
    legacy = {"X"}
    names, notes = effective(scan, AccountRoster(), legacy)
    assert names == [name for name in scan if name not in legacy]
    # 环境变量命中的行由识别阶段记录（带判定依据），这里刻意不重复刷屏。
    assert notes == []


def test_exclude_beats_always_and_reports_conflict() -> None:
    """同一个人同时在两侧 ⇒ 不发，且必须留下冲突说明。"""
    account = AccountRoster(
        always=[Entry(name="张三")],
        exclude=[Entry(name="张三", reason="同名冲突")],
    )
    names, notes = effective(["张三", "李四"], account, ())
    assert names == ["李四"]
    assert any("策略冲突" in line and "张三" in line for line in notes)


def test_always_is_appended_after_scan_and_scan_order_is_preserved() -> None:
    """关键不变量：always 追加在末尾，识别顺序原样保留 —— tasks 的 diff 才最小。"""
    account = AccountRoster(
        always=[
            Entry(name="人工乙", added_at="2026-10-02T00:00:00+08:00"),
            Entry(name="人工甲", added_at="2026-10-01T00:00:00+08:00"),
        ]
    )
    names, notes = effective(["识别一", "识别二"], account, ())
    assert names == ["识别一", "识别二", "人工甲", "人工乙"]      # always 内部按 added_at 稳定排序
    assert sum(1 for line in notes if "人工保留" in line) == 2


def test_always_in_scan_uses_dom_name_verbatim() -> None:
    """人工常驻的人如果本次被识别到，写进 tasks 的必须是 DOM 里的原名。"""
    account = AccountRoster(always=[Entry(name="某人")])       # 用户手输，无空格
    names, notes = effective(["某人 "], account, ())           # DOM 带了尾空格
    assert names == ["某人 "]
    assert not any("人工保留" in line for line in notes)


def test_exclude_hits_are_reported_once_and_dedup_scan() -> None:
    account = AccountRoster(exclude=[Entry(name="B", reason="不想发")])
    names, notes = effective(["A", "B", "A"], account, ())
    assert names == ["A"]
    assert notes == ["[已排除] B（名单排除）"]


def test_legacy_exclude_is_not_reported_twice() -> None:
    """LEGACY 命中不重复记录 —— 识别阶段已经写过带判定依据的行。"""
    names, notes = effective(["A", "B"], AccountRoster(), {"B"})
    assert names == ["A"]
    assert notes == []


@pytest.mark.parametrize(
    "name",
    ["带,逗号", '带"引号"', "😈魔丸", "带 空格 的名字", "全角ＡＢＣ", "带'单引号'"],
)
def test_awkward_names_survive_roundtrip(tmp_path: Path, name: str) -> None:
    """昵称里带逗号/引号/emoji/全角都能存能读，且**原样**参与计算。"""
    set_entry(tmp_path, "account1", "exclude", name, reason="测试")
    loaded = load_roster(tmp_path, strict=True)
    assert loaded.get("account1").exclude_names() == {name}
    names, _ = effective([name, "别人"], loaded.get("account1"), ())
    assert names == ["别人"]


def test_full_width_is_not_normalized() -> None:
    """NFKC 会把全角昵称改成半角，导致按昵称定位不到人 —— 明确禁止归一化。"""
    assert validate_name("  ＡＢＣ  ") == "ＡＢＣ"
    assert "ＡＢＣ" != "ABC"


# ── 校验 ─────────────────────────────────────────────────────────────────────

def test_validate_name_rejects_empty_too_long_and_multiline() -> None:
    for bad in ("", "   ", "a" * 65, "换\n行"):
        with pytest.raises(RosterError):
            validate_name(bad)


# ── 读写与并发 ───────────────────────────────────────────────────────────────

def test_load_missing_roster_is_empty_not_error(tmp_path: Path) -> None:
    roster = load_roster(tmp_path, strict=True)
    assert isinstance(roster, Roster)
    assert roster.is_empty()
    assert roster_problem(tmp_path) is None


def test_corrupt_roster_is_strict_for_runner_lenient_for_panel(tmp_path: Path) -> None:
    roster_path(tmp_path).parent.mkdir(parents=True, exist_ok=True)
    roster_path(tmp_path).write_text("{ 这不是 JSON", encoding="utf-8")

    with pytest.raises(RosterError):
        load_roster(tmp_path, strict=True)          # run_spark：宁漏勿错，拒绝发送
    assert load_roster(tmp_path, strict=False).is_empty()   # 面板：别 500，给横幅
    assert roster_problem(tmp_path)


def test_structural_error_reports_path(tmp_path: Path) -> None:
    roster_path(tmp_path).parent.mkdir(parents=True, exist_ok=True)
    roster_path(tmp_path).write_text(json.dumps({"version": 1, "accounts": []}), encoding="utf-8")
    with pytest.raises(RosterError, match="accounts"):
        load_roster(tmp_path, strict=True)


def test_save_is_atomic_cas_guarded_and_private(tmp_path: Path) -> None:
    set_entry(tmp_path, "account1", "always", "张三")
    before = roster_digest(tmp_path)

    roster = load_roster(tmp_path, strict=True)
    roster.get("account1").always.append(Entry(name="李四"))
    with pytest.raises(RosterError, match="被改动过"):
        save_roster(tmp_path, roster, expect_digest="过期的摘要")     # CAS 失败
    assert roster_digest(tmp_path) == before                          # 文件必须没被动过

    save_roster(tmp_path, roster, expect_digest=before)               # CAS 正确则落盘
    assert roster_digest(tmp_path) != before
    assert (roster_path(tmp_path).stat().st_mode & 0o777) == 0o600    # 真实昵称，600
    assert load_roster(tmp_path, strict=True).get("account1").always_names() == {"张三", "李四"}


def test_save_leaves_no_temp_files_behind(tmp_path: Path) -> None:
    set_entry(tmp_path, "account1", "exclude", "某人")
    leftovers = [p.name for p in roster_path(tmp_path).parent.iterdir() if p.name.endswith(".tmp")]
    assert leftovers == []


def test_serialization_is_stable_sorted(tmp_path: Path) -> None:
    set_entry(tmp_path, "account2", "exclude", "b")
    set_entry(tmp_path, "account2", "exclude", "a")
    set_entry(tmp_path, "account1", "always", "c")
    payload = json.loads(roster_path(tmp_path).read_text(encoding="utf-8"))
    assert list(payload["accounts"]) == ["account1", "account2"]           # 账号按 id 排序
    assert [item["name"] for item in payload["accounts"]["account2"]["exclude"]] == ["a", "b"]
    assert payload["version"] == 1


# ── 变更入口 ─────────────────────────────────────────────────────────────────

def test_set_entry_rejects_duplicate_instead_of_silently_overwriting(tmp_path: Path) -> None:
    set_entry(tmp_path, "account1", "always", "张三")
    with pytest.raises(RosterError, match="已经在常驻名单里"):
        set_entry(tmp_path, "account1", "always", "张三")


def test_remove_entry_clears_both_sides_and_reports_missing(tmp_path: Path) -> None:
    set_entry(tmp_path, "account1", "always", "张三")
    set_entry(tmp_path, "account1", "exclude", "张三")
    remove_entry(tmp_path, "account1", "张三")
    account = load_roster(tmp_path, strict=True).get("account1")
    assert account.always_names() == set() and account.exclude_names() == set()
    with pytest.raises(RosterError, match="不在名单里"):
        remove_entry(tmp_path, "account1", "张三")


def test_import_legacy_is_idempotent(tmp_path: Path) -> None:
    assert import_legacy(tmp_path, "account1", ["甲", "乙", ""], reason="迁移") == 2
    assert import_legacy(tmp_path, "account1", ["甲", "乙"], reason="迁移") == 0
    account = load_roster(tmp_path, strict=True).get("account1")
    assert account.exclude_names() == {"甲", "乙"}
    assert {entry.reason for entry in account.exclude} == {"迁移"}


def test_audit_log_records_who_did_what(tmp_path: Path) -> None:
    set_entry(tmp_path, "account1", "exclude", "某人", reason="同名冲突")
    remove_entry(tmp_path, "account1", "某人")
    append_audit(tmp_path, {"action": "manual", "actor": "tester"})
    records = read_audit(tmp_path, limit=10)
    assert [record["action"] for record in records] == ["add", "remove", "manual"]
    assert records[0]["account"] == "account1" and records[0]["kind"] == "exclude"
    assert records[0]["actor"] == "panel" and records[2]["actor"] == "tester"


def test_audit_survives_unwritable_root(tmp_path: Path) -> None:
    """审计写不进去也不能让主流程炸。"""
    append_audit(tmp_path / "不存在的设备" / "x", {"action": "noop"})
