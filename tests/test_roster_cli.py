"""C6 回归：名单 CLI（scripts/roster.py），重点是 EXCLUDED_FRIENDS 的迁移路径。

CLI 是面板连不上时的兜底入口，也是把历史遗留的环境变量名单搬进 roster.json 的唯一通道，
所以这里既测「写对了没」，也测 dry-run 真的什么都不写。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
for extra in (str(REPO_ROOT), str(REPO_ROOT / "scripts")):
    if extra not in sys.path:
        sys.path.insert(0, extra)

import roster as roster_cli  # noqa: E402  （scripts/roster.py；别和 app.roster 搞混）
from app.roster import load_roster, roster_path  # noqa: E402


def _project(tmp_path: Path, excluded: str = "张三,李四") -> Path:
    (tmp_path / "config" / "tasks").mkdir(parents=True, exist_ok=True)
    (tmp_path / "config" / "accounts.json").write_text(
        json.dumps({"accounts": [{"id": "account1", "enabled": True, "env_file": ".env.account1"}]}),
        encoding="utf-8",
    )
    (tmp_path / ".env.account1").write_text(
        f"TASK_CONFIG=config/tasks/account1.json\nEXCLUDED_FRIENDS={excluded}\n", encoding="utf-8"
    )
    return tmp_path


def _snapshot(root: Path, names: list[str]) -> None:
    (root / "artifacts" / "account1").mkdir(parents=True, exist_ok=True)
    (root / "artifacts" / "account1" / "scan.json").write_text(
        json.dumps(
            {
                "v": 2,
                "ts": "2026-10-12T21:00:38+08:00",
                "account": "account1",
                "roster": [{"name": n, "reason": "第二行='3'", "duplicate": False} for n in names],
                "identified": names,
                "excluded_env": [],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )


def test_import_env_dry_run_writes_nothing_then_migrates_idempotently(tmp_path, monkeypatch, capsys) -> None:
    root = _project(tmp_path)
    monkeypatch.setattr(roster_cli, "PROJECT_ROOT", root)

    assert roster_cli.main(["import-env", "--dry-run"]) == 0
    assert not roster_path(root).exists(), "dry-run 绝不能落盘"
    assert "张三" in capsys.readouterr().out

    assert roster_cli.main(["import-env"]) == 0
    account = load_roster(root, strict=True).get("account1")
    assert account.exclude_names() == {"张三", "李四"}
    assert {entry.reason for entry in account.exclude} == {"从 EXCLUDED_FRIENDS 迁移"}

    assert roster_cli.main(["import-env"]) == 0          # 再跑一次不重复添加
    assert len(load_roster(root, strict=True).get("account1").exclude) == 2


def test_import_env_handles_quoted_and_spaced_values(tmp_path, monkeypatch) -> None:
    """老 env 文件常有引号/多余空格/中文逗号 —— 迁移必须比运行时更宽容。

    （带逗号的昵称在旧格式里本来就存不下，这不是迁移要解决的问题，而是当初改用
    roster.json 的理由之一。）
    """
    root = _project(tmp_path, excluded='"甲甲"， 乙乙 , 😈魔丸 ')
    monkeypatch.setattr(roster_cli, "PROJECT_ROOT", root)

    assert roster_cli.main(["import-env"]) == 0

    names = load_roster(root, strict=True).get("account1").exclude_names()
    assert names == {"甲甲", "乙乙", "😈魔丸"}


def test_cli_add_exclude_restore_and_list(tmp_path, monkeypatch, capsys) -> None:
    root = _project(tmp_path, excluded="")
    monkeypatch.setattr(roster_cli, "PROJECT_ROOT", root)

    assert roster_cli.main(["add", "--account", "account1", "--name", "常驻甲"]) == 0
    assert roster_cli.main(["exclude", "--account", "account1", "--name", "王五", "--reason", "同名冲突"]) == 0
    assert roster_cli.main(["list"]) == 0
    out = capsys.readouterr().out
    assert "常驻甲" in out and "王五" in out and "同名冲突" in out
    assert "无记录" in out                       # 还没有 scan.json

    assert roster_cli.main(["restore", "--account", "account1", "--name", "王五", "--kind", "exclude"]) == 0
    assert load_roster(root, strict=True).get("account1").exclude_names() == set()
    assert load_roster(root, strict=True).get("account1").always_names() == {"常驻甲"}


def test_effective_matches_shared_logic(tmp_path, monkeypatch, capsys) -> None:
    root = _project(tmp_path, excluded="")
    monkeypatch.setattr(roster_cli, "PROJECT_ROOT", root)
    _snapshot(root, ["张三", "王五"])
    roster_cli.main(["exclude", "--account", "account1", "--name", "王五", "--reason", "不想发"])
    roster_cli.main(["add", "--account", "account1", "--name", "赵六"])
    capsys.readouterr()

    assert roster_cli.main(["effective", "--account", "account1"]) == 0

    lines = capsys.readouterr().out.splitlines()
    assert "本次生效 2 人" in lines[0]
    assert "张三" in lines[0] and "赵六" in lines[0] and "王五" not in lines[0]
    assert any("人工保留" in line for line in lines[1:])


def test_unknown_account_and_broken_file_return_nonzero(tmp_path, monkeypatch, capsys) -> None:
    root = _project(tmp_path)
    monkeypatch.setattr(roster_cli, "PROJECT_ROOT", root)

    assert roster_cli.main(["exclude", "--account", "account9", "--name", "张三"]) == 1
    assert "不在 accounts.json" in capsys.readouterr().err

    roster_path(root).parent.mkdir(parents=True, exist_ok=True)
    roster_path(root).write_text("{ 这不是 JSON", encoding="utf-8")
    assert roster_cli.main(["exclude", "--account", "account1", "--name", "张三"]) == 1
    assert "错误：" in capsys.readouterr().err
