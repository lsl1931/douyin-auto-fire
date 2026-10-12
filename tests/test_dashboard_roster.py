"""C4/C5 回归：面板的名单展示与写操作。

HTTP 用例真的起一个 ThreadingHTTPServer（绑 127.0.0.1 随机端口），走完整的
「GET 取 nonce → POST 表单 → 跟随重定向读 flash」链路 —— 这层是 nonce / digest /
原子写三块积木真正咬合的地方，绕过它测等于没测。
"""
from __future__ import annotations

import json
import re
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
for extra in (str(REPO_ROOT), str(REPO_ROOT / "scripts")):
    if extra not in sys.path:
        sys.path.insert(0, extra)

import dashboard  # noqa: E402
from app.roster import load_roster, roster_digest, roster_path  # noqa: E402


NONCE_RE = re.compile(r'name="nonce" value="([^"]+)"')


def _project(tmp_path: Path, name: str = "甲") -> Path:
    (tmp_path / "config" / "tasks").mkdir(parents=True, exist_ok=True)
    (tmp_path / "artifacts" / "account1").mkdir(parents=True, exist_ok=True)
    (tmp_path / "config" / "accounts.json").write_text(
        json.dumps({"accounts": [{"id": "account1", "enabled": True, "env_file": ".env.account1"}]}),
        encoding="utf-8",
    )
    (tmp_path / "config" / "tasks" / "account1.json").write_text(
        json.dumps(
            {
                "timezone": "Asia/Shanghai",
                "task_id": "daily-streak",
                "targets": [{"name": name, "messages": [{"type": "douyin_sticker", "sticker": "续火花"}]}],
                "prevent_duplicates": True,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    (tmp_path / "artifacts" / "account1" / "scan.json").write_text(
        json.dumps(
            {
                "v": 2,
                "ts": "2026-10-12T21:00:38+08:00",
                "account": "account1",
                "roster": [
                    {"name": "甲", "reason": "第二行='3'", "duplicate": False},
                    {"name": "乙", "reason": "第二行='9'", "duplicate": True},
                ],
                "identified": ["甲", "乙"],
                "excluded_env": [],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return tmp_path


@pytest.fixture()
def panel(tmp_path: Path):
    root = _project(tmp_path)
    dashboard.Handler.root = root
    server = ThreadingHTTPServer(("127.0.0.1", 0), dashboard.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        yield root, base
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _get(base: str, path: str = "/") -> str:
    with urllib.request.urlopen(base + path, timeout=10) as response:
        return response.read().decode("utf-8")


def _post(base: str, path: str, fields: dict) -> str:
    data = urllib.parse.urlencode(fields).encode("utf-8")
    request = urllib.request.Request(base + path, data=data, method="POST")
    with urllib.request.urlopen(request, timeout=10) as response:      # urllib 自动跟随 303
        return response.read().decode("utf-8")


def _nonce(html: str) -> str:
    match = NONCE_RE.search(html)
    assert match, "页面里没有 nonce，表单没法提交"
    return match.group(1)


# ── 展示（C4） ───────────────────────────────────────────────────────────────

def test_card_shows_three_groups_conflict_and_effective_preview(panel) -> None:
    root, base = panel
    dashboard.set_entry(root, "account1", "always", "丁", note="没识别到也要发")
    dashboard.set_entry(root, "account1", "exclude", "丙", reason="不想发")

    html = _get(base)

    assert "自动识别 (2)" in html
    assert "人工常驻 (1)" in html
    assert "已排除 (1)" in html
    assert "同名冲突" in html and "乙" in html          # duplicate=True 要被点出来
    assert "本次生效 <b>3</b> 人" in html                # 识别到 甲/乙，再加人工常驻 丁
    assert "名单变更记录" in html
    assert "/roster/exclude" in html and "/roster/always" in html


def test_policy_error_is_shown_as_warning_not_500(panel) -> None:
    root, base = panel
    roster_path(root).write_text("{ 这不是 JSON", encoding="utf-8")

    html = _get(base)

    assert "名单文件读不出来" in html
    assert "自动识别" in html                            # 其余部分照常渲染


def test_panel_imports_stay_stdlib_plus_roster() -> None:
    """面板自述「单文件、纯标准库」—— 这条用例守住它，别把 playwright 拖进来。"""
    source = (REPO_ROOT / "scripts" / "dashboard.py").read_text(encoding="utf-8")
    modules = set(re.findall(r"^(?:import|from)\s+([A-Za-z_][\w.]*)", source, re.MULTILINE))
    assert "app.roster" in modules
    for name in modules:
        top = name.split(".")[0]
        assert top in sys.stdlib_module_names or name.startswith("app.roster"), f"面板引入了非标准库依赖：{name}"


# ── 写操作（C5） ─────────────────────────────────────────────────────────────

def test_roundtrip_exclude_then_restore(panel) -> None:
    root, base = panel
    digest = roster_digest(root)

    html = _post(base, "/roster/exclude", {"nonce": _nonce(_get(base)), "digest": digest, "id": "account1", "name": "乙"})
    assert "已把「乙」加入排除名单" in html
    assert load_roster(root, strict=True).get("account1").exclude_names() == {"乙"}

    html = _post(base, "/roster/restore", {"nonce": _nonce(html), "digest": roster_digest(root), "id": "account1", "name": "乙"})
    assert "已把「乙」移出" in html
    assert load_roster(root, strict=True).get("account1").exclude_names() == set()


def test_nonce_is_single_use(panel) -> None:
    root, base = panel
    nonce = _nonce(_get(base))

    first = _post(base, "/roster/always", {"nonce": nonce, "digest": roster_digest(root), "id": "account1", "name": "甲甲"})
    assert "加入常驻名单" in first

    second = _post(base, "/roster/always", {"nonce": nonce, "digest": roster_digest(root), "id": "account1", "name": "乙乙"})
    assert "表单已过期" in second
    assert "乙乙" not in load_roster(root, strict=True).get("account1").always_names()


def test_stale_digest_is_rejected_with_human_message(panel) -> None:
    root, base = panel
    dashboard.set_entry(root, "account1", "exclude", "丙")     # 先让 roster.json 存在
    stale = roster_digest(root)
    dashboard.set_entry(root, "account1", "exclude", "丁")     # 模拟另一个标签页又改了一次

    html = _post(base, "/roster/always", {"nonce": _nonce(_get(base)), "digest": stale, "id": "account1", "name": "戊"})

    assert "被改动过" in html
    assert "戊" not in load_roster(root, strict=True).get("account1").always_names()
    assert load_roster(root, strict=True).get("account1").exclude_names() == {"丙", "丁"}


def test_duplicate_and_invalid_names_are_reported(panel) -> None:
    root, base = panel
    dashboard.set_entry(root, "account1", "exclude", "丙")

    dup = _post(base, "/roster/exclude", {"nonce": _nonce(_get(base)), "digest": roster_digest(root), "id": "account1", "name": "丙"})
    assert "已经在排除名单里了" in dup

    empty = _post(base, "/roster/exclude", {"nonce": _nonce(_get(base)), "digest": roster_digest(root), "id": "account1", "name": "  "})
    assert "昵称不能为空" in empty

    too_long = _post(base, "/roster/exclude", {"nonce": _nonce(_get(base)), "digest": roster_digest(root), "id": "account1", "name": "长" * 65})
    assert "不能超过 64 个字符" in too_long


def test_unknown_roster_route_is_404(panel) -> None:
    root, base = panel
    assert _get(base, "/healthz") == "ok"
    with pytest.raises(urllib.error.HTTPError) as excinfo:
        _post(base, "/roster/nonsense", {"nonce": _nonce(_get(base)), "id": "account1", "name": "甲"})
    assert excinfo.value.code == 404


def test_roster_write_never_touches_tasks_or_artifacts(panel) -> None:
    """面板写名单只能碰 config/roster.json —— tasks 归 run_spark，artifacts 只读。"""
    root, base = panel
    task = root / "config" / "tasks" / "account1.json"
    snapshot = root / "artifacts" / "account1" / "scan.json"
    before = (task.read_bytes(), snapshot.read_bytes())

    _post(base, "/roster/always", {"nonce": _nonce(_get(base)), "digest": roster_digest(root), "id": "account1", "name": "新来的"})

    assert (task.read_bytes(), snapshot.read_bytes()) == before
    assert roster_path(root).is_file()


def test_audit_records_client_and_action(panel) -> None:
    root, base = panel
    _post(base, "/roster/exclude", {"nonce": _nonce(_get(base)), "digest": roster_digest(root), "id": "account1", "name": "丙"})

    from app.roster import read_audit

    records = read_audit(root, limit=5)
    assert records and records[-1]["action"] == "add" and records[-1]["kind"] == "exclude"
    assert records[-1]["actor"].startswith("panel:")      # 记下是谁在哪个地址点的


def test_roster_writes_work_through_basic_auth(panel, monkeypatch) -> None:
    """生产里面板带 PANEL_TOKEN，浏览器靠 HTTP Basic 带凭据 —— 表单必须照常能提交。

    （面板不认 ?token=，这是既有行为；新加的名单表单沿用同一套机制。）
    """
    import base64

    root, base = panel
    monkeypatch.setenv("PANEL_TOKEN", "s3cret")
    auth = {"Authorization": "Basic " + base64.b64encode(b":s3cret").decode()}

    with pytest.raises(urllib.error.HTTPError) as excinfo:
        _post(base, "/roster/always", {"nonce": "x", "digest": "", "id": "account1", "name": "甲"})
    assert excinfo.value.code == 401

    request = urllib.request.Request(base + "/", headers=auth)
    with urllib.request.urlopen(request, timeout=10) as response:
        nonce = _nonce(response.read().decode("utf-8"))

    data = urllib.parse.urlencode(
        {"nonce": nonce, "digest": roster_digest(root), "id": "account1", "name": "常驻甲"}
    ).encode("utf-8")
    request = urllib.request.Request(base + "/roster/always", data=data, method="POST", headers=auth)
    with urllib.request.urlopen(request, timeout=10) as response:
        assert "加入常驻名单" in response.read().decode("utf-8")
    assert load_roster(root, strict=True).get("account1").always_names() == {"常驻甲"}
