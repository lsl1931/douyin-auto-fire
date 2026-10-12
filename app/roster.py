from __future__ import annotations

"""续火花名单的**策略层**（人工可管理），与机器识别结果分离。

为什么要单独一层（而不是继续用 EXCLUDED_FRIENDS 环境变量）：

  - `config/tasks/<id>.json` 每晚被 write_task_config() **整体重建**，手工编辑必然被覆盖；
  - 环境变量是逗号分隔的字符串，昵称里带逗号/引号就废，也没地方记「为什么排除」；
  - 面板需要读写这份名单，而面板的 systemd 沙箱只放开 `config/` 一个可写路径。

三层名单模型：

    策略层(人写)   config/roster.json         ← 本模块；面板独占写权
    识别层(机器写) artifacts/<id>/scan.json    ← run_spark 每次扫描落盘，面板只读
    生效层(算出来) config/tasks/<id>.json      ← run_spark 每晚由上面两层重算

生效名单 = (识别结果 ∪ always) − exclude，见 effective()。

⚠️ 两条硬约束：

1. 本模块**只允许 import 标准库**。dashboard.py 自述「单文件、纯标准库」，
   它也要 import 这里；把 playwright / python-dotenv 拖进面板进程会破坏那个前提。
2. 名称一律**原样保存，不做 Unicode 归一化**。NFKC 会把全角昵称（如 ＡＢＣ）改成半角，
   而发送阶段是按昵称在 DOM 里定位好友的 —— 归一化 = 定位不到人。只有用户输入会 strip()。
"""

import hashlib
import json
import os
import tempfile
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Iterable, Literal, Mapping, Sequence
from zoneinfo import ZoneInfo

ROSTER_VERSION = 1
MAX_NAME_LEN = 64
ROSTER_REL = Path("config") / "roster.json"
AUDIT_REL = Path("config") / "roster.history.jsonl"
AUDIT_KEEP_LINES = 1000
SPARK_TZ = "Asia/Shanghai"

Kind = Literal["always", "exclude"]


class RosterError(ValueError):
    """名单文件结构错误或写入冲突。message 会原样显示给人看，必须是人话。"""


def now_iso() -> str:
    return datetime.now(ZoneInfo(SPARK_TZ)).isoformat(timespec="seconds")


def normalize_name(name: str) -> str:
    """用户输入的名字：只去首尾空白，**不做 NFKC**（理由见模块 docstring）。"""
    return str(name or "").strip()


def validate_name(name: str) -> str:
    value = normalize_name(name)
    if not value:
        raise RosterError("昵称不能为空")
    if len(value) > MAX_NAME_LEN:
        raise RosterError(f"昵称不能超过 {MAX_NAME_LEN} 个字符")
    if any(ch in value for ch in "\r\n"):
        raise RosterError("昵称不能包含换行符")
    return value


@dataclass(frozen=True)
class Entry:
    """一条人工名单项。reason 记「为什么」，note 记补充说明。"""

    name: str
    reason: str = ""
    note: str = ""
    added_at: str | None = None


@dataclass
class AccountRoster:
    """单个账号的策略。空对象 = 不干预，行为等同旧版。"""

    always: list[Entry] = field(default_factory=list)
    exclude: list[Entry] = field(default_factory=list)
    updated_at: str | None = None

    def exclude_names(self) -> set[str]:
        return {entry.name for entry in self.exclude}

    def always_names(self) -> set[str]:
        return {entry.name for entry in self.always}


@dataclass
class Roster:
    accounts: dict[str, AccountRoster] = field(default_factory=dict)
    version: int = ROSTER_VERSION

    def get(self, account_id: str) -> AccountRoster:
        return self.accounts.get(account_id) or AccountRoster()

    def is_empty(self) -> bool:
        return not any(a.always or a.exclude for a in self.accounts.values())


# ── 路径与摘要 ───────────────────────────────────────────────────────────────

def roster_path(root: Path) -> Path:
    return root / ROSTER_REL


def audit_path(root: Path) -> Path:
    return root / AUDIT_REL


def digest(path: Path) -> str:
    """文件内容摘要，用于写入前的乐观并发校验（与面板 accounts 那套同源）。"""
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return ""


def roster_digest(root: Path) -> str:
    return digest(roster_path(root))


# ── 读写 ─────────────────────────────────────────────────────────────────────

def _entry_from_raw(raw: object, label: str) -> Entry:
    if not isinstance(raw, dict):
        raise RosterError(f"{label} 必须是对象")
    name = raw.get("name")
    if not isinstance(name, str) or not normalize_name(name):
        raise RosterError(f"{label}.name 必须是非空字符串")
    for key in ("reason", "note"):
        if key in raw and not isinstance(raw[key], str):
            raise RosterError(f"{label}.{key} 必须是字符串")
    added_at = raw.get("added_at")
    if added_at is not None and not isinstance(added_at, str):
        raise RosterError(f"{label}.added_at 必须是字符串")
    return Entry(
        name=normalize_name(name),
        reason=(raw.get("reason") or "").strip(),
        note=(raw.get("note") or "").strip(),
        added_at=added_at,
    )


def roster_from_dict(raw: object) -> Roster:
    if not isinstance(raw, dict):
        raise RosterError(f"{ROSTER_REL} 顶层必须是对象")
    version = raw.get("version", ROSTER_VERSION)
    if not isinstance(version, int) or version < 1:
        raise RosterError(f"{ROSTER_REL}.version 必须是正整数")
    accounts_raw = raw.get("accounts", {})
    if not isinstance(accounts_raw, dict):
        raise RosterError(f"{ROSTER_REL}.accounts 必须是对象")
    accounts: dict[str, AccountRoster] = {}
    for account_id, block in accounts_raw.items():
        label = f"accounts.{account_id}"
        if not isinstance(block, dict):
            raise RosterError(f"{label} 必须是对象")
        parsed = AccountRoster()
        for kind in ("always", "exclude"):
            items = block.get(kind, [])
            if items is None:
                items = []
            if not isinstance(items, list):
                raise RosterError(f"{label}.{kind} 必须是数组")
            entries = [_entry_from_raw(item, f"{label}.{kind}[{index}]") for index, item in enumerate(items)]
            names = [entry.name for entry in entries]
            if len(names) != len(set(names)):
                raise RosterError(f"{label}.{kind} 里有重复的昵称")
            setattr(parsed, kind, entries)
        updated_at = block.get("updated_at")
        if updated_at is not None and not isinstance(updated_at, str):
            raise RosterError(f"{label}.updated_at 必须是字符串")
        parsed.updated_at = updated_at
        accounts[str(account_id)] = parsed
    return Roster(accounts=accounts, version=version)


def roster_to_dict(roster: Roster) -> dict:
    """稳定序列化：账号按 id 排序、条目按名字排序 —— 手工改过的文件 diff 才最小。"""
    accounts: dict[str, dict] = {}
    for account_id in sorted(roster.accounts):
        block = roster.accounts[account_id]
        payload: dict = {}
        for kind in ("always", "exclude"):
            entries = sorted(getattr(block, kind), key=lambda entry: entry.name)
            payload[kind] = [
                {
                    "name": entry.name,
                    **({"reason": entry.reason} if entry.reason else {}),
                    **({"note": entry.note} if entry.note else {}),
                    **({"added_at": entry.added_at} if entry.added_at else {}),
                }
                for entry in entries
            ]
        if block.updated_at:
            payload["updated_at"] = block.updated_at
        accounts[account_id] = payload
    return {"version": roster.version, "accounts": accounts}


def _load(root: Path) -> tuple[Roster, str | None]:
    path = roster_path(root)
    if not path.is_file():
        return Roster(), None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return Roster(), f"{ROSTER_REL} 读不出来（{type(exc).__name__}: {exc}）"
    try:
        return roster_from_dict(raw), None
    except RosterError as exc:
        return Roster(), str(exc)


def load_roster(root: Path, strict: bool = False) -> Roster:
    """读策略层。

    文件不存在 → 空策略（= 旧行为，这是灰度上线的前提）。
    strict=True 时结构损坏直接抛：run_spark 走这条 —— 名单读不出来就**不发**，
    符合「宁漏勿错」；面板走 strict=False，把问题显示出来但别让页面 500。
    """
    roster, problem = _load(root)
    if problem and strict:
        raise RosterError(problem)
    return roster


def roster_problem(root: Path) -> str | None:
    """结构损坏时返回人话，否则 None（面板用来显示告警横幅）。"""
    return _load(root)[1]


def save_roster(root: Path, roster: Roster, expect_digest: str | None = None) -> None:
    """原子写 + 乐观并发校验。名单里是真实昵称，落盘一律 600。"""
    path = roster_path(root)
    if expect_digest is not None and digest(path) != expect_digest:
        raise RosterError("名单在提交期间被改动过，请刷新页面后重试")
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(roster_to_dict(roster), ensure_ascii=False, indent=2) + "\n"
    handle, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=".roster.", suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(payload)
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, path)      # 同目录 rename 是原子的：面板永远读不到半份名单
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


# ── 审计 ─────────────────────────────────────────────────────────────────────

def append_audit(root: Path, record: Mapping[str, object]) -> None:
    """追加一行审计；文件过长时截断保留后半段。失败不阻断主流程。"""
    path = audit_path(root)
    line = json.dumps({"ts": now_iso(), **record}, ensure_ascii=False)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_file():
            lines = path.read_text(encoding="utf-8").splitlines()
            if len(lines) >= AUDIT_KEEP_LINES:
                lines = lines[len(lines) // 2:]
                path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        with path.open("a", encoding="utf-8") as stream:
            stream.write(line + "\n")
        os.chmod(path, 0o600)
    except OSError:
        pass


def read_audit(root: Path, limit: int = 10) -> list[dict]:
    path = audit_path(root)
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    records: list[dict] = []
    for line in lines[-max(0, limit):]:
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(item, dict):
            records.append(item)
    return records


# ── 生效名单计算（唯一真值） ─────────────────────────────────────────────────

def effective(
    scan: Sequence[str],
    account_roster: AccountRoster | None = None,
    legacy_exclude: Iterable[str] = (),
) -> tuple[list[str], list[str]]:
    """算出今晚真正要续火的人，返回 (名单, 说明行)。

    规则（顺序即优先级）：
      1. 识别结果里的每个人，命中 exclude（roster 或 EXCLUDED_FRIENDS）就丢掉；
      2. always 里的人，命中 exclude 同样丢掉（排除永远赢），并留一条冲突说明；
      3. always 里其余的人追加在名单**末尾** —— always 内部按 (added_at, name) 稳定排序；
      4. 名单保持**识别顺序**，不做全局排序：这样 tasks 的 diff 最小、发送顺序可预期。

    always 里的人如果本次也被识别到，写进 tasks 时用**识别阶段的原始名字**（DOM 里长什么样就
    用什么样），避免用户手输的名字和 DOM 差一个空格就定位不到好友。
    """
    roster = account_roster or AccountRoster()
    exclude_map = {entry.name: entry for entry in roster.exclude}
    legacy = {normalize_name(name) for name in legacy_exclude if normalize_name(name)}

    names: list[str] = []
    notes: list[str] = []
    seen: set[str] = set()

    for name in scan:
        key = normalize_name(name)
        if not key or key in seen:
            continue
        seen.add(key)
        if key in exclude_map:
            notes.append(f"[已排除] {name}（名单排除）")
            continue
        if key in legacy:
            # 环境变量命中的行由识别阶段负责记录（带判定依据），这里不重复刷屏。
            continue
        names.append(name)

    scan_by_key = {normalize_name(name): name for name in scan}
    for entry in sorted(roster.always, key=lambda item: (item.added_at or "", item.name)):
        key = entry.name
        if key in exclude_map or key in legacy:
            notes.append(f"[策略冲突] {key} 同时在常驻与排除名单里，按排除处理")
            continue
        if key in seen:
            continue
        seen.add(key)
        dom_name = scan_by_key.get(key)
        if dom_name is None:
            notes.append(f"[人工保留] {key} 本次未被识别到，按人工策略仍然续火")
            names.append(key)
        else:
            names.append(dom_name)
    return names, notes


# ── 变更入口（面板与 CLI 共用，避免两处各写一遍） ─────────────────────────────

def _bucket(account_roster: AccountRoster, kind: Kind) -> list[Entry]:
    return account_roster.always if kind == "always" else account_roster.exclude


def _kind_label(kind: Kind) -> str:
    return "常驻" if kind == "always" else "排除"


def set_entry(
    root: Path,
    account_id: str,
    kind: Kind,
    name: str,
    *,
    reason: str = "",
    note: str = "",
    expect_digest: str | None = None,
    actor: str = "panel",
) -> str:
    """加人。已存在则报错（不静默覆盖，避免用户以为写进去了）。"""
    account_id = str(account_id or "").strip()
    if not account_id:
        raise RosterError("账号 id 不能为空")
    value = validate_name(name)
    kind = "always" if kind == "always" else "exclude"

    roster = load_roster(root, strict=True)
    account_roster = roster.accounts.setdefault(account_id, AccountRoster())
    bucket = _bucket(account_roster, kind)
    if any(entry.name == value for entry in bucket):
        raise RosterError(f"「{value}」已经在{_kind_label(kind)}名单里了")

    entry = Entry(name=value, reason=reason.strip(), note=note.strip(), added_at=now_iso())
    bucket.append(entry)
    account_roster.updated_at = entry.added_at
    save_roster(root, roster, expect_digest=expect_digest)
    append_audit(
        root,
        {
            "action": "add",
            "kind": kind,
            "account": account_id,
            "name": value,
            "reason": entry.reason,
            "actor": actor,
        },
    )
    return f"已把「{value}」加入{_kind_label(kind)}名单（下次运行生效）"


def remove_entry(
    root: Path,
    account_id: str,
    name: str,
    *,
    kind: Kind | None = None,
    expect_digest: str | None = None,
    actor: str = "panel",
) -> str:
    """移出名单。kind=None 时两侧都清（用于「恢复」按钮）。"""
    account_id = str(account_id or "").strip()
    value = normalize_name(name)
    if not account_id or not value:
        raise RosterError("账号 id 与昵称都不能为空")

    roster = load_roster(root, strict=True)
    account_roster = roster.accounts.get(account_id)
    if account_roster is None:
        raise RosterError(f"账号 {account_id} 还没有任何名单记录")

    kinds: tuple[Kind, ...] = (kind,) if kind else ("always", "exclude")
    removed: list[str] = []
    for item in kinds:
        bucket = _bucket(account_roster, item)
        kept = [entry for entry in bucket if entry.name != value]
        if len(kept) != len(bucket):
            setattr(account_roster, item, kept)
            removed.append(_kind_label(item))
    if not removed:
        raise RosterError(f"「{value}」不在名单里")

    account_roster.updated_at = now_iso()
    save_roster(root, roster, expect_digest=expect_digest)
    append_audit(
        root,
        {"action": "remove", "kind": ",".join(removed), "account": account_id, "name": value, "actor": actor},
    )
    return f"已把「{value}」移出{'/'.join(removed)}名单（下次运行生效）"


def import_legacy(root: Path, account_id: str, names: Iterable[str], *, reason: str, actor: str = "cli") -> int:
    """把 EXCLUDED_FRIENDS 里的名字并进 roster.exclude，返回新增条数。幂等。"""
    account_id = str(account_id or "").strip()
    roster = load_roster(root, strict=True)
    account_roster = roster.accounts.setdefault(account_id, AccountRoster())
    existing = account_roster.exclude_names()
    added = 0
    for raw in names:
        try:
            value = validate_name(raw)
        except RosterError:
            continue
        if value in existing:
            continue
        account_roster.exclude.append(Entry(name=value, reason=reason, added_at=now_iso()))
        existing.add(value)
        added += 1
        append_audit(
            root, {"action": "import", "kind": "exclude", "account": account_id, "name": value, "actor": actor}
        )
    if added:
        account_roster.updated_at = now_iso()
        save_roster(root, roster)
    return added
