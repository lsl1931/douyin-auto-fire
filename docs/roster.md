# 续火花名单管理（策略层）

本机相对上游 `unmev/douyin-auto-fire` 最大的一处改造：**名单不再只有"机器识别"一种来源**。
多了一层人工可管理的策略层，面板上点几下就能排除/常驻某个人，且**改了不会被每晚的识别覆盖**。

## 为什么必须单独一层

| 曾经的写法 | 为什么不行 |
|---|---|
| 直接改 `config/tasks/<id>.json` 的 `targets` | 每晚被 `write_task_config()` **整体重建**，手工编辑必被覆盖 |
| 用 `.env.accountN` 的 `EXCLUDED_FRIENDS` | 逗号分隔的字符串：昵称带逗号/引号就废；没地方记"为什么排除"；面板要写它就得改 env 文件 |
| 只在发送时临时判断 | 面板显示的和实际发的会变成两套逻辑，迟早不一致 |

## 三层名单模型

| 层 | 文件 | 谁写 | 谁读 |
|---|---|---|---|
| 策略层（人） | `config/roster.json` + `config/roster.history.jsonl`（审计） | **只有面板/CLI** | run_spark |
| 识别层（机器） | `artifacts/<账号>/scan.json` | 只有 run_spark | 面板（只读） |
| 生效层（算出来的） | `config/tasks/<账号>.json` 的 `targets` | 只有 run_spark | 发送链路 |

写入者两两不相交 —— 所以面板改名单**永远不会**和 21:00 的运行抢同一个文件。

## 生效名单的计算规则（唯一真值：`app/roster.py::effective()`）

```
生效名单 = （本次识别到的火花好友 ∪ 人工常驻）− 排除
```

1. **排除永远赢**：同一个人既在常驻又在排除里 ⇒ 不发，并留一条 `[策略冲突]` 说明。
2. **顺序不做全局排序**：识别到的人保持抖音会话列表的原顺序，人工常驻追加在**末尾**
   （内部按 `added_at` 稳定排序）。这样 `tasks` 的 diff 最小、每晚发送顺序可预期。
3. **常驻的人如果本次也被识别到**，写进 tasks 时用**识别阶段的原始名字**（DOM 里是什么就是什么），
   避免手输的名字和 DOM 差一个空格就定位不到好友。
4. **排除后一个人都不剩** ⇒ 保留旧名单、跳过该账号（不写空 `targets`，那会让发送阶段报错）。
5. **名字原样保存，不做 NFKC 归一化**：全角昵称被改成半角就再也定位不到人了。

## 怎么用

### 面板（日常入口）

账号卡片里「名单明细」分三组：

- **自动识别 (n)**：上次扫描识别到的火花好友，每颗 chip 点一下就「排除」；
- **人工常驻 (n)**：识别不到也强制续火的人（`✕` 移除），底部输入框可添加；
- **已排除 (n)**：点 `↺` 恢复。

行尾那行字是**只读事实**：上次扫描时间、本次生效人数、「名单改动下次运行生效」。
同名冲突（多个会话同一个昵称）会在卡片里单独告警 —— 发送按昵称定位，只会发给第一个。

### 命令行（面板连不上/SSH 排障）

```bash
python scripts/roster.py list                      # 各账号的常驻/排除 + 上次扫描概览
python scripts/roster.py effective --account account1   # 离线看"今晚会发给谁"
python scripts/roster.py add     --account account1 --name 张三 --note "备注"
python scripts/roster.py exclude --account account1 --name 李四 --reason "不想发"
python scripts/roster.py restore --account account1 --name 李四 --kind exclude
python scripts/roster.py import-env --dry-run      # 迁移演练：只打印，不落盘
python scripts/roster.py import-env                # 把 EXCLUDED_FRIENDS 搬进 roster.json
```

`import-env` 幂等，可重复跑。迁移后 `EXCLUDED_FRIENDS` **仍然生效**（取并集），
确认无误再从 `.env.accountN` 里删掉那一行即可 —— 这是刻意的灰度，不是遗漏。

## 安全与一致性

- **nonce + digest 乐观锁 + 原子写**：与账号增删同一套积木。`digest` 是**页面渲染时**的
  roster.json 摘要；另一个标签页先改过就会失败并要求刷新，不会静默覆盖。
- `roster.json` **不存在时 digest 为空**（没有可比版本），此时靠面板进程内的
  `_ROSTER_LOCK` 串行化「读 → 改 → 写」，避免两个并发请求互相覆盖。
- 文件权限 `600`：里面是好友真实昵称，和 `.env`、`config/accounts.json` 同级对待，
  并且已加进 `.gitignore`。
- 面板**只**能写 `config/accounts.json` 与 `config/roster.json`（systemd 沙箱
  `ReadWritePaths=.../config`）。`artifacts/` 与 `storage_state/` 全程只读 ——
  面板能改 `history.json` 就等于能造出重复发送。
- **名单文件坏了就不发**：`roster.json` 结构损坏时 run_spark 直接拒绝发送（退出码 1），
  面板则显示告警横幅但照常渲染。理由：「多发」比「漏发」严重得多（宁漏勿错）。

## 审计

每次增删都往 `config/roster.history.jsonl` 追加一行（时间 / 动作 / 账号 / 类型 / 名字 / 操作者），
面板底部「名单变更记录」显示最近 8 条。文件超过 1000 行时自动保留后一半。

## 排障

| 现象 | 含义 / 处理 |
|---|---|
| `已被改动过，请刷新页面后重试` | 另一个标签页先改了名单；刷新后重试即可 |
| `「X」已经在排除名单里了` | 重复添加被拒（不静默覆盖） |
| 卡片顶部黄条「名单文件读不出来」 | `config/roster.json` 结构坏了。**再点一次保存会覆盖它**，介意就先手工修 |
| 卡片顶部黄条「同名冲突」 | 有两个会话昵称相同。要跳过就点 `✕` 排除；命中排除的人不会再被识别进名单 |
| 日志里 `[拒绝发送] 名单策略读不出来` | 同上，当晚整轮不发（宁漏勿错），修好后等下一个补跑时刻 |
| `python scripts/roster.py effective` 提示没有 scan.json | 该账号还没跑过一次新版本；跑一次 `run_spark.py --dry-run` 即可 |

## 回归测试地图

| 文件 | 守住什么 |
|---|---|
| `tests/test_roster.py` | `effective()` 规则、CAS/原子写、串行化、审计、怪名字 |
| `tests/test_run_spark_roster.py` | worker 协议 v1/v2 兼容、扫描快照、**策略日志行不得匹配面板正则**、名单坏了拒发 |
| `tests/test_dashboard_roster.py` | 三组渲染、nonce 一次性、digest 冲突、写名单不碰 tasks/artifacts、面板依赖仍只有标准库 |
| `tests/test_roster_cli.py` | `import-env` 幂等与宽容解析、退出码语义 |
