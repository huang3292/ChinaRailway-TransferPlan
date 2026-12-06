# AGENTS.md — 本项目给 AI 助手的全局约定

本项目会在多个 AI 工具之间流转。任何 AI 动手前先读本文件与 README.md
（尤其 §3 标识口径、§12 踩坑点）。

## 产品定位
- 当前只做**面向技术人员 / 爱好者**的框架，不做面向普通用户的打磨
  （引导文案、容错 UI、新手向提示等一律不做）。
- 数据只落本地 SQLite，联网仅按需抓 12306 公开查询接口，全局限速，原始返回全留档。

## 开发准则（所有 bug 修复 / 优化 / 新功能）
- **最小化**：只改达成目标所必需的部分，不顺手重构、不加无关抽象、不做半成品。
- **高鲁棒性**：正确性与稳定性优先，宁可保守也不引入脆弱假设。
- **简易**：三行相似的代码好过一处过早抽象。
- **根本性更改必须注释**：涉及底层数据结构、跨表关联口径、缓存失效机制等根因级改动，
  务必写清 WHY（隐藏约束、不变量、踩坑），不能只写 WHAT。

## 决策准则
- **有问题不要自行拍板**：遇到二义、取舍、风险动作，先陈述选项与权衡，让用户决定。
- 冲突 / 合并遵循**最小化、不丢失内容**原则；处理前先备份并验证零丢失。

## 离线交接
- 用户可能有长期离线场景（如到校住宿），需要能持续 24 小时开发。当用户说“需要总结当前未完成或有问题的东西”或类似指令时，必须完整列出**所有未完成项、已知问题、未验收内容、阻塞点和下一步**，不得只汇报本轮选定范围；输出要能直接作为离线提示词，供用户恢复在线后交给任意 AI 继续执行。

## 领域铁律（改动易踩）
- 跨表关联用 `train_no`（12306 内部哈希），展示用 `station_train_code`（人读车次号），
  二者不可混用；同一车次不同日期/接口 `train_no` 可能不同。
- **车次改号**：普速已改（`K↔V`、`T↔N`），动车组随后改且**不一一对应**（`D` 可能变 `D/T/K`）。
  关联必须走四层降级（精确 → `train_code_aliases` 映射表 → 同族数字段 → 物理发到时刻），
  桥接族**必须时刻吻合**才认；`code_bridge_variants` 只用于“找候选”，**不得**用于车次头筛选。
- **“同一趟车不能坐两次”的判重（两程/多程/大屏三个引擎必须同口径）**：证据只有
  同一 `train_no`、原值/ZNV-ZTK 同码、**已确认映射**（`train_code_aliases` 的 1:1）。
  字母族相似**不能**单独剪枝——判重会删掉真实方案（`D1234` 与 `T1234` 可能是两趟真车），
  宁可漏剪；映射由 `learn_train_aliases.py` 从物理证据（同站同到发、双向唯一）学会。
- **地理判定是实验性功能，默认关闭**（`db.geo_experimental()`，`settings.geo_experimental`）：
  关闭时产品层把 `allow_cross_station/cross_radius_km/fallback_ungeocoded/transit_discount_on/
  active_group_ids` 一律归零。别在 `transfer.py` 里做这个开关——那里是引擎，测试与脚本要能显式开启。
- 票价/余票的 `station_no` 比较前 `zfill(2)`；`prices` 唯一键列空值置 `""` 而非 NULL。
- 余票乘车日期以**查询日期**为准，勿用 `start_train_date`（始发日）。
- 返程车次停站表不一定一样（Z126 停莆田、Z125 不停），车次码不一致**不能**当反向证据。
- `screen_all`/`tt_all`/`services_all` 与两张倒排索引是跨请求共享的只读缓存对象：
  别在 `search()` 里原地改，也别 `del screen, tt`。
- 缓存失效只看 `db.data_version()`（进程内写入代数 + db/-wal 的 `mtime_ns`/`size`）；
  外部脚本正常写入 SQLite 会改变文件元数据并在下次查询时自动重建缓存（仅文件签名未变时才需手动重启）。
- **schema 只能靠重建表演进**：SQLite 无法 `ALTER` 补 `UNIQUE`、改 `NOT NULL`/默认值。
  `init_db()` 用 `_needs_rebuild`（唯一键 + 列类型/notnull/默认值）逐表比对终版 DDL，只在不一致时重建，
  并保留老库里的额外列与 `id`。新增列务必同时写 `ALTER` 分支，否则老库永远拿不到。
- **主数据库向后兼容契约**（`TestMainDbBackwardCompat` 钉死）：核心表（stations/station_trains/
  train_stops/tickets/prices/raw_payloads/station_screen_coverage/transfer_*/settings）
  的列**只允许增加，不允许改名或删除**；版本号比程序新的库文件必须拒绝打开（不许按旧 DDL 回写）；
  第三方未知表一律原样保留。地理/坐标等新功能表不受此契约约束，可自由演进。
- **`db.tx()` 必须显式 `BEGIN`**：Python `sqlite3` 默认只在 DML 前自动开事务，**CREATE/ALTER/DROP 是直接自动提交的**——
  不显式 BEGIN 的话迁移里的建表/加列完全不受回滚保护，中途 Ctrl-C 会留下半迁移状态。
  异常分支必须 `except BaseException`（Ctrl-C/SystemExit 也会打断写入，不回滚会让连接持有悬挂写事务，
  其他线程等满 `timeout=30` 才报 `database is locked`）。加参数时注意嵌套调用，靠 `in_transaction` 判断避免重复 BEGIN。
- **“HTTP 200 + 内容异常”不能当成功**（本项目踩过三次）：
  1. 12306 返回 JSON 但顶层是数组/字符串 → `_json` 必须 `isinstance(payload, dict)` 校验，
     否则调用方 `payload.get(...)` 抛 `AttributeError`，既不是 `CrawlError`（重试/降级全失效）也不触发冷却与留档；
  2. Overpass 超时返回 `remark` 且**无 `elements` 键** → 必须抛错重试，否则该切片被写入 `completed_tiles`，
     `--resume` 永不重抓，这一片的国铁站与重轨站被静默丢弃；
  3. `parse_left_ticket` 的 `train_no`/`station_train_code` 为空 → 必须跳过整行，空值会让同一区间不同车次
     互相 `ON CONFLICT` 覆盖、票务数据被静默串改。
- **人工标注不得被批量同步覆盖**：`update_transfer_facilities(source="official")` 的 UPDATE 带
  `AND (transfer_facility_source IS NULL OR transfer_facility_source != 'manual')`，
  与坐标链路 `coord_status!='verified'` 的保护对称；返回值是**实际影响行数**（被保护跳过的站不计入统计）。
- **手动导入必须能指定真实抓取时间**：`importer.ingest(..., fetched_at=...)`，接口层校验 ISO 8601。
  结构化入库按 `excluded.fetched_at >= 旧值` 决定谁胜出，一律用当前时刻的话，
  导入的历史快照会永远盖掉库内更新的在线抓取且不留痕迹。
- **限速抖动不得突破下限**：`_throttle` 对已过去的时间做硬下限夹取（`wait = max(wait, base - elapsed)`），
  否则负向抖动会把实际间隔压到配置值以下（1 QPS 下偶发 0.94s），与“全量抓取必须在 1 QPS 以内”不符。

## Git 与运维
- 高危操作（push、reset、删除、覆盖）前先备份、验证零丢失、展示差异。
- **推送等影响共享状态的动作必须等用户明确确认**。
- 本地服务测试完毕后**一律关闭**，不留后台常驻进程。
- 长时后台任务要定期汇报进度与实时 ETA。
- README 与 AGENTS 必须随源码实时同步；Windows EXE / Termux ZIP 允许滞后，但代码修改后若未重建发布包，必须在 README 或交付说明中明确提示“发布包滞后、功能以源码为准”，不得让用户误以为旧包已包含新功能。

## 环境注意
- Windows 下 Python 管道 stdout 默认 GBK，脚本开头
  `sys.stdout.reconfigure(encoding="utf-8")`，否则中文进度乱码。
