import json
import math
import os
import re
import sqlite3
import threading
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from . import paths

DB_PATH = paths.data_dir() / "rail.db"
try:
    CN_TZ = ZoneInfo("Asia/Shanghai")
except ZoneInfoNotFoundError:
    # WHY: Windows 精简包/Termux 可能没有 IANA 时区库；项目处理的是现代中国日期，
    # 全国固定 UTC+8 且无夏令时，用固定时区可避免额外依赖 tzdata。
    CN_TZ = timezone(timedelta(hours=8), "Asia/Shanghai")

_local = threading.local()
_gen_lock = threading.Lock()
_write_lock = threading.Lock()
_data_gen = 0

MAX_TRANSFER_GROUP_MEMBERS = 30
MIN_TRANSFER_GROUP_EXTRA_MIN = 5
TRANSFER_FACILITY_STATUSES = ("listed", "not_listed", "unknown")

# WHY: 1 = 无版本号的历史库（只做过 ALTER 补列）；2 = 唯一约束补齐 + fetched_at 单调写入
# + 迁移回填可重入；3 = 结构向终版收敛（列可空性/默认值也校验并重建）+ 车次改号映射表。
# 版本号写入 PRAGMA user_version，迁移只按“缺什么补什么”执行，可重复运行。
SCHEMA_VERSION = 3


def bump_data_version() -> int:
    """递增进程内数据变更代数，触发内存检索缓存失效重建。"""
    global _data_gen
    with _gen_lock:
        _data_gen += 1
        return _data_gen


def _file_sig(p: Path, ignore_empty: bool = False) -> tuple:
    try:
        st = p.stat()
        if ignore_empty and st.st_size == 0:
            return (0, 0)
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return (0, 0)


def data_version() -> tuple:
    """返回兼顾进程内写入、跨进程文件修改与库路径切换的缓存版本键。"""
    with _gen_lock:
        gen = _data_gen
    wal_path = Path(f"{DB_PATH}-wal")
    return (str(DB_PATH), gen, _file_sig(DB_PATH), _file_sig(wal_path, ignore_empty=True))


def cn_now() -> datetime:
    return datetime.now(CN_TZ).replace(tzinfo=None)


def cn_today() -> date:
    return cn_now().date()

SCHEMA = """
CREATE TABLE IF NOT EXISTS stations(
  telecode TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  pinyin TEXT,
  short TEXT,
  city TEXT,
  lat REAL,
  lon REAL,
  coord_source TEXT DEFAULT '',
  coord_updated_at TEXT DEFAULT '',
  coord_status TEXT DEFAULT 'missing',
  coord_grid TEXT DEFAULT '',
  coord_confidence REAL DEFAULT 0,
  coord_issue TEXT DEFAULT '',
  transit_zone_id TEXT DEFAULT '',
  nearest_rail_stop_distance_m INTEGER,
  rail_access_mode TEXT DEFAULT 'none',
  is_major_hub INTEGER NOT NULL DEFAULT 0,
  -- WHY: 默认枢纽名清单只能“兜底识别”，必须允许管理员显式关闭；is_major_hub 是物化结果，
  -- hub_override 才是人工意图（NULL=按名称自动，1=强制枢纽，0=强制非枢纽）。
  hub_override INTEGER,
  transfer_facility_status TEXT DEFAULT 'unknown',
  transfer_facility_source TEXT DEFAULT '',
  transfer_facility_checked_at TEXT DEFAULT '',
  transfer_facility_note TEXT DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_stations_name ON stations(name);

CREATE TABLE IF NOT EXISTS rail_transit_stops(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL,
  city TEXT NOT NULL DEFAULT '',
  transit_zone_id TEXT NOT NULL DEFAULT '',
  mode TEXT NOT NULL DEFAULT 'subway' CHECK(mode IN ('subway','light_rail','suburban','monorail')),
  lat REAL NOT NULL,
  lon REAL NOT NULL,
  grid_key TEXT DEFAULT '',
  source TEXT DEFAULT 'overpass',
  UNIQUE(name, city, mode, lat, lon)
);
CREATE INDEX IF NOT EXISTS idx_rts_grid ON rail_transit_stops(grid_key);
CREATE INDEX IF NOT EXISTS idx_rts_zone ON rail_transit_stops(transit_zone_id);

CREATE TABLE IF NOT EXISTS raw_payloads(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  api_type TEXT NOT NULL,
  params TEXT,
  source TEXT NOT NULL,
  fetched_at TEXT NOT NULL,
  payload TEXT NOT NULL,
  -- WHY: 状态码/响应头用于还原风控、跳转与限流现场；error 区分 HTTP 失败和正常空结果。
  http_status INTEGER,
  response_headers TEXT,
  error TEXT
);

-- WHY: 空大屏也是权威结果；没有这张覆盖表，旧时刻表会在该站该日已确认无车时仍被平移显示。
CREATE TABLE IF NOT EXISTS station_screen_coverage(
  station_telecode TEXT NOT NULL,
  service_date TEXT NOT NULL,
  status TEXT NOT NULL,
  fetched_at TEXT NOT NULL,
  raw_id INTEGER,
  PRIMARY KEY(station_telecode, service_date)
);

CREATE TABLE IF NOT EXISTS station_trains(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  station_telecode TEXT NOT NULL,
  station_name TEXT,
  query_date TEXT,
  station_train_code TEXT NOT NULL,
  train_no TEXT,
  -- WHY: 唯一键含此列；NULL 在 SQLite 中互不相等，会让 ON CONFLICT 失效并堆出重复行，
  -- 因此最终版强制非空 + 空串默认（解析器已有三级日期回退，不会无故为空）。
  station_train_date TEXT NOT NULL DEFAULT '',
  start_train_date TEXT,
  station_no INTEGER,
  arrive_time TEXT,
  start_time TEXT,
  stopover_time TEXT,
  arrive_day_diff INTEGER,
  start_day_diff INTEGER,
  start_station_name TEXT,
  start_station_telecode TEXT,
  end_station_name TEXT,
  end_station_telecode TEXT,
  train_class_name TEXT,
  seat_types TEXT,
  running_fig TEXT,
  train_style TEXT,
  jiaolu_train_style TEXT,
  train_flag TEXT,
  start_start_time TEXT,
  end_arrive_time TEXT,
  running_time TEXT,
  distance INTEGER,
  raw_id INTEGER,
  UNIQUE(station_telecode, station_train_code, station_train_date)
);
CREATE INDEX IF NOT EXISTS idx_st_date ON station_trains(station_telecode, station_train_date);

CREATE TABLE IF NOT EXISTS train_stops(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  train_no TEXT NOT NULL,
  station_train_code TEXT,
  train_date TEXT NOT NULL DEFAULT '',
  station_no INTEGER NOT NULL,
  station_name TEXT NOT NULL,
  telecode TEXT,
  arrive_time TEXT,
  start_time TEXT,
  stopover_time TEXT,
  enabled INTEGER DEFAULT 1,
  raw_id INTEGER,
  UNIQUE(train_no, train_date, station_no)
);
CREATE INDEX IF NOT EXISTS idx_ts_station ON train_stops(station_name);
CREATE INDEX IF NOT EXISTS idx_ts_code ON train_stops(station_train_code);
CREATE INDEX IF NOT EXISTS idx_ts_telecode_train ON train_stops(telecode, train_no);
CREATE INDEX IF NOT EXISTS idx_st_train_date ON station_trains(train_no, station_train_date);

CREATE TABLE IF NOT EXISTS tickets(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  train_no TEXT NOT NULL,
  station_train_code TEXT,
  train_date TEXT NOT NULL DEFAULT '',
  from_telecode TEXT NOT NULL DEFAULT '',
  to_telecode TEXT NOT NULL DEFAULT '',
  from_station_no TEXT,
  to_station_no TEXT,
  start_time TEXT,
  arrive_time TEXT,
  duration TEXT,
  can_web_buy TEXT,
  seat_types TEXT,
  seats TEXT,
  exchange_train_flag TEXT,
  dw_flag TEXT,
  train_flag TEXT,
  -- WHY: 并发抓取时“后到者赢”会写入更旧的快照；必须记录抓取时刻并以此判序。
  fetched_at TEXT NOT NULL DEFAULT '',
  raw_id INTEGER,
  UNIQUE(train_no, train_date, from_telecode, to_telecode)
);
CREATE INDEX IF NOT EXISTS idx_tk_query ON tickets(from_telecode, to_telecode, train_date);

CREATE TABLE IF NOT EXISTS prices(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  train_no TEXT NOT NULL,
  station_train_code TEXT,
  train_date TEXT NOT NULL DEFAULT '',
  from_station_no TEXT NOT NULL DEFAULT '',
  to_station_no TEXT NOT NULL DEFAULT '',
  seat_type TEXT NOT NULL,
  seat_name TEXT,
  price REAL,
  fetched_at TEXT NOT NULL DEFAULT '',
  raw_id INTEGER,
  UNIQUE(train_no, train_date, from_station_no, to_station_no, seat_type)
);
CREATE INDEX IF NOT EXISTS idx_pr_lookup ON prices(train_no, from_station_no, to_station_no, train_date);

CREATE TABLE IF NOT EXISTS settings(
  key TEXT PRIMARY KEY,
  value TEXT
);

CREATE TABLE IF NOT EXISTS transfer_groups(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL UNIQUE,
  default_extra_min INTEGER,
  note TEXT DEFAULT '',
  enabled_by_default INTEGER NOT NULL DEFAULT 1,
  connect_mode TEXT NOT NULL DEFAULT 'full_mesh',
  hub_telecode TEXT DEFAULT '',
  created_at TEXT DEFAULT ''
);

CREATE TABLE IF NOT EXISTS transfer_group_members(
  group_id INTEGER NOT NULL,
  telecode TEXT NOT NULL,
  PRIMARY KEY(group_id, telecode),
  FOREIGN KEY(group_id) REFERENCES transfer_groups(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_tgm_tc ON transfer_group_members(telecode);

CREATE TABLE IF NOT EXISTS transfer_pair_overrides(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  a_telecode TEXT NOT NULL,
  b_telecode TEXT NOT NULL,
  mode TEXT NOT NULL CHECK(mode IN ('allow', 'block')),
  custom_extra_min INTEGER,
  note TEXT DEFAULT '',
  created_at TEXT DEFAULT '',
  updated_at TEXT DEFAULT '',
  UNIQUE(a_telecode, b_telecode)
);

-- 车次改号映射：国铁重编车次号后，同一物理车次在不同批次数据里会同时存在新旧两套
-- train_no / station_train_code。数字段不一定对应、字母头也可能变（D→T/K），
-- 只能靠人工确认或物理证据（区间+发到时刻）把两套身份绑定起来。
CREATE TABLE IF NOT EXISTS train_code_aliases(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  old_train_no TEXT NOT NULL DEFAULT '',
  old_code TEXT NOT NULL DEFAULT '',
  new_train_no TEXT NOT NULL DEFAULT '',
  new_code TEXT NOT NULL DEFAULT '',
  source TEXT NOT NULL DEFAULT 'manual',
  confidence REAL NOT NULL DEFAULT 1.0,
  note TEXT DEFAULT '',
  created_at TEXT NOT NULL DEFAULT '',
  updated_at TEXT NOT NULL DEFAULT '',
  UNIQUE(old_train_no, old_code, new_train_no, new_code)
);
CREATE INDEX IF NOT EXISTS idx_tca_old ON train_code_aliases(old_code, old_train_no);
CREATE INDEX IF NOT EXISTS idx_tca_new ON train_code_aliases(new_code, new_train_no);
"""


def _table_ddl(name: str) -> str:
    m = re.search(rf"CREATE TABLE IF NOT EXISTS {name}\(.*?\n\);", SCHEMA, re.S)
    if not m:
        raise RuntimeError(f"schema 缺少表定义：{name}")
    return m.group(0)


def _index_stmts() -> list[str]:
    return [s.strip().rstrip(";") for s in re.findall(r"CREATE INDEX[^;]+;", SCHEMA)]


def _ensure_indexes(conn) -> None:
    """建表语句里的索引在重建表后必须重新创建（DROP TABLE 会带走索引）。"""
    for stmt in _index_stmts():
        conn.execute(stmt)


def _unique_key_sets(conn, table: str) -> list[tuple[str, ...]]:
    out: list[tuple[str, ...]] = []
    for row in conn.execute(f"PRAGMA index_list('{table}')"):
        if not row[2]:  # unique 标志
            continue
        cols = tuple(r[2] for r in conn.execute(f"PRAGMA index_info('{row[1]}')"))
        if cols and all(c is not None for c in cols):
            out.append(cols)
    return out


def _has_unique_key(conn, table: str, cols: tuple[str, ...]) -> bool:
    want = set(cols)
    return any(set(got) == want for got in _unique_key_sets(conn, table))


# WHY: CREATE TABLE IF NOT EXISTS 不会给已存在的旧表补 UNIQUE；缺约束时 ON CONFLICT 会直接报
# “does not match any PRIMARY KEY or UNIQUE constraint”，整个入库事务失败。SQLite 无法 ALTER
# 补约束，只能按最终版 DDL 重建表并借机去重、把唯一键列上的 NULL 归一为空串。
_UNIQUE_KEYS: dict[str, tuple[tuple[str, str], ...]] = {
    "station_trains": (("station_telecode", "TEXT"), ("station_train_code", "TEXT"),
                       ("station_train_date", "TEXT")),
    "train_stops": (("train_no", "TEXT"), ("train_date", "TEXT"), ("station_no", "INTEGER")),
    "tickets": (("train_no", "TEXT"), ("train_date", "TEXT"),
                ("from_telecode", "TEXT"), ("to_telecode", "TEXT")),
    "prices": (("train_no", "TEXT"), ("train_date", "TEXT"), ("from_station_no", "TEXT"),
               ("to_station_no", "TEXT"), ("seat_type", "TEXT")),
    "transfer_pair_overrides": (("a_telecode", "TEXT"), ("b_telecode", "TEXT")),
    "train_code_aliases": (("old_train_no", "TEXT"), ("old_code", "TEXT"),
                           ("new_train_no", "TEXT"), ("new_code", "TEXT")),
}


def _expected_table_info(conn, table: str) -> dict[str, tuple[str, int, str | None]]:
    """用一次性临时表解析终版 DDL，得到 {列名: (类型, notnull, 默认值)}。

    WHY: 光看 UNIQUE 不够。老库的 UNIQUE 一直都在，但唯一键列曾经可空、`train_date` 没有
    DEFAULT ''，这些差异靠 ALTER 补不了，却直接决定 ON CONFLICT 是否真的生效。必须以终版
    DDL 为准做一次结构对齐，否则“升级到终版 schema”只是句空话。
    """
    tmp = f"__expect_{table}"
    ddl = _table_ddl(table).replace(
        f"CREATE TABLE IF NOT EXISTS {table}", f"CREATE TEMP TABLE {tmp}", 1
    )
    conn.execute(f"DROP TABLE IF EXISTS temp.{tmp}")
    conn.execute(ddl)
    info = {r[1]: (str(r[2] or "").upper(), int(r[3] or 0), r[4])
            for r in conn.execute(f"PRAGMA temp.table_info('{tmp}')")}
    conn.execute(f"DROP TABLE temp.{tmp}")
    return info


def _col_spec_equal(old: tuple[str, int, str | None], new: tuple[str, int, str | None]) -> bool:
    ot, on, od = old
    nt, nn, nd = new
    if ot != nt or on != nn:
        return False
    # 默认值只在 SQLite 给出的文本形式上比较；NULL 与 '' 在声明与行为上都不同，必须区分。
    return (od or "") == (nd or "")


def _needs_rebuild(conn, table: str, keys: tuple[tuple[str, str], ...]) -> bool:
    """是否需要按终版 DDL 重建：缺唯一键、或共有列的可空性/默认值/类型不一致。

    只比较**双方都存在**的列：旧库里多出来的列（例如第三方分叉版本加的）不构成重建理由，
    重建时会原样搬运保留，避免“升级即丢列”。
    """
    if not _has_unique_key(conn, table, tuple(c for c, _ in keys)):
        return True
    old = {r[1]: (str(r[2] or "").upper(), int(r[3] or 0), r[4])
           for r in conn.execute(f"PRAGMA table_info('{table}')")}
    if not old:
        return False
    want = _expected_table_info(conn, table)
    for name, spec in want.items():
        if name in old and not _col_spec_equal(old[name], spec):
            return True
    return False


def _rebuild_table(conn, table: str, key_affinity: dict[str, str]) -> int:
    """按最终版 DDL 重建单表：保留每套唯一键的最后一版（rowid 最大），键列 NULL 归一。

    旧库里终版没有的列会被原样搬进新表（同类型 ALTER 补回），保证重建不丢数据。
    """
    tmp = f"__mig_{table}"
    ddl = _table_ddl(table).replace(
        f"CREATE TABLE IF NOT EXISTS {table}", f"CREATE TABLE {tmp}", 1
    )
    conn.execute(f"DROP TABLE IF EXISTS {tmp}")
    conn.execute(ddl)
    old_info = list(conn.execute(f"PRAGMA table_info('{table}')"))
    old_cols = [r[1] for r in old_info]
    new_cols = [r[1] for r in conn.execute(f"PRAGMA table_info('{tmp}')")]
    if not old_cols:
        return 0
    shared = [c for c in new_cols if c in old_cols]
    # 终版没有的旧列（分叉/插件加的）：原样补回，避免重建即丢列
    extra = [c for c in old_cols if c not in new_cols]
    for _cid, name, typ, _notnull, dflt, _pk in old_info:
        if name in extra:
            spec = f" {typ}" if typ else ""
            if dflt is not None:
                spec += f" DEFAULT {dflt}"
            conn.execute(f"ALTER TABLE {tmp} ADD COLUMN {name}{spec}")
    exprs = []
    for c in shared:
        if c in key_affinity:
            exprs.append(f"COALESCE({c}, '')" if key_affinity[c] == "TEXT" else f"COALESCE({c}, 0)")
        else:
            # 非键 NOT NULL DEFAULT 列无需显式 COALESCE：INSERT OR REPLACE 遇 NOT NULL
            # 冲突时 SQLite 会自动用该列声明的默认值替换 NULL（无默认值则报错，宁响勿丢）。
            exprs.append(c)
    # ORDER BY rowid 升序 + INSERT OR REPLACE：同一唯一键的后到行覆盖先到行，最终保留最新一版。
    # fetched_at 存在时把"最新抓取"排到最后，原地 UPDATE 过的老库也能保住最新一版。
    order = "ORDER BY rowid"
    if "fetched_at" in shared:
        order = "ORDER BY COALESCE(fetched_at, ''), rowid"
    conn.execute(
        f"INSERT OR REPLACE INTO {tmp} ({', '.join(shared + extra)}) "
        f"SELECT {', '.join(exprs + extra)} FROM {table} {order}"
    )
    conn.execute(f"DROP TABLE {table}")
    conn.execute(f"ALTER TABLE {tmp} RENAME TO {table}")
    return len(shared)


def get_conn() -> sqlite3.Connection:
    conn = getattr(_local, "conn", None)
    if conn is None:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(DB_PATH, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA temp_store=MEMORY")
        # 路网与站点主体已常驻 Python 内存，限制 SQLite 单连接页缓存(16MB)并关闭 mmap，
        # 避免 SQLite 虚拟内存映射与 Python 堆争夺物理 RAM 引发抖动换页。
        conn.execute("PRAGMA cache_size=-16384")
        try:
            conn.execute("PRAGMA mmap_size=0")
        except sqlite3.Error:
            pass
        conn.execute("PRAGMA foreign_keys=ON")
        _local.conn = conn
    return conn


def close_conn():
    conn = getattr(_local, "conn", None)
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass
        _local.conn = None


@contextmanager
def tx(bump: bool = True):
    conn = get_conn()
    before = conn.total_changes
    # WHY: Python sqlite3 默认只在 INSERT/UPDATE/DELETE/REPLACE 前自动 BEGIN，CREATE/ALTER/DROP
    # 这类 DDL 是直接自动提交的——tx() 名义上是事务，迁移里的建表/加列却完全不受回滚保护，
    # 中途 Ctrl-C 会留下半迁移状态。这里显式 BEGIN 把 DDL 一并纳入事务；
    # in_transaction 判断保证嵌套调用 tx() 时不会重复 BEGIN 报
    # "cannot start a transaction within a transaction"。
    if not conn.in_transaction:
        conn.execute("BEGIN")
    try:
        yield conn
        conn.commit()
        if bump and conn.total_changes != before:
            bump_data_version()
    except BaseException:
        # WHY: 必须用 BaseException 而非 Exception——Ctrl-C / SystemExit 也会打断写入，
        # 若不回滚，该连接仍持有未提交的写事务，而 _write_lock 已随 with 释放，
        # 其他线程拿到锁后要等满 timeout 才抛 "database is locked"。
        conn.rollback()
        raise


def init_db():
    pending: set[str] = set()
    with _write_lock, tx() as conn:
        prev_ver = int(conn.execute("PRAGMA user_version").fetchone()[0] or 0)
        if prev_ver > SCHEMA_VERSION:
            # WHY: 更高版本程序可能已按更新的 DDL 演进过该库；本版本按自己的终版 DDL
            # 做“结构收敛”会把那些演进悄悄回退（额外列虽保留，列规格/版本号却被改写），
            # 之后新版程序再打开时行为不可预测。宁可明确拒绝，让用户先升级程序。
            raise RuntimeError(
                f"数据库文件的 schema 版本(user_version={prev_ver})比当前程序支持的"
                f"版本({SCHEMA_VERSION})更新，为避免把新结构改坏已拒绝打开。"
                "请先升级程序版本，或改用与本程序匹配的数据库文件。")
        conn.executescript(SCHEMA)
        # 上一次迁移若在回填前中断，标记会留在 settings 里，本次必须补做回填
        pending = {
            r[0] for r in conn.execute(
                "SELECT key FROM settings WHERE key IN "
                "('pending_backfill_screen','pending_backfill_tickets')")
        }
        # WHY: CREATE TABLE IF NOT EXISTS 不会给旧 raw_payloads 补列；必须显式迁移，
        # 否则历史留档仍可读取，但新响应无法记录 HTTP 状态、响应头与失败原因。
        raw_cols = {r[1] for r in conn.execute("PRAGMA table_info(raw_payloads)")}
        for c, typ in (("http_status", "INTEGER"), ("response_headers", "TEXT"), ("error", "TEXT")):
            if c not in raw_cols:
                conn.execute(f"ALTER TABLE raw_payloads ADD COLUMN {c} {typ}")
        cols = {r[1] for r in conn.execute("PRAGMA table_info(station_trains)")}
        added = [c for c in ("start_start_time", "end_arrive_time", "running_time", "distance",
                             "train_style", "jiaolu_train_style", "train_flag") if c not in cols]
        # WHY: ALTER 之后若进程在回填前退出，下次启动因“列已存在”而不再触发回填，新列永远是 NULL。
        # 把回填意向先写进 settings（与 ALTER 同一事务，DML 开启事务后 DDL 一并提交），
        # 回填成功后再清除标记，迁移因此可重入。
        if added:
            conn.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('pending_backfill_screen','1')")
        for c in added:
            typ = "INTEGER" if c == "distance" else "TEXT"
            conn.execute(f"ALTER TABLE station_trains ADD COLUMN {c} {typ}")
        tk_cols = {r[1] for r in conn.execute("PRAGMA table_info(tickets)")}
        tk_added = [c for c in ("exchange_train_flag", "dw_flag", "train_flag") if c not in tk_cols]
        if tk_added:
            conn.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('pending_backfill_tickets','1')")
        for c in tk_added:
            conn.execute(f"ALTER TABLE tickets ADD COLUMN {c} TEXT")
        # 抓取时刻：并发写入时用于“新不盖旧”，历史行随后从 raw_payloads 回填。
        for table in ("tickets", "prices"):
            cols_now = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
            if "fetched_at" not in cols_now:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN fetched_at TEXT NOT NULL DEFAULT ''")
        st_cols = {r[1] for r in conn.execute("PRAGMA table_info(stations)")}
        st_migrations = (
            ("lat", "REAL"),
            ("lon", "REAL"),
            ("coord_source", "TEXT DEFAULT ''"),
            ("coord_updated_at", "TEXT DEFAULT ''"),
            ("coord_status", "TEXT DEFAULT 'missing'"),
            ("coord_grid", "TEXT DEFAULT ''"),
            ("coord_confidence", "REAL DEFAULT 0"),
            ("coord_issue", "TEXT DEFAULT ''"),
            ("transit_zone_id", "TEXT DEFAULT ''"),
            ("nearest_rail_stop_distance_m", "INTEGER"),
            ("rail_access_mode", "TEXT DEFAULT 'none'"),
            ("is_major_hub", "INTEGER NOT NULL DEFAULT 0"),
            ("hub_override", "INTEGER"),
            # WHY: 官方设施清单只表示“是否列出中转换乘”，未列出不等于物理上不可换乘；
            # 因此保留 unknown/manual 来源，该字段只作提示，绝不参与搜索剪枝或自动放行。
            ("transfer_facility_status", "TEXT DEFAULT 'unknown'"),
            ("transfer_facility_source", "TEXT DEFAULT ''"),
            ("transfer_facility_checked_at", "TEXT DEFAULT ''"),
            ("transfer_facility_note", "TEXT DEFAULT ''"),
        )
        for c, typ in st_migrations:
            if c not in st_cols:
                conn.execute(f"ALTER TABLE stations ADD COLUMN {c} {typ}")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_stations_coords ON stations(coord_status, lat, lon)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_stations_grid ON stations(coord_grid)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_stations_zone ON stations(transit_zone_id)")

        tg_cols = {r[1] for r in conn.execute("PRAGMA table_info(transfer_groups)")}
        for c, typ in (
            ("connect_mode", "TEXT NOT NULL DEFAULT 'full_mesh'"),
            ("hub_telecode", "TEXT DEFAULT ''"),
        ):
            if c not in tg_cols:
                conn.execute(f"ALTER TABLE transfer_groups ADD COLUMN {c} {typ}")

        tp_cols = {r[1] for r in conn.execute("PRAGMA table_info(transfer_pair_overrides)")}
        if "updated_at" not in tp_cols:
            conn.execute("ALTER TABLE transfer_pair_overrides ADD COLUMN updated_at TEXT DEFAULT ''")
        # 覆盖索引：让 tickets LEFT JOIN raw_payloads 取 fetched_at 时无需读取 raw_payloads 巨型 payload 叶子页
        conn.execute("CREATE INDEX IF NOT EXISTS idx_rp_id_fetched ON raw_payloads(id, fetched_at)")

        # ---- 唯一约束补齐 + 结构向终版收敛 ----
        # 旧库建表时没有 UNIQUE，或唯一键列曾是 NULL 列，都会让 ON CONFLICT 失效；
        # 唯一键列的可空性/默认值与终版不一致同样会让“新库能写、旧库写不进”。
        for table, keys in _UNIQUE_KEYS.items():
            if _needs_rebuild(conn, table, keys):
                _rebuild_table(conn, table, dict(keys))
        # 重建表会连带删除其索引，必须重新创建。
        _ensure_indexes(conn)

        if prev_ver < 2:
            # 旧库“有坐标但 coord_status=missing”的行会被地理索引整体忽略，属于迁移遗留的
            # 口径不一致；统一提升为 ok（verified/manual 不受影响）。
            conn.execute(
                """UPDATE stations SET coord_status='ok'
                   WHERE lat IS NOT NULL AND lon IS NOT NULL
                     AND COALESCE(coord_status,'') IN ('', 'missing')
                     AND COALESCE(coord_source,'') <> 'manual'"""
            )
            # 覆盖表回填改为幂等 INSERT OR IGNORE（不再以“表是否为空”作为一次性开关），
            # 中途失败后再次启动仍可补齐缺失的 (站, 服务日)。
            # WHY: 旧库 station_train_date 可空，重建后 NULL 已被归一为空串；若只用它做服务日，
            # 这批历史行会整片丢失覆盖证据。退到 query_date（大屏的查询日）再兜一次。
            conn.execute(
                """INSERT OR IGNORE INTO station_screen_coverage
                     (station_telecode,service_date,status,fetched_at,raw_id)
                   SELECT DISTINCT st.station_telecode,
                          CASE WHEN COALESCE(st.station_train_date,'')<>''
                               THEN st.station_train_date ELSE COALESCE(st.query_date,'') END,
                          'ok', COALESCE(r.fetched_at,''), st.raw_id
                   FROM station_trains st LEFT JOIN raw_payloads r ON r.id=st.raw_id
                   WHERE COALESCE(st.station_train_date,'')<>'' OR COALESCE(st.query_date,'')<>''"""
            )
            # 历史余票/票价没有抓取时刻，按 raw_id 从留档回填，供“新不盖旧”判序使用。
            conn.execute(
                """UPDATE tickets SET fetched_at=COALESCE(
                       (SELECT r.fetched_at FROM raw_payloads r WHERE r.id=tickets.raw_id), '')
                   WHERE fetched_at='' AND raw_id IS NOT NULL"""
            )
            conn.execute(
                """UPDATE prices SET fetched_at=COALESCE(
                       (SELECT r.fetched_at FROM raw_payloads r WHERE r.id=prices.raw_id), '')
                   WHERE fetched_at='' AND raw_id IS NOT NULL"""
            )
        conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
    if added or "pending_backfill_screen" in pending:
        _backfill_screen()
        with _write_lock, tx() as conn:
            conn.execute("DELETE FROM settings WHERE key='pending_backfill_screen'")
    if tk_added or "pending_backfill_tickets" in pending:
        _backfill_tickets()
        with _write_lock, tx() as conn:
            conn.execute("DELETE FROM settings WHERE key='pending_backfill_tickets'")
    bump_data_version()


def _backfill_screen():
    """旧库升级：用原始留档重新解析车站大屏，补齐新增字段并复原“权威空结果”。

    WHY: 旧实现逐条重放非空载荷，但空载荷走 _save 会直接 return，于是“先非空、后确认空”的
    历史会把已清空的车次重新插回，且不写 coverage=empty。现在按 id 升序完整重放（含空结果），
    让最后一次快照决定该站该日的最终状态。
    """
    from . import importer

    ids = [r["id"] for r in rows("SELECT id FROM raw_payloads WHERE api_type='station_screen' ORDER BY id")]
    failed = 0
    for start in range(0, len(ids), 200):
        chunk = ids[start:start + 200]
        ph = ",".join("?" * len(chunk))
        # 分批读取，避免全国历史载荷一次性进内存（单条 payload 可达数 MB）。
        batch = rows(
            f"SELECT id,params,payload,fetched_at FROM raw_payloads WHERE id IN ({ph}) ORDER BY id",
            tuple(chunk),
        )
        for r in batch:
            try:
                importer.replay_screen(r["payload"], r["params"], r["id"], r["fetched_at"] or "")
            except Exception:
                # 单条历史载荷损坏不应让整次迁移失败，失败数留痕供排障。
                failed += 1
    if failed:
        with _write_lock, tx() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO settings(key,value) VALUES('backfill_screen_failed',?)",
                (str(failed),))


def _backfill_tickets():
    """旧库升级：用原始留档补齐余票 dw_flag/exchange_train_flag/train_flag，仅更新标志列不覆盖席别余票。"""
    from . import parsers

    updates = []
    ids = [r["id"] for r in rows("SELECT id FROM raw_payloads WHERE api_type='left_ticket' ORDER BY id ASC")]
    for start in range(0, len(ids), 200):
        chunk = ids[start:start + 200]
        ph = ",".join("?" * len(chunk))
        for r in rows(
            f"SELECT params,payload FROM raw_payloads WHERE id IN ({ph}) ORDER BY id",
            tuple(chunk),
        ):
            try:
                recs = parsers.parse_left_ticket(json.loads(r["payload"]), json.loads(r["params"] or "{}"))
            except Exception:
                continue
            for rec in recs:
                if not (rec.get("dw_flag") or rec.get("exchange_train_flag") or rec.get("train_flag")):
                    continue
                updates.append((
                    rec.get("exchange_train_flag") or "",
                    rec.get("dw_flag") or "",
                    rec.get("train_flag") or "",
                    rec["train_no"], rec["train_date"], rec["from_telecode"], rec["to_telecode"],
                ))
    if updates:
        with _write_lock, tx() as conn:
            conn.executemany(
                """UPDATE tickets SET exchange_train_flag=?, dw_flag=?, train_flag=?
                   WHERE train_no=? AND train_date=? AND from_telecode=? AND to_telecode=?""",
                updates,
            )


def rows(sql, params=()):
    return [dict(r) for r in get_conn().execute(sql, params).fetchall()]


def _raw_http_fields(http_meta: dict | None) -> tuple[int | None, str | None]:
    meta = http_meta or {}
    status = meta.get("http_status")
    try:
        status = int(status) if status is not None else None
    except (TypeError, ValueError):
        status = None
    headers = meta.get("response_headers")
    headers_json = None if headers is None else json.dumps(headers, ensure_ascii=False)
    return status, headers_json


def archive_raw(api_type: str, payload: str, params: dict, source: str,
                http_meta: dict | None = None, error: str | None = None) -> int:
    http_status, response_headers = _raw_http_fields(http_meta)
    with _write_lock, tx() as conn:
        cur = conn.execute(
            """INSERT INTO raw_payloads(api_type,params,source,fetched_at,payload,
                   http_status,response_headers,error) VALUES(?,?,?,?,?,?,?,?)""",
            (api_type, json.dumps(params, ensure_ascii=False), source,
             cn_now().isoformat(timespec="seconds"), payload,
             http_status, response_headers, error),
        )
        return cur.lastrowid


def clear_cache(before_date: str | None = None, include_raw: bool = False) -> dict:
    deleted = {}
    # WHY: _write_lock 串行化写入，且空串站日期记录不属于历史日期，必须明确排除避免误删。
    with _write_lock, tx() as conn:
        if before_date:
            deleted["station_trains"] = conn.execute(
                "DELETE FROM station_trains WHERE station_train_date != '' AND station_train_date < ?",
                (before_date,)).rowcount
            deleted["train_stops"] = conn.execute(
                "DELETE FROM train_stops WHERE train_date != '' AND train_date < ?", (before_date,)).rowcount
            deleted["tickets"] = conn.execute(
                "DELETE FROM tickets WHERE train_date != '' AND train_date < ?", (before_date,)).rowcount
            deleted["prices"] = conn.execute(
                "DELETE FROM prices WHERE train_date != '' AND train_date < ?", (before_date,)).rowcount
            deleted["station_screen_coverage"] = conn.execute(
                "DELETE FROM station_screen_coverage WHERE service_date != '' AND service_date < ?",
                (before_date,)).rowcount
            if include_raw:
                deleted["raw_payloads"] = conn.execute(
                    "DELETE FROM raw_payloads WHERE substr(fetched_at, 1, 10) < ?", (before_date,)).rowcount
        else:
            for tbl in ("station_trains", "station_screen_coverage", "train_stops", "tickets", "prices"):
                deleted[tbl] = conn.execute(f"DELETE FROM {tbl}").rowcount
            if include_raw:
                deleted["raw_payloads"] = conn.execute("DELETE FROM raw_payloads").rowcount
    return deleted


_STATIONS_MEM_LOCK = threading.Lock()
_STATIONS_MEM: dict | None = None


def _get_stations_mem() -> dict:
    """按 data_version() 缓存全量 stations 行索引，避免每次搜索与自动补全反复读盘。"""
    global _STATIONS_MEM
    ver = data_version()
    with _STATIONS_MEM_LOCK:
        if _STATIONS_MEM is not None and _STATIONS_MEM["ver"] == ver:
            return _STATIONS_MEM
    all_rows = rows("SELECT * FROM stations")
    by_tc: dict[str, dict] = {}
    by_name: dict[str, dict] = {}
    by_city: dict[str, list[dict]] = {}
    for r in all_rows:
        tc = (r.get("telecode") or "").upper()
        nm = r.get("name") or ""
        ct = r.get("city") or ""
        if tc and tc not in by_tc:
            by_tc[tc] = r
        if nm and nm not in by_name:
            by_name[nm] = r
        if ct:
            by_city.setdefault(ct, []).append(r)
    snap = {"ver": ver, "all": all_rows, "by_tc": by_tc, "by_name": by_name, "by_city": by_city}
    with _STATIONS_MEM_LOCK:
        _STATIONS_MEM = snap
    return snap


def station_lookup() -> dict:
    mem = _get_stations_mem()
    return {r["name"]: r["telecode"] for r in mem["all"]}


def resolve_station(q: str) -> dict | None:
    q = (q or "").strip()
    if not q:
        return None
    mem = _get_stations_mem()
    # 精确电报码、精确站名优先于去“站”后缀匹配，避免同名/近名顺序不确定
    r = mem["by_tc"].get(q.upper()) or mem["by_name"].get(q) or mem["by_name"].get(q.removesuffix("站"))
    if r:
        return dict(r)
    m = re.fullmatch(r"(.+?)\s*\(([A-Za-z]{3})\)", q)
    if m:
        tc, nm = m.group(2).upper(), m.group(1).strip()
        r = mem["by_tc"].get(tc) or mem["by_name"].get(nm)
        if r:
            return dict(r)
    return None


# 部分城市的城区/近郊核心枢纽站名不以城市名开头，手动补充
CITY_PROPER = {
    "北京": ("清河", "昌平北", "亦庄", "通州"),
    "天津": ("滨海", "滨海西", "滨海北", "塘沽", "军粮城北"),
    "上海": ("松江", "金山北", "南翔北", "安亭北", "安亭西", "练塘"),
    "广州": ("庆盛", "新塘", "南沙北"),
    "深圳": ("光明城", "坪山"),
    "武汉": ("武昌", "汉口"),
    "重庆": ("沙坪坝", "菜园坝", "复盛"),
    "成都": ("犀浦", "双流机场", "双流西", "天府机场", "安靖"),
    "西安": ("阿房宫", "鄠邑", "引镇"),
    "南京": ("江宁", "仙林", "江浦"),
    "杭州": ("富阳", "富阳西", "钱塘"),
    "郑州": ("航空港", "南曹"),
    "沈阳": ("皇姑屯", "苏家屯"),
    "哈尔滨": ("呼兰", "王岗"),
    # 以下城市/州盟的所有站名都不以本地名开头，若不补别名，name 档会落到“整市车站”兜底，
    # 把数十个郊县站（如呼伦贝尔 37 站）误当市区站；此处按驻地/城区站显式收敛。
    "呼伦贝尔": ("海拉尔",),
    "延边": ("延吉", "延吉西"),
    # 兴安盟（乌兰浩特）不在此表：兴安同时是广西兴安站的站名，别名会把跨省车站混进同名站查询
    "锡林郭勒": ("锡林浩特",),
    "景洪": ("西双版纳",),
    "儋州": ("白马井",),
    "二连浩特": ("二连",),
    "华阴": ("华山", "华山北"),
    "海北州": ("海晏",),
}


def _city_rows_mem(q: str) -> list[dict]:
    q = (q or "").strip()
    base = q.removesuffix("市")
    if not base:
        return []
    mem = _get_stations_mem()
    by_city = mem["by_city"]
    seen_tc = set()
    out = []
    for ck in (q, base, base + "市"):
        for r in by_city.get(ck, ()):
            tc = r["telecode"]
            if tc not in seen_tc:
                seen_tc.add(tc)
                out.append(dict(r))
    return out


def city_stations(q: str) -> list[dict]:
    """返回某城市（如“厦门”“南昌”，可带“市”后缀）的城区车站，主站优先。

    城市范围只保留“站名以城市名开头”的车站（厦门/厦门北/厦门高崎、南昌/南昌西/南昌东/南昌南），
    另加 CITY_PROPER 别名（武汉=武昌/汉口），避免把郊县站（如南昌的向塘/进贤）误算进市区。
    """
    q = (q or "").strip()
    base = q.removesuffix("市")
    if not base:
        return []
    all_rows = _city_rows_mem(q)
    proper = set(CITY_PROPER.get(base, ()))
    out = [r for r in all_rows
           if r["name"].startswith(base) or r["name"] in proper or r["name"].removesuffix("站") in proper]
    # WHY: 12306 station_name.js 中少数同名县级站归在地级市名下（如 建德→杭州、上杭→龙岩、兴安→桂林），
    # 而其新建/支线站挂在县级 city 下（建德东/蛟洋/兴安盟）；仅查 city 列会漏掉同名主站甚至错扩到异省同名盟市。
    exact = resolve_station(q)
    if exact and exact["name"] in (q, base, q.removesuffix("站")) and all(
        r["telecode"] != exact["telecode"] for r in out
    ):
        out.insert(0, exact)
    if not out:
        out = all_rows
    out.sort(key=lambda r: (0 if r["name"] in (base, base + "站", q) else 1, r["name"]))
    return out


def city_all_stations(q: str) -> list[dict]:
    """返回 city 列归属该市的全部车站（含郊县站，如泉州→晋江/德化/惠安…）。"""
    q = (q or "").strip()
    base = q.removesuffix("市")
    if not base:
        return []
    all_rows = _city_rows_mem(q)
    exact = resolve_station(q)
    if exact and exact["name"] in (q, base) and all(
        r["telecode"] != exact["telecode"] for r in all_rows
    ):
        all_rows.insert(0, exact)
    all_rows.sort(key=lambda r: (0 if r["name"].startswith(base) else 1, r["name"]))
    return all_rows


def _split_station_tokens(q: str) -> list[str]:
    norm = q.replace("，", ",").replace("、", ",").replace("；", ",").replace(";", ",")
    return [t.strip() for t in norm.split(",") if t.strip()]


def resolve_stations(q: str, expand_city: bool = True, city_mode: str | None = None) -> list[dict]:
    """解析出发/到达为车站列表。

    WHY: 12306 官网/App 在输入框的地名匹配层会把郊县站引到市内主站
    （如建阳→南平市站），但查询接口本身是按电报码精确查的；口径必须显式
    交给调用方，city_mode="single" 保证绝不换站。
    city_mode（优先于 expand_city）五档，与前端「车站范围」下拉一一对应：
      "single"=仅该站本身（站名/电报码精确，绝不换站、不拆分列表）；
      "name"=市内站名以城市名打头的站（`city_stations` 旧 expand_city=True 行为）；
      "string"=token 写作 "城市:字样"，取该市 city 归属且站名含字样的站
        （南平:延平→延平/延平东/延平西）；有冒号但未命中时严禁回退单站；无冒号时退化为 "all"；
      "mixed"=逗号/顿号/分号分隔的站名或电报码列表取并集，各 token 仅按
        单站精确解析（任一 token 未匹配即整体返回空列表，绝不悄悄忽略或做城市展开）；
      "all"=该地级市 city 归属的全部车站（含郊县站）。
    例外口径：安溪站 city='安溪'（非泉州），"all" 档按 city 字段会漏。
    """
    q = (q or "").strip()
    if not q:
        return []
    mode = city_mode or ("name" if expand_city else "single")
    if mode == "single":
        s = resolve_station(q)
        return [s] if s else []

    toks = _split_station_tokens(q)
    if not toks:
        return []

    out, seen = [], set()
    for tok in toks:
        cands: list[dict] = []
        if mode == "string":
            base, sep, pfx = tok.replace("：", ":").partition(":")
            base, pfx = base.strip(), pfx.strip()
            if sep:
                if base:
                    cands = city_all_stations(base)
                    if pfx:
                        cands = [r for r in cands if pfx in r["name"]]
            else:
                cands = city_all_stations(base)
                if not cands:
                    s = resolve_station(base)
                    if s:
                        cands = [s]
        elif mode == "mixed":
            # mixed 档默认把无冒号 token 严格当单个物理站/电报码（防止把城市名“南平”静默忽略或把“厦门”歧义展开），
            # 若显式带冒号修饰符（name:厦门 / all:泉州 / station:厦门 / 南平:延平）则允许与单站混合组合。
            if ":" in tok or "：" in tok:
                head, _, tail = tok.replace("：", ":").partition(":")
                head, tail = head.strip(), tail.strip()
                hl = head.lower()
                if hl == "name" and tail:
                    cands = city_stations(tail)
                elif hl == "all" and tail:
                    cands = city_all_stations(tail)
                elif hl == "station" and tail:
                    s = resolve_station(tail)
                    cands = [s] if s else []
                elif head:
                    cands = city_all_stations(head)
                    if tail:
                        cands = [r for r in cands if tail in r["name"]]
                if not cands:
                    return []
            else:
                s = resolve_station(tok)
                if not s:
                    return []
                cands = [s]
        elif mode == "name":
            cands = city_stations(tok)
            if not cands:
                s = resolve_station(tok)
                if s:
                    cands = [s]
        elif mode == "all":
            cands = city_all_stations(tok)
            if not cands:
                s = resolve_station(tok)
                if s:
                    cands = [s]
        for r in cands:
            if r["telecode"] not in seen:
                seen.add(r["telecode"])
                out.append(r)
    return out


def station_resolve_error(q: str, city_mode: str | None = None) -> str:
    """生成符合当前 city_mode 语义的车站解析失败提示。"""
    if not _get_stations_mem()["all"]:
        return "站名表为空，请先在「爬取数据」页更新车站站名表"
    q_s = (q or "").strip()
    if not q_s:
        return "请输入出发/到达车站或城市"
    if city_mode == "mixed":
        missing = []
        for t in _split_station_tokens(q_s):
            if ":" in t or "：" in t:
                if not resolve_stations(t, city_mode="mixed"):
                    missing.append(t)
            elif not resolve_station(t):
                missing.append(t)
        if missing:
            return f"混合多选仅支持精确站名/电报码或「城市:字样」，未识别：“{'、'.join(missing)}”"
    if city_mode == "string":
        for tok in _split_station_tokens(q_s):
            base, sep, pfx = tok.replace("：", ":").partition(":")
            base, pfx = base.strip(), pfx.strip()
            if sep and not base:
                return f"“{tok}”缺少城市名，请先输入城市再配合站名字样筛选"
            if sep and not city_all_stations(base):
                return f"城市“{base}”不存在或未归属任何车站"
            if sep and pfx:
                return f"城市“{base}”下未找到站名含“{pfx}”的车站"
    if city_mode == "single":
        return f"车站“{q_s}”不存在（①仅该站模式不支持城市名或多站），请确认站名或电报码"
    return f"车站/城市“{q_s}”不存在，请确认名称或先更新车站站名表"


def get_setting(key: str, default=None):
    r = rows("SELECT value FROM settings WHERE key=?", (key,))
    return r[0]["value"] if r else default


GEO_EXPERIMENTAL_KEY = "geo_experimental"


def geo_experimental() -> bool:
    """实验性地理功能总开关（异站换乘 / 同城回退 / 枢纽半径 / 站群规则）。

    WHY: 异站换乘的结论完全由外部坐标与路网推断决定，一个错坐标就能凭空造出“坐 40 分钟公交
    去另一个站”的方案。坐标库与判定规则稳定之前，产品层默认关闭，只保留同一车站内的换乘
    ——那是纯时刻表推理，不依赖任何坐标。环境变量 GEO_EXPERIMENTAL 可覆盖库内设置，
    便于调试与 CI。
    """
    env = os.environ.get("GEO_EXPERIMENTAL")
    if env is not None and str(env).strip() != "":
        return str(env).strip().lower() in ("1", "true", "yes", "on")
    try:
        return str(get_setting(GEO_EXPERIMENTAL_KEY, "0")).strip().lower() in ("1", "true", "yes", "on")
    except Exception:
        return False


def set_setting(key: str, value, bump: bool = False):
    with _write_lock, tx(bump=bump) as conn:
        conn.execute(
            "INSERT INTO settings(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )


def grid_key_for(lat: float | None, lon: float | None) -> str:
    if lat is None or lon is None:
        return ""
    return f"{math.floor(float(lat) * 2.0)}_{math.floor(float(lon) * 2.0)}"


def rail_access_mode_for(dist_m: int | float | None) -> str:
    if dist_m is None:
        return "none"
    d = float(dist_m)
    if d <= 800.0:
        return "walk"
    if d <= 1500.0:
        return "short_bus"
    return "long_bus_or_taxi"


def update_station_coords(
    telecode: str,
    lat: float | None,
    lon: float | None,
    source: str = "manual",
    status: str = "verified",
    confidence: float | None = None,
    issue: str = "",
    transit_zone_id: str | None = None,
    nearest_rail_stop_distance_m: int | None = -1,
    rail_access_mode: str | None = None,
    is_major_hub: bool | None = None,
):
    tc = (telecode or "").strip().upper()
    if status not in ("ok", "verified", "suspect", "missing"):
        raise ValueError("coord_status 必须为 ok / verified / suspect / missing")
    if lat is not None and lon is not None:
        flat, flon = float(lat), float(lon)
        grid = grid_key_for(flat, flon)
        conf = 1.0 if confidence is None and status == "verified" else float(confidence if confidence is not None else 0.9)
    else:
        flat, flon, grid = None, None, ""
        conf = 0.0
        if status in ("ok", "verified"):
            status = "missing"
    now_str = cn_now().isoformat(timespec="seconds")
    with _write_lock, tx(bump=True) as conn:
        existing = conn.execute(
            "SELECT transit_zone_id, nearest_rail_stop_distance_m, rail_access_mode, hub_override FROM stations WHERE telecode=?",
            (tc,),
        ).fetchone()
        if not existing:
            raise ValueError(f"车站电报码“{tc}”不存在")
        zone_val = existing[0] if transit_zone_id is None else str(transit_zone_id).strip()
        dist_val = existing[1] if nearest_rail_stop_distance_m == -1 else (
            None if nearest_rail_stop_distance_m is None else max(0, int(nearest_rail_stop_distance_m))
        )
        if rail_access_mode is not None:
            if rail_access_mode not in ("walk", "short_bus", "long_bus_or_taxi", "none"):
                raise ValueError("rail_access_mode 必须为 walk / short_bus / long_bus_or_taxi / none")
            mode_val = rail_access_mode
        elif nearest_rail_stop_distance_m != -1:
            mode_val = rail_access_mode_for(dist_val)
        else:
            mode_val = existing[2] or "none"
        # WHY: is_major_hub 是质检/重算的物化结果，人工意图必须写 hub_override（NULL=按站名自动），
        # 否则默认枢纽名清单用 or 串起来后无法被显式关闭。
        hub_val = existing[3] if is_major_hub is None else (1 if is_major_hub else 0)
        conn.execute(
            """UPDATE stations
               SET lat=?, lon=?, coord_source=?, coord_updated_at=?, coord_status=?,
                   coord_grid=?, coord_confidence=?, coord_issue=?,
                   transit_zone_id=?, nearest_rail_stop_distance_m=?, rail_access_mode=?, hub_override=?
               WHERE telecode=?""",
            (flat, flon, source, now_str, status, grid, conf, (issue or "").strip(),
             zone_val, dist_val, mode_val, hub_val, tc),
        )


def batch_update_station_coords(items: list[dict]) -> int:
    """单写锁 + 单事务批量更新车站地理与质检字段，避免并发锁冲突与长事务抖动。"""
    if not items:
        return 0
    now_str = cn_now().isoformat(timespec="seconds")
    payload = []
    for it in items:
        lat, lon = it.get("lat"), it.get("lon")
        grid = it.get("grid") or grid_key_for(lat, lon)
        conf = float(it.get("confidence", 0.9 if (lat is not None and lon is not None) else 0.0))
        payload.append((
            lat,
            lon,
            it.get("source") or "geo",
            it.get("updated_at") or now_str,
            it.get("status") or ("ok" if lat is not None and lon is not None else "missing"),
            grid,
            conf,
            it.get("issue") or "",
            it["telecode"],
        ))
    with _write_lock, tx(bump=True) as conn:
        conn.executemany(
            """UPDATE stations
               SET lat=?, lon=?, coord_source=?, coord_updated_at=?, coord_status=?,
                   coord_grid=?, coord_confidence=?, coord_issue=?
               WHERE telecode=?""",
            payload,
        )
    return len(payload)


def batch_update_station_rail_proximity(items: list[dict]) -> int:
    """批量写入火车站最近重轨距离、接驳方式、圈群及大站标记。"""
    if not items:
        return 0
    payload = []
    for it in items:
        dist_m = it.get("nearest_rail_stop_distance_m")
        d_val = None if dist_m is None else max(0, int(dist_m))
        mode_val = it.get("rail_access_mode") or rail_access_mode_for(d_val)
        payload.append((
            it.get("transit_zone_id") or "",
            d_val,
            mode_val,
            1 if it.get("is_major_hub") else 0,
            it["telecode"],
        ))
    with _write_lock, tx(bump=True) as conn:
        conn.executemany(
            """UPDATE stations
               SET transit_zone_id=?, nearest_rail_stop_distance_m=?, rail_access_mode=?, is_major_hub=?
               WHERE telecode=?""",
            payload,
        )
    return len(payload)


def batch_upsert_rail_stops(stops: list[dict]) -> int:
    """批量写入 43 城重轨站点（地铁/轻轨/重轨市域/跨座单轨，排除有轨电车）。"""
    if not stops:
        return 0
    payload = []
    for s in stops:
        lat, lon = float(s["lat"]), float(s["lon"])
        mode = s.get("mode") or "subway"
        if mode not in ("subway", "light_rail", "suburban", "monorail"):
            continue
        payload.append((
            str(s.get("name") or "").strip(),
            str(s.get("city") or "").strip(),
            str(s.get("transit_zone_id") or "").strip(),
            mode,
            round(lat, 6),
            round(lon, 6),
            s.get("grid_key") or grid_key_for(lat, lon),
            str(s.get("source") or "overpass"),
        ))
    if not payload:
        return 0
    with _write_lock, tx(bump=True) as conn:
        conn.executemany(
            """INSERT OR IGNORE INTO rail_transit_stops(name, city, transit_zone_id, mode, lat, lon, grid_key, source)
               VALUES(?,?,?,?,?,?,?,?)""",
            payload,
        )
    return len(payload)


def list_rail_stops(city: str = "") -> list[dict]:
    if city:
        return rows("SELECT * FROM rail_transit_stops WHERE city=? ORDER BY name", (city,))
    return rows("SELECT * FROM rail_transit_stops")


def update_transfer_facilities(items: list[dict], source: str = "official") -> int:
    if not items:
        return 0
    src = "manual" if source == "manual" else "official"
    now_str = cn_now().isoformat(timespec="seconds")
    payload = []
    for it in items:
        status = str(it.get("status") or "unknown").strip().lower()
        if status not in TRANSFER_FACILITY_STATUSES:
            raise ValueError("transfer_facility_status 必须为 listed / not_listed / unknown")
        tc = str(it.get("telecode") or "").strip().upper()
        if not tc:
            continue
        payload.append((status, src, now_str, str(it.get("note") or "").strip(), tc))
    if not payload:
        return 0
    with _write_lock, tx(bump=True) as conn:
        if src == "official":
            # WHY: 人工标注（manual）是人工核对过的结论，官方批量同步不得覆盖它。
            # 坐标链路已有 coord_status!='verified' 同类保护，设施链路此前缺失，
            # 跑一次全量同步就会把所有人工标注抹成 listed/not_listed。
            cur = conn.executemany(
                """UPDATE stations
                   SET transfer_facility_status=?, transfer_facility_source=?,
                       transfer_facility_checked_at=?, transfer_facility_note=?
                   WHERE telecode=?
                     AND (transfer_facility_source IS NULL
                          OR transfer_facility_source != 'manual')""",
                payload,
            )
        else:
            cur = conn.executemany(
                """UPDATE stations
                   SET transfer_facility_status=?, transfer_facility_source=?,
                       transfer_facility_checked_at=?, transfer_facility_note=?
                   WHERE telecode=?""",
                payload,
            )
    # 返回实际影响行数：official 路径下被 manual 保护跳过的站不计入，
    # 否则调用方统计的「已同步 N 站」会把未改动的站也算进去。
    return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0


def set_transfer_facility_manual(telecode: str, status: str, note: str = "") -> dict:
    tc = (telecode or "").strip().upper()
    st = str(status or "").strip().lower()
    if st not in TRANSFER_FACILITY_STATUSES:
        raise ValueError("换乘设施状态必须为 listed / not_listed / unknown")
    if not rows("SELECT 1 FROM stations WHERE telecode=?", (tc,)):
        raise ValueError(f"车站电报码“{tc}”不存在")
    update_transfer_facilities([{"telecode": tc, "status": st, "note": note}], source="manual")
    row = rows(
        """SELECT telecode,name,city,transfer_facility_status,transfer_facility_source,
                  transfer_facility_checked_at,transfer_facility_note
           FROM stations WHERE telecode=?""",
        (tc,),
    )
    return row[0]


def transfer_facility_map(telecodes: list[str] | set[str]) -> dict[str, dict]:
    tcs = list(dict.fromkeys(str(tc).strip().upper() for tc in telecodes if str(tc).strip()))
    if not tcs:
        return {}
    out = {}
    for i in range(0, len(tcs), 100):
        chunk = tcs[i:i + 100]
        ph = ",".join("?" * len(chunk))
        for r in rows(
            f"""SELECT telecode,transfer_facility_status,transfer_facility_source,
                       transfer_facility_checked_at,transfer_facility_note
                FROM stations WHERE telecode IN ({ph})""",
            tuple(chunk),
        ):
            out[r["telecode"]] = r
    return out


def transfer_facility_stats() -> dict:
    rows_ = rows(
        """SELECT transfer_facility_status,transfer_facility_source,COUNT(*) c
           FROM stations GROUP BY transfer_facility_status,transfer_facility_source"""
    )
    out = {"total": 0, "listed": 0, "not_listed": 0, "unknown": 0, "manual": 0}
    for r in rows_:
        n = int(r["c"])
        out["total"] += n
        out[r["transfer_facility_status"] or "unknown"] += n
        if r["transfer_facility_source"] == "manual":
            out["manual"] += n
    return out


def list_transfer_groups() -> list[dict]:
    groups = rows(
        "SELECT id, name, default_extra_min, note, enabled_by_default, connect_mode, hub_telecode, created_at "
        "FROM transfer_groups ORDER BY id ASC"
    )
    if not groups:
        return []
    mem_rows = rows(
        """SELECT m.group_id, m.telecode, s.name, s.city, s.lat, s.lon, s.coord_status
           FROM transfer_group_members m
           LEFT JOIN stations s ON s.telecode = m.telecode
           ORDER BY s.name, m.telecode"""
    )
    by_gid: dict[int, list[dict]] = {}
    for mr in mem_rows:
        by_gid.setdefault(mr["group_id"], []).append({
            "telecode": mr["telecode"],
            "name": mr["name"] or mr["telecode"],
            "city": mr["city"] or "",
            "has_coord": mr["lat"] is not None and mr["lon"] is not None,
            "coord_status": mr["coord_status"] or "missing",
        })
    for g in groups:
        g["enabled_by_default"] = bool(g["enabled_by_default"])
        g["connect_mode"] = g.get("connect_mode") or "full_mesh"
        g["hub_telecode"] = g.get("hub_telecode") or ""
        g["members"] = by_gid.get(g["id"], [])
    return groups


def save_transfer_group(name: str, telecodes: list[str],
                        default_extra_min: int | None = None,
                        note: str = "", enabled_by_default: bool = True,
                        connect_mode: str = "full_mesh",
                        hub_telecode: str = "",
                        group_id: int | None = None) -> dict:
    clean_name = (name or "").strip()
    if not clean_name:
        raise ValueError("换乘组名称不能为空")
    cm = (connect_mode or "full_mesh").strip()
    if cm not in ("full_mesh", "hub_star"):
        raise ValueError("connect_mode 必须为 full_mesh 或 hub_star")
    uniq_tcs = list(dict.fromkeys(str(tc).strip().upper() for tc in telecodes if str(tc).strip()))
    if len(uniq_tcs) < 2:
        raise ValueError("换乘组至少需要包含 2 个车站")
    if len(uniq_tcs) > MAX_TRANSFER_GROUP_MEMBERS:
        raise ValueError(f"换乘组成员数不能超过 {MAX_TRANSFER_GROUP_MEMBERS} 个（防止全连接组合爆炸）")
    if default_extra_min is not None:
        ex_i = int(default_extra_min)
        if cm == "full_mesh" and ex_i < MIN_TRANSFER_GROUP_EXTRA_MIN:
            raise ValueError(f"全连通(full_mesh)换乘组加时不能低于 {MIN_TRANSFER_GROUP_EXTRA_MIN} 分钟")
        if ex_i < 0 or ex_i > 360:
            raise ValueError("换乘组 default_extra_min 必须在 0-360 分钟之间")
        default_extra_min = ex_i
    hub_tc = (hub_telecode or "").strip().upper()
    if cm == "hub_star":
        if not hub_tc or hub_tc not in uniq_tcs:
            raise ValueError("枢纽星型(hub_star)模式必须指定组内的一个核心枢纽站(hub_telecode)")
    else:
        hub_tc = ""

    ph = ",".join("?" * len(uniq_tcs))
    known = {r["telecode"] for r in rows(f"SELECT telecode FROM stations WHERE telecode IN ({ph})", tuple(uniq_tcs))}
    missing = [tc for tc in uniq_tcs if tc not in known]
    if missing:
        raise ValueError(f"换乘组包含未知车站电报码：{', '.join(missing)}")
    now_str = cn_now().isoformat(timespec="seconds")
    en_val = 1 if enabled_by_default else 0
    with _write_lock, tx(bump=True) as conn:
        if group_id is not None:
            cur = conn.execute(
                """UPDATE transfer_groups
                   SET name=?, default_extra_min=?, note=?, enabled_by_default=?, connect_mode=?, hub_telecode=?
                   WHERE id=?""",
                (clean_name, default_extra_min, (note or "").strip(), en_val, cm, hub_tc, group_id),
            )
            if cur.rowcount == 0:
                raise ValueError(f"换乘组 #{group_id} 不存在")
            gid = group_id
            conn.execute("DELETE FROM transfer_group_members WHERE group_id=?", (gid,))
        else:
            existing = conn.execute("SELECT id FROM transfer_groups WHERE name=?", (clean_name,)).fetchone()
            if existing:
                gid = existing[0]
                conn.execute(
                    """UPDATE transfer_groups
                       SET default_extra_min=?, note=?, enabled_by_default=?, connect_mode=?, hub_telecode=?
                       WHERE id=?""",
                    (default_extra_min, (note or "").strip(), en_val, cm, hub_tc, gid),
                )
                conn.execute("DELETE FROM transfer_group_members WHERE group_id=?", (gid,))
            else:
                cur = conn.execute(
                    """INSERT INTO transfer_groups(name, default_extra_min, note, enabled_by_default, connect_mode, hub_telecode, created_at)
                       VALUES(?,?,?,?,?,?,?)""",
                    (clean_name, default_extra_min, (note or "").strip(), en_val, cm, hub_tc, now_str),
                )
                gid = cur.lastrowid
        conn.executemany(
            "INSERT INTO transfer_group_members(group_id, telecode) VALUES(?,?)",
            [(gid, tc) for tc in uniq_tcs],
        )
    return next(g for g in list_transfer_groups() if g["id"] == gid)


def delete_transfer_group(group_id: int) -> bool:
    with _write_lock, tx(bump=True) as conn:
        cur = conn.execute("DELETE FROM transfer_groups WHERE id=?", (group_id,))
        return cur.rowcount > 0


def list_transfer_pair_overrides() -> list[dict]:
    return rows(
        """SELECT p.id, p.a_telecode, sa.name AS a_name, sa.city AS a_city,
                  p.b_telecode, sb.name AS b_name, sb.city AS b_city,
                  p.mode, p.custom_extra_min, p.note, p.created_at, p.updated_at
           FROM transfer_pair_overrides p
           LEFT JOIN stations sa ON sa.telecode = p.a_telecode
           LEFT JOIN stations sb ON sb.telecode = p.b_telecode
           ORDER BY p.id DESC"""
    )


def save_transfer_pair_override(tc1: str, tc2: str, mode: str,
                                custom_extra_min: int | None = None,
                                note: str = "") -> dict:
    t1 = (tc1 or "").strip().upper()
    t2 = (tc2 or "").strip().upper()
    if not t1 or not t2 or t1 == t2:
        raise ValueError("站对必须包含两个不同的有效车站")
    if mode not in ("allow", "block"):
        raise ValueError("站对规则类型必须为 allow 或 block")
    ex_min = None
    if mode == "allow" and custom_extra_min is not None:
        ex_i = int(custom_extra_min)
        if ex_i < 0 or ex_i > 360:
            raise ValueError("站对自定义加时必须在 0-360 分钟之间")
        ex_min = ex_i
    known = {r["telecode"] for r in rows("SELECT telecode FROM stations WHERE telecode IN (?,?)", (t1, t2))}
    if t1 not in known or t2 not in known:
        raise ValueError(f"存在未知车站电报码：{t1}, {t2}")
    a_tc, b_tc = (t1, t2) if t1 <= t2 else (t2, t1)
    now_str = cn_now().isoformat(timespec="seconds")
    with _write_lock, tx(bump=True) as conn:
        conn.execute(
            """INSERT INTO transfer_pair_overrides(a_telecode, b_telecode, mode, custom_extra_min, note, created_at, updated_at)
               VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(a_telecode, b_telecode) DO UPDATE SET
                 mode=excluded.mode, custom_extra_min=excluded.custom_extra_min,
                 note=excluded.note, updated_at=excluded.updated_at""",
            (a_tc, b_tc, mode, ex_min, (note or "").strip(), now_str, now_str),
        )
    return next(
        p for p in list_transfer_pair_overrides()
        if p["a_telecode"] == a_tc and p["b_telecode"] == b_tc
    )


def delete_transfer_pair_override(pair_id: int) -> bool:
    with _write_lock, tx(bump=True) as conn:
        cur = conn.execute("DELETE FROM transfer_pair_overrides WHERE id=?", (pair_id,))
        return cur.rowcount > 0


# ---------------- 车次改号映射 ----------------
# WHY: 国铁重编车次号后，同一物理车次会以两套 (train_no, station_train_code) 同时存在于
# 库里——旧批次抓的时刻表/票价一套、新批次抓的大屏/余票另一套。数字段不一定对应、字母头
# 也可能从 D 变成 T/K，任何“按车次号相等”的关联都会断掉。这里存人工确认或脚本学到的高置信
# 映射，供 transfer 在精确匹配失败后按确定性的别名继续查找（而不是靠猜）。


def list_train_aliases(limit: int = 500) -> list[dict]:
    n = max(1, min(int(limit or 500), 5000))
    return rows(
        """SELECT id, old_train_no, old_code, new_train_no, new_code,
                  source, confidence, note, created_at, updated_at
           FROM train_code_aliases ORDER BY id DESC LIMIT ?""", (n,))


def save_train_alias(old_train_no: str, old_code: str, new_train_no: str, new_code: str,
                     source: str = "manual", confidence: float = 1.0, note: str = "") -> dict:
    """登记一条改号映射。old/new 任一端的 train_no 可以留空（只按车次号对齐）。"""
    o_no = str(old_train_no or "").strip().upper()[:64]
    o_code = str(old_code or "").strip().upper()[:64]
    n_no = str(new_train_no or "").strip().upper()[:64]
    n_code = str(new_code or "").strip().upper()[:64]
    if not (o_code or o_no) or not (n_code or n_no):
        raise ValueError("改号映射的旧、新两端至少要各有一个车次号或 train_no")
    if o_no == n_no and o_code == n_code:
        raise ValueError("改号映射两端完全相同，无需登记")
    src = (source or "manual").strip().lower()
    if src not in ("manual", "auto"):
        raise ValueError("source 必须为 manual 或 auto")
    conf = float(confidence if confidence is not None else 1.0)
    # WHY: NaN 与任何比较都为 False，会绕过下面的钳制；sqlite3 还会把 NaN 绑定为 NULL
    # 撞 NOT NULL 约束（IntegrityError 而非干净的 ValueError），必须显式拦截。
    if not math.isfinite(conf):
        raise ValueError("confidence 必须是有限数值")
    conf = 0.0 if conf < 0 else (1.0 if conf > 1 else conf)
    now_str = cn_now().isoformat(timespec="seconds")
    with _write_lock, tx(bump=True) as conn:
        conn.execute(
            """INSERT INTO train_code_aliases(old_train_no, old_code, new_train_no, new_code,
                   source, confidence, note, created_at, updated_at)
               VALUES(?,?,?,?,?,?,?,?,?)
               ON CONFLICT(old_train_no, old_code, new_train_no, new_code) DO UPDATE SET
                 source=excluded.source, confidence=excluded.confidence,
                 note=excluded.note, updated_at=excluded.updated_at""",
            (o_no, o_code, n_no, n_code, src, conf, (note or "").strip()[:200], now_str, now_str),
        )
    return next(
        r for r in rows(
            """SELECT id, old_train_no, old_code, new_train_no, new_code,
                      source, confidence, note, created_at, updated_at
               FROM train_code_aliases
               WHERE old_train_no=? AND old_code=? AND new_train_no=? AND new_code=?""",
            (o_no, o_code, n_no, n_code))
    )


def delete_train_alias(alias_id: int) -> bool:
    with _write_lock, tx(bump=True) as conn:
        return conn.execute("DELETE FROM train_code_aliases WHERE id=?", (alias_id,)).rowcount > 0


def save_train_aliases_many(entries: list[dict]) -> int:
    """批量登记改号映射：单个事务 + 只 bump 一次版本。

    WHY: 逐条 save_train_alias 会产生 N 次提交与 N 次数据版本 bump，搜索端的内存缓存
    会被反复作废重建；且别名索引的多次读之间能看到中间状态（撕裂窗口）。
    整批原子可见后，搜索端要么看到旧映射、要么看到全部新映射。
    """
    if not entries:
        return 0
    now_str = cn_now().isoformat(timespec="seconds")
    saved = 0
    with _write_lock, tx(bump=True) as conn:
        for e in entries:
            try:
                conn.execute(
                    """INSERT INTO train_code_aliases(old_train_no, old_code, new_train_no, new_code,
                           source, confidence, note, created_at, updated_at)
                       VALUES(?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(old_train_no, old_code, new_train_no, new_code) DO UPDATE SET
                         source=excluded.source, confidence=excluded.confidence,
                         note=excluded.note, updated_at=excluded.updated_at""",
                    ((e.get("old_train_no") or "").strip().upper()[:64],
                     (e.get("old_code") or "").strip().upper()[:64],
                     (e.get("new_train_no") or "").strip().upper()[:64],
                     (e.get("new_code") or "").strip().upper()[:64],
                     e.get("source") or "manual",
                     e.get("confidence", 1.0),
                     (e.get("note") or "").strip()[:200], now_str, now_str),
                )
                saved += 1
            except Exception:
                continue
    return saved


def train_alias_map() -> dict[str, dict[str, str]]:
    """构建可用于查找的别名索引（严格 1:1，一对多/多对一的任一侧都不参与自动关联）。

    WHY: 一对多（同一旧车次被拆成两趟）或多对一（两趟旧车次合并）都属于“不确定”的情形，
    自动解析时一律不用；这些映射仍保留在表里供人工排查，只是不参与自动关联。
    判重属于“会删方案”的剪枝，必须两侧都唯一才认——否则“旧号歧义、反向看似唯一”的
    映射会把 D1234 与 T1234/T1235 中的某一趟误当成同一趟车剪掉。
    """
    def _buckets(key_col: str, val_col: str) -> dict[str, set[str]]:
        buckets: dict[str, set[str]] = {}
        # WHY UPPER 归一：UNIQUE 约束区分大小写，第三方直接写库可能落进 'd1234' 与 'D1234'
        # 两行；不归一会被误判成歧义（一对多），已登记的映射静默失效。
        for r in rows(
            f"""SELECT UPPER({key_col}) AS k, UPPER({val_col}) AS v FROM train_code_aliases
                WHERE {key_col} <> '' AND {val_col} <> ''"""
        ):
            buckets.setdefault(r["k"], set()).add(r["v"])
        return buckets

    fwd_code, rev_code = _buckets("old_code", "new_code"), _buckets("new_code", "old_code")
    fwd_no, rev_no = _buckets("old_train_no", "new_train_no"), _buckets("new_train_no", "old_train_no")

    def _merge(fwd: dict[str, set[str]], rev: dict[str, set[str]]) -> dict[str, str]:
        out: dict[str, str] = {}
        for k in set(fwd) | set(rev):
            f, r = fwd.get(k, set()), rev.get(k, set())
            if len(f) == 1 and not r:
                v = next(iter(f))
                # WHY: 还要求 v 在反向也不是“多对一”汇入的，否则 k→v 虽然单侧唯一，
                # v 的身份仍是歧义的（多个旧号合并），不能参与判重/自动解析。
                if len(rev.get(v, set())) <= 1:
                    out[k] = v
            elif len(r) == 1 and not f:
                v = next(iter(r))
                if len(fwd.get(v, set())) <= 1:
                    out[k] = v
            elif len(f) == 1 and len(r) == 1 and next(iter(f)) == next(iter(r)):
                out[k] = next(iter(f))
        return out

    return {"code": _merge(fwd_code, rev_code), "train_no": _merge(fwd_no, rev_no)}
