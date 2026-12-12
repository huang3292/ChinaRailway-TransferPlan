"""安全导入其他 rail.db：完全覆盖业务数据或增量合并，始终保留本地规则。"""
import sqlite3
from pathlib import Path

from . import db

BUSINESS_TABLES = (
    "stations", "rail_transit_stops", "raw_payloads", "station_screen_coverage",
    "station_trains", "train_stops", "tickets", "prices",
)
RAW_ID_TABLES = ("station_screen_coverage", "station_trains", "train_stops", "tickets", "prices")
UNIQUE_KEYS = {
    "stations": ("telecode",),
    "rail_transit_stops": ("name", "city", "mode", "lat", "lon"),
    "station_screen_coverage": ("station_telecode", "service_date"),
    "station_trains": ("station_telecode", "station_train_code", "station_train_date"),
    "train_stops": ("train_no", "train_date", "station_no"),
    "tickets": ("train_no", "train_date", "from_telecode", "to_telecode"),
    "prices": ("train_no", "train_date", "from_station_no", "to_station_no", "seat_type"),
}
REQUIRED_COLUMNS = {
    "stations": {"telecode", "name"},
    "raw_payloads": {"id", "api_type", "source", "fetched_at", "payload"},
    "station_screen_coverage": {"station_telecode", "service_date", "status", "fetched_at"},
    "station_trains": {"station_telecode", "station_train_code", "station_train_date"},
    "train_stops": {"train_no", "train_date", "station_no", "station_name"},
    "tickets": {"train_no", "train_date", "from_telecode", "to_telecode"},
    "prices": {"train_no", "train_date", "from_station_no", "to_station_no", "seat_type"},
}
for _table in RAW_ID_TABLES:
    REQUIRED_COLUMNS.setdefault(_table, set()).add("raw_id")

STATION_OVERRIDE_GROUPS = (
    (
        ("lat", "lon", "coord_source", "coord_updated_at", "coord_status", "coord_grid",
         "coord_confidence", "coord_issue", "transit_zone_id", "nearest_rail_stop_distance_m",
         "rail_access_mode"),
        "coord_status='verified' OR coord_source='manual'",
    ),
    (
        ("is_major_hub",),
        "is_major_hub=1",
    ),
    (
        ("transfer_facility_status", "transfer_facility_source",
         "transfer_facility_checked_at", "transfer_facility_note"),
        "transfer_facility_source='manual'",
    ),
)
STATION_OVERRIDE_COLUMNS = tuple(c for columns, _ in STATION_OVERRIDE_GROUPS for c in columns)


def _table_columns(conn: sqlite3.Connection, table: str, schema: str = "main") -> list[str]:
    return [r[1] for r in conn.execute(f"PRAGMA {schema}.table_info({table})")]


def validate_source(source_path: str | Path) -> dict:
    path = Path(source_path)
    if not path.is_file() or path.stat().st_size < 100:
        raise ValueError("不是有效的 SQLite 数据库文件")
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        check = conn.execute("PRAGMA integrity_check").fetchone()[0]
        if check != "ok":
            raise ValueError(f"源数据库完整性检查失败：{check}")
        fk = conn.execute("PRAGMA foreign_key_check").fetchone()
        if fk is not None:
            raise ValueError(f"源数据库外键检查失败：{tuple(fk)}")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        missing_tables = [t for t in REQUIRED_COLUMNS if t not in tables]
        if missing_tables:
            raise ValueError("源数据库缺少必需表：" + ", ".join(missing_tables))
        for table, required in REQUIRED_COLUMNS.items():
            cols = set(_table_columns(conn, table))
            missing = required - cols
            if missing:
                raise ValueError(f"源数据库 {table} 缺少必需列：" + ", ".join(sorted(missing)))
        counts = {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in BUSINESS_TABLES if t in tables}
        return counts
    finally:
        conn.close()


def backup_current() -> Path:
    backup_dir = db.DB_PATH.parent / "backups"
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = db.cn_now().strftime("%Y%m%d-%H%M%S-%f")
    target = backup_dir / f"rail-before-import-{stamp}.db"
    src = sqlite3.connect(db.DB_PATH)
    dst = sqlite3.connect(target)
    try:
        src.backup(dst)
        dst.commit()
        check = dst.execute("PRAGMA integrity_check").fetchone()[0]
        if check != "ok":
            raise ValueError(f"备份完整性检查失败：{check}")
    finally:
        dst.close()
        src.close()
    return target


def _common_columns(conn: sqlite3.Connection, table: str, include_id: bool = False) -> list[str]:
    dst = set(_table_columns(conn, table, "main"))
    cols = [c for c in _table_columns(conn, table, "src") if c in dst]
    if not include_id and "id" in cols:
        cols.remove("id")
    return cols


def _insert_sql(table: str, columns: list[str], conflict: str = "") -> str:
    cols = ",".join(columns)
    marks = ",".join("?" for _ in columns)
    sql = f"INSERT INTO main.{table}({cols}) VALUES({marks})"
    if conflict:
        keys = ",".join(UNIQUE_KEYS[table])
        updates = ",".join(f"{c}=excluded.{c}" for c in columns if c not in UNIQUE_KEYS[table])
        sql += f" ON CONFLICT({keys}) DO UPDATE SET {updates}"
    return sql


def _source_expr(conn: sqlite3.Connection, table: str, column: str, remap_raw: bool) -> str:
    if remap_raw and column == "raw_id":
        return f"(SELECT new_id FROM raw_id_map WHERE old_id=src.{table}.raw_id)"
    return f"src.{table}.{column}"


def _copy_table(conn: sqlite3.Connection, table: str, include_id: bool = False,
                remap_raw: bool = False) -> int:
    cols = _common_columns(conn, table, include_id=include_id)
    if not cols:
        return 0
    names = ",".join(cols)
    source_cols = ",".join(_source_expr(conn, table, c, remap_raw) for c in cols)
    cur = conn.execute(f"INSERT INTO main.{table}({names}) SELECT {source_cols} FROM src.{table}")
    return max(0, cur.rowcount)


def _upsert_table(conn: sqlite3.Connection, table: str, columns: list[str] | None = None,
                  remap_raw: bool = False) -> int:
    cols = columns or _common_columns(conn, table)
    if not cols:
        return 0
    names = ",".join(cols)
    source_cols = ",".join(_source_expr(conn, table, c, remap_raw) for c in cols)
    keys = ",".join(UNIQUE_KEYS[table])
    updates = ",".join(f"{c}=excluded.{c}" for c in cols if c not in UNIQUE_KEYS[table])
    cur = conn.execute(
        f"INSERT INTO main.{table}({names}) SELECT {source_cols} FROM src.{table} WHERE 1 "
        f"ON CONFLICT({keys}) DO UPDATE SET {updates}"
    )
    return max(0, cur.rowcount)


def _save_station_overrides(conn: sqlite3.Connection) -> None:
    # WHY: 完全覆盖必须连“源库已不存在的本地车站”也保留人工字段，否则这些字段会随旧车站行一起消失。
    conn.execute(
        """CREATE TEMP TABLE local_station_overrides AS
           SELECT * FROM main.stations
           WHERE coord_status='verified' OR coord_source='manual'
              OR transfer_facility_source='manual' OR is_major_hub=1"""
    )


def _restore_station_overrides(conn: sqlite3.Connection) -> None:
    station_cols = _table_columns(conn, "stations")
    saved_cols = [c for c in _table_columns(conn, "local_station_overrides", "temp")
                  if c in station_cols and c != "id"]
    saved_set = set(saved_cols)
    for columns, condition in STATION_OVERRIDE_GROUPS:
        present = [c for c in columns if c in saved_set]
        if not present:
            continue
        assignments = ",".join(
            f"{c}=(SELECT {c} FROM local_station_overrides o WHERE o.telecode=stations.telecode)"
            for c in present
        )
        conn.execute(
            f"""UPDATE main.stations SET {assignments}
                WHERE telecode IN (SELECT telecode FROM local_station_overrides WHERE {condition})"""
        )
    names = ",".join(saved_cols)
    conn.execute(
        f"""INSERT OR IGNORE INTO main.stations({names})
            SELECT {names} FROM local_station_overrides o
            WHERE NOT EXISTS (SELECT 1 FROM main.stations s WHERE s.telecode=o.telecode)"""
    )
    conn.execute("DROP TABLE local_station_overrides")


def _replace_business_data(conn: sqlite3.Connection) -> dict:
    _save_station_overrides(conn)
    src_tables = {r[0] for r in conn.execute("SELECT name FROM src.sqlite_master WHERE type='table'")}
    counts = {}
    for table in reversed(BUSINESS_TABLES):
        if table not in src_tables:
            continue
        conn.execute(f"DELETE FROM main.{table}")
        counts[table] = _copy_table(conn, table, include_id=(table == "raw_payloads"))
    _restore_station_overrides(conn)
    return counts


def _merge_raw_payloads(conn: sqlite3.Connection) -> int:
    conn.execute("CREATE TEMP TABLE raw_id_map(old_id INTEGER PRIMARY KEY,new_id INTEGER)")
    cols = _common_columns(conn, "raw_payloads", include_id=True)
    insert_cols = [c for c in cols if c != "id"]
    rows = conn.execute(f"SELECT id,{','.join(insert_cols)} FROM src.raw_payloads ORDER BY id").fetchall()
    sql = _insert_sql("raw_payloads", insert_cols)
    for row in rows:
        cur = conn.execute(sql, tuple(row)[1:])
        conn.execute("INSERT INTO raw_id_map(old_id,new_id) VALUES(?,?)", (row[0], cur.lastrowid))
    return len(rows)


def _merge_business_data(conn: sqlite3.Connection) -> dict:
    counts = {"raw_payloads": _merge_raw_payloads(conn)}
    _save_station_overrides(conn)
    counts["stations"] = _upsert_table(conn, "stations")
    _restore_station_overrides(conn)
    if "rail_transit_stops" in {r[0] for r in conn.execute("SELECT name FROM src.sqlite_master WHERE type='table'")}:
        counts["rail_transit_stops"] = _upsert_table(conn, "rail_transit_stops")
    counts["station_screen_coverage"] = _upsert_table(
        conn, "station_screen_coverage", remap_raw=True
    )
    # WHY: 空大屏没有 station_trains 行，但 coverage 仍是权威快照；只按源站行删除会留下旧车次。
    # WHY 快照键: 快照单位是“站 + 查询日”，不是 station_train_date —— 跨零点车的
    # station_train_date 是前一开行日，按它删会漏掉同一查询日里的这些行，使“该站该日已确认无车”
    # 之后仍有残留；旧库 query_date 为空时才退回 station_train_date 比对
    # （与 importer._apply_screen_context 的删除口径保持一致）。
    conn.execute(
        """DELETE FROM main.station_trains
           WHERE EXISTS (
             SELECT 1 FROM (
               SELECT station_telecode AS tc,
                      COALESCE(NULLIF(query_date,''), station_train_date) AS d
                 FROM src.station_trains
               UNION
               SELECT station_telecode AS tc, service_date AS d
                 FROM src.station_screen_coverage
             ) snap
             WHERE snap.tc=main.station_trains.station_telecode
               AND (main.station_trains.query_date=snap.d
                    OR (COALESCE(main.station_trains.query_date,'')=''
                        AND main.station_trains.station_train_date=snap.d))
           )"""
    )
    counts["station_trains"] = _copy_table(conn, "station_trains", remap_raw=True)
    conn.execute(
        """DELETE FROM main.train_stops
           WHERE EXISTS (SELECT 1 FROM src.train_stops s
             WHERE s.train_no=main.train_stops.train_no AND s.train_date=main.train_stops.train_date)"""
    )
    counts["train_stops"] = _copy_table(conn, "train_stops", remap_raw=True)
    counts["tickets"] = _upsert_table(conn, "tickets", remap_raw=True)
    counts["prices"] = _upsert_table(conn, "prices", remap_raw=True)
    conn.execute("DROP TABLE raw_id_map")
    return counts


def import_db(source_path: str | Path, mode: str = "merge") -> dict:
    if mode not in ("merge", "replace"):
        raise ValueError("mode 必须为 merge 或 replace")
    source_path = Path(source_path)
    if source_path.resolve() == db.DB_PATH.resolve():
        raise ValueError("源数据库与当前数据库相同，无需导入")
    db.init_db()
    validate_source(source_path)
    conn = db.get_conn()
    with db._write_lock:
        backup = backup_current()
        conn.execute("ATTACH DATABASE ? AS src", (str(source_path.resolve()),))
        try:
            with db.tx() as tx:
                counts = _replace_business_data(tx) if mode == "replace" else _merge_business_data(tx)
                fk = tx.execute("PRAGMA foreign_key_check").fetchone()
                if fk is not None:
                    raise ValueError(f"导入后外键检查失败：{tuple(fk)}")
            conn.execute("DETACH DATABASE src")
        except Exception:
            try:
                conn.execute("DETACH DATABASE src")
            except Exception:
                pass
            raise
    db.bump_data_version()
    return {"mode": mode, "backup": str(backup), "counts": counts}
