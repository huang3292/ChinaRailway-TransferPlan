"""车次改号映射的自动学习。

WHY: 国铁重编车次号后，同一物理车次会以两套身份同时留在库里——旧批次抓的列车时刻表
（`train_stops`，按 train_no）与票价，新批次抓的车站大屏/余票（`station_trains`）。
数字段不一定对应、字母头也可能从 D 变成 T/K，任何“按车次号相等”的关联都会断。

这里用**不随改号变化的物理指纹**把两套身份配对：同一车站 + 同一到达/发车时刻 +
同一始发终到站。只采纳双向唯一（1:1）的证据；一对多、多对一说明数据本身有歧义
（例如同站同刻的冗余记录、或一天内折返的两趟），一律不写，留给人确认。
"""
from __future__ import annotations

from . import db

# 大屏行与时刻表停站按“同站 + 同到发时刻 + 不同 train_no”对齐。
# 时刻用 GLOB 限定为 HH:MM，排除 '----'（始发/终到站未给时刻）与空串。
# hits 按物理站点去重：同一 train_no 跨日期的重复快照行不该虚增置信度。
_JOIN_SQL = """
SELECT s.train_no AS s_no, s.station_train_code AS s_code,
       s.start_station_name AS s_start, s.end_station_name AS s_end,
       t.train_no AS t_no, t.station_train_code AS t_code,
       COUNT(DISTINCT s.station_telecode || '|' || s.arrive_time) AS hits
FROM station_trains s
JOIN train_stops t
  ON t.telecode = s.station_telecode
 AND t.arrive_time = s.arrive_time
 AND t.start_time = s.start_time
 AND t.train_no <> s.train_no
WHERE COALESCE(s.train_no, '') <> ''
  AND COALESCE(t.train_no, '') <> ''
  AND s.arrive_time GLOB '[0-2][0-9]:[0-5][0-9]'
  AND s.start_time GLOB '[0-2][0-9]:[0-5][0-9]'
GROUP BY s.train_no, s.station_train_code, s.start_station_name, s.end_station_name,
         t.train_no, t.station_train_code
ORDER BY hits DESC, s.train_no
LIMIT ?
"""

_ROUTE_SQL = """
SELECT train_no, station_no, station_name, station_train_code
FROM train_stops
WHERE train_no IN ({ph})
ORDER BY train_no, station_no, train_date DESC
"""

# WHY: 唯一性判定不能用 LIMIT 截断后的窗口——超过窗口的冲突证据（hits 更少、排序靠后）
# 会让窗口内看起来“双向唯一”，把假 1:1 写进映射表，进而误剪真实方案。
# 两个聚合查询在**全量**连接上统计对侧**物理身份**（train_no）的去重数，作为唯一性的权威依据。
# WHY 按 train_no 而非 (train_no, code) 分组：同一物理车次跨日期快照的 station_train_code
# 可能变化（调图改码），按码分组会把“一个身份对多个对侧身份”拆成多个假 1:1。
_UNIQ_CNT_S = """
SELECT s.train_no AS no,
       COUNT(DISTINCT t.train_no) AS cnt
FROM station_trains s
JOIN train_stops t
  ON t.telecode = s.station_telecode
 AND t.arrive_time = s.arrive_time
 AND t.start_time = s.start_time
 AND t.train_no <> s.train_no
WHERE COALESCE(s.train_no, '') <> ''
  AND COALESCE(t.train_no, '') <> ''
  AND s.arrive_time GLOB '[0-2][0-9]:[0-5][0-9]'
  AND s.start_time GLOB '[0-2][0-9]:[0-5][0-9]'
GROUP BY s.train_no
"""

_UNIQ_CNT_T = """
SELECT t.train_no AS no,
       COUNT(DISTINCT s.train_no) AS cnt
FROM station_trains s
JOIN train_stops t
  ON t.telecode = s.station_telecode
 AND t.arrive_time = s.arrive_time
 AND t.start_time = s.start_time
 AND t.train_no <> s.train_no
WHERE COALESCE(s.train_no, '') <> ''
  AND COALESCE(t.train_no, '') <> ''
  AND s.arrive_time GLOB '[0-2][0-9]:[0-5][0-9]'
  AND s.start_time GLOB '[0-2][0-9]:[0-5][0-9]'
GROUP BY t.train_no
"""


def _routes(train_nos: list[str]) -> dict[str, tuple[str, str, str]]:
    """返回 {train_no: (始发站名, 终到站名, 该车次最后一次抓取用的车次号)}。"""
    out: dict[str, tuple[str, str, str]] = {}
    if not train_nos:
        return out
    ph = ",".join("?" * len(train_nos))
    rows = db.rows(_ROUTE_SQL.format(ph=ph), tuple(train_nos))
    first: dict[str, tuple[int, str]] = {}
    last: dict[str, tuple[int, str]] = {}
    codes: dict[str, str] = {}
    for r in rows:
        tn = r["train_no"]
        no = r["station_no"]
        nm = (r["station_name"] or "").strip()
        if no is None:
            continue
        if tn not in first or no < first[tn][0]:
            first[tn] = (no, nm)
        if tn not in last or no > last[tn][0]:
            last[tn] = (no, nm)
        if r["station_train_code"]:
            codes.setdefault(tn, str(r["station_train_code"]).strip().upper())
    for tn, (_, nm) in first.items():
        out[tn] = (nm, last.get(tn, (0, ""))[1], codes.get(tn, ""))
    return out


def learn(dry_run: bool = True, limit: int = 2000) -> dict:
    """扫描库内数据，产出（或写入）改号候选映射。

    dry_run=True 只返回候选，不落库；确认后再以 dry_run=False 应用。
    """
    cap = max(10, min(int(limit or 2000), 20000))
    joined = db.rows(_JOIN_SQL, (cap,))
    cands = []
    for r in joined:
        s_code = (r["s_code"] or "").strip().upper()
        t_code = (r["t_code"] or "").strip().upper()
        # 车次号已经相同：这本就能靠 by_code/by_route 关联上，不需要改号映射
        if not s_code or not t_code or s_code == t_code:
            continue
        cands.append(r)

    routes = _routes(sorted({r["t_no"] for r in cands}))
    pairs = []
    for r in cands:
        first, last, _code = routes.get(r["t_no"], ("", "", ""))
        s_start = (r["s_start"] or "").strip()
        s_end = (r["s_end"] or "").strip()
        # 始发/终到站必须同向一致：同站同刻但方向相反的两趟车（折返）不能配对
        if s_start and first and s_start != first:
            continue
        if s_end and last and s_end != last:
            continue
        pairs.append({
            "old_train_no": r["s_no"], "old_code": (r["s_code"] or "").strip().upper(),
            "new_train_no": r["t_no"], "new_code": (r["t_code"] or "").strip().upper(),
            "hits": int(r["hits"] or 0),
        })

    # 双向唯一：同一旧身份只能对应一个新身份，反之亦然（以全量聚合为准，见 _UNIQ_CNT_*）
    a2b: dict[tuple, set] = {}
    b2a: dict[tuple, set] = {}
    for p in pairs:
        a = (p["old_train_no"], p["old_code"])
        b = (p["new_train_no"], p["new_code"])
        a2b.setdefault(a, set()).add(b)
        b2a.setdefault(b, set()).add(a)
    cnt_s = {r["no"]: int(r["cnt"] or 0) for r in db.rows(_UNIQ_CNT_S)}
    cnt_t = {r["no"]: int(r["cnt"] or 0) for r in db.rows(_UNIQ_CNT_T)}
    unique, ambiguous = [], 0
    seen: set[tuple] = set()
    for p in pairs:
        a = (p["old_train_no"], p["old_code"])
        b = (p["new_train_no"], p["new_code"])
        # 物理身份 = train_no：按 train_no 统计的对侧去重数必须为 1（见 _UNIQ_CNT_* 注释）
        if (len(a2b[a]) != 1 or len(b2a[b]) != 1
                or cnt_s.get(p["old_train_no"], 1) != 1 or cnt_t.get(p["new_train_no"], 1) != 1):
            ambiguous += 1
            continue
        if (a, b) in seen:
            continue
        seen.add((a, b))
        unique.append(p)

    saved = 0
    if not dry_run and unique:
        # WHY 批量单事务：逐条 save_train_alias 会 N 次提交 + N 次版本 bump（搜索缓存反复失效），
        # 且别名索引的多次读之间能看到中间状态；整批原子可见后不会撕裂。
        saved = db.save_train_aliases_many([
            {
                "old_train_no": p["old_train_no"], "old_code": p["old_code"],
                "new_train_no": p["new_train_no"], "new_code": p["new_code"],
                "source": "auto",
                "confidence": min(0.99, 0.6 + 0.1 * min(p["hits"], 4)),
                "note": f"auto: 同站到发时刻一致 x{p['hits']}",
            }
            for p in unique
        ])

    return {
        "dry_run": bool(dry_run),
        "scanned": len(joined),
        "matched": len(pairs),
        "ambiguous": ambiguous,
        "proposals": unique[:200],
        "proposal_count": len(unique),
        "saved": saved,
        "note": "自动候选只用“同站 + 同到发时刻 + 同始发终到站 + 双向唯一”的证据；"
                "有歧义的一律不写，可用 /api/train_aliases 人工补充确认。",
    }
