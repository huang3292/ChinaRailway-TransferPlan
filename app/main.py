import json
import os
import re
import sqlite3
import tempfile
import threading
import time
import uuid
from datetime import date as dt_date, datetime

import types as _types
from typing import Any as _Any, Union as _Union, get_args as _get_args, get_origin as _get_origin, get_type_hints as _get_type_hints


class HTTPException(Exception):
    def __init__(self, status_code: int, detail: str = ""):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class UploadFile:
    def __init__(self, filename: str = "", content: bytes = b""):
        self.filename = filename
        self._content = content

    async def read(self) -> bytes:
        return self._content


class FileResponse:
    def __init__(self, path):
        self.path = str(path)


class StaticFiles:
    def __init__(self, directory):
        self.directory = str(directory)


def _coerce_field(val, tp):
    if tp is None or tp is _Any:
        return val
    origin = _get_origin(tp)
    if origin in (_types.UnionType, _Union):
        args = _get_args(tp)
        if val is None and any(a is type(None) for a in args):
            return None
        non_none = [a for a in args if a is not type(None)]
        if val == "" and len(non_none) == 1 and non_none[0] in (int, float):
            return None
        if len(non_none) == 1:
            return _coerce_field(val, non_none[0])
        return val
    if origin is list:
        item_tp = (_get_args(tp) or (_Any,))[0]
        return [_coerce_field(x, item_tp) for x in (val or [])]
    if isinstance(tp, type) and issubclass(tp, BaseModel) and isinstance(val, dict):
        return tp(**val)
    if tp is bool and not isinstance(val, bool):
        return str(val).strip().lower() in ("1", "true", "yes", "on") if isinstance(val, str) else bool(val)
    if tp is str and val is not None and not isinstance(val, str):
        return str(val)
    if tp is int and not isinstance(val, int):
        return int(val)
    if tp is float and not isinstance(val, float):
        return float(val)
    return val


class BaseModel:
    def __init__(self, **kw):
        cls = self.__class__
        try:
            hints = _get_type_hints(cls, globalns=globals(), localns=locals())
        except Exception:
            hints = dict(getattr(cls, "__annotations__", {}))
        for k, tp in hints.items():
            if k in kw:
                setattr(self, k, _coerce_field(kw[k], tp))
            elif hasattr(cls, k):
                val = getattr(cls, k)
                setattr(self, k, list(val) if isinstance(val, list) else dict(val) if isinstance(val, dict) else val)
            else:
                raise ValueError(f"缺少必填字段: {k}")
        for k, v in kw.items():
            if k not in hints:
                setattr(self, k, v)

    def model_dump(self, exclude=None):
        ex = exclude or set()
        return {k: v for k, v in self.__dict__.items() if k not in ex}


class _Route:
    def __init__(self, methods: set[str], path: str, endpoint):
        self.methods = methods
        self.path = path
        self.endpoint = endpoint


class MiniApp:
    def __init__(self, title: str = ""):
        self.title = title
        self.routes: list[_Route] = []
        self.startup_handlers: list = []
        self.mounts: list[tuple[str, StaticFiles]] = []

    def on_event(self, event: str):
        def _dec(fn):
            if event == "startup":
                self.startup_handlers.append(fn)
            return fn
        return _dec

    def _add(self, method: str, path: str):
        def _dec(fn):
            self.routes.append(_Route({method}, path, fn))
            return fn
        return _dec

    def get(self, path: str):
        return self._add("GET", path)

    def post(self, path: str):
        return self._add("POST", path)

    def delete(self, path: str):
        return self._add("DELETE", path)

    def mount(self, path: str, app_obj, name: str = ""):
        self.mounts.append((path.rstrip("/"), app_obj))


from . import china_geo, crawl_scope, db, db_import, geo, importer, parsers, paths, rail_lines, transfer
from .crawler import CrawlCancelled, CrawlError, crawler, station_timetable_context

app = MiniApp(title="12306 智能中转")
STATIC = paths.resource_path("static")

_jobs_lock = threading.Lock()
jobs: dict[str, dict] = {}
_job_cancels: dict[str, threading.Event] = {}
_job_trees: dict[str, transfer.TreePruneController] = {}
MAX_JOBS = 100
# WHY: 仅保留最近 6 次搜索的完整 result（多程方案列表占数十 MB），其余已完成搜索条目保留
# 元信息以兼容 MAX_JOBS=100 约定，但释放重 result 载荷避免内存只增不减。
MAX_SEARCH_RESULTS_KEPT = 6


def _evict_old_search_results_locked():
    search_done = [
        jid for jid, j in jobs.items()
        if j.get("status") == "done"
        and isinstance(j.get("result"), dict)
        and not j["result"].get("evicted")
        and ("transfers" in j["result"] or "direct" in j["result"])
    ]
    if len(search_done) <= MAX_SEARCH_RESULTS_KEPT:
        return
    search_done.sort(key=lambda jid: jobs[jid].get("finished_at") or jobs[jid].get("created_at") or 0)
    for jid in search_done[:len(search_done) - MAX_SEARCH_RESULTS_KEPT]:
        jobs[jid]["result"] = {"evicted": True}
        jobs[jid].pop("tree_snapshot", None)


def _create_job(initial: dict) -> tuple[str, threading.Event]:
    job_id = uuid.uuid4().hex[:8]
    ev = threading.Event()
    now = time.time()
    initial = dict(
        initial,
        created_at=now,
        finished_at=None,
        phase_started_at=now,
        phase_done_base=int(initial.get("done") or 0),
        sub_started_at=None,
        sub_key=None,
    )
    with _jobs_lock:
        if len(jobs) >= MAX_JOBS:
            done_ids = [jid for jid, j in jobs.items() if j.get("status") != "running"]
            done_ids.sort(key=lambda jid: jobs[jid].get("created_at", 0))
            for jid in done_ids[:len(jobs) - MAX_JOBS + 1]:
                jobs.pop(jid, None)
                _job_cancels.pop(jid, None)
                _job_trees.pop(jid, None)
        # WHY: 全部任务都在 running 时旧淘汰逻辑选不出可删条目，jobs 会无界增长（叠加
        # 任务卡死更危险）。这里改为明确背压，而不是静默突破上限。
        if len(jobs) >= MAX_JOBS:
            raise HTTPException(429, f"并发任务已达上限（{MAX_JOBS}），请等待现有任务结束或先取消")
        jobs[job_id] = initial
        _job_cancels[job_id] = ev
    return job_id, ev


def _start_job_thread(job_id: str, target, args=(), kwargs=None):
    thread = threading.Thread(
        target=target,
        args=args,
        kwargs=kwargs or {},
        name=f"job-{job_id}",
        daemon=True,
    )
    thread.start()
    return thread


def _job_update(job_id: str, **kwargs):
    now = time.time()
    with _jobs_lock:
        j = jobs.get(job_id)
        if not j:
            return
        # WHY: 取消是终态。后台线程在收尾时若无条件写 done，会把用户已取消的任务改回“已完成”，
        # 前端据此当成有效结果；因此终态之间不允许互相覆盖（cancel_job 自己写 cancelled 除外）。
        cur_status = j.get("status")
        new_status = kwargs.get("status")
        if new_status and new_status != cur_status and cur_status in ("done", "cancelled", "error"):
            kwargs.pop("status", None)
        # 切换 phase 时重置阶段计时基准，避免“前一轻量阶段耗时”污染后续重量级请求预估
        if "phase" in kwargs and kwargs["phase"] != j.get("phase"):
            j["phase_started_at"] = now
            j["phase_done_base"] = int(kwargs.get("done", j.get("done") or 0))
        j.update(kwargs)
        st = int(j.get("sub_total") or 0)
        if st > 0:
            sk = (int(j.get("done") or 0), st)
            # 每个子阶段(如 BFS 第 2 程 / 第 3 程)独立计时，不拿前 4 步缓存初始化耗时去外推重循环
            if sk != j.get("sub_key"):
                j["sub_key"] = sk
                j["sub_started_at"] = now
        else:
            j["sub_key"] = None
            j["sub_started_at"] = None
        if j.get("status") in ("done", "cancelled", "error") and not j.get("finished_at"):
            j["finished_at"] = now
        if j.get("status") == "done" and "result" in kwargs:
            _evict_old_search_results_locked()


def _job_inc(job_id: str, field: str, delta: int = 1):
    with _jobs_lock:
        if job_id in jobs:
            jobs[job_id][field] = jobs[job_id].get(field, 0) + delta


def _job_append(job_id: str, field: str, val):
    with _jobs_lock:
        if job_id in jobs:
            jobs[job_id].setdefault(field, []).append(val)


@app.on_event("startup")
def startup():
    db.init_db()


def _fmt_station(name: str | None, telecode: str | None) -> str:
    """统一格式化车站为「站名(电报码)」。"""
    if name and telecode:
        return f"{name}({telecode})"
    return name or telecode or "--"


def _fmt_train(code: str | None, train_no: str | None) -> str:
    """统一格式化车次为「车次(代号)」。"""
    if code and train_no:
        return f"{code}({train_no})"
    return code or train_no or "--"


def _train_digits(code: str | None) -> str:
    """取车次名中的数字部分（去掉字母头）。"""
    return parsers.train_digits(code)


def _station_name_map(telecodes: set[str] | list[str]) -> dict[str, str]:
    tcs = [x for x in set(telecodes) if x]
    if not tcs:
        return {}
    ph = ",".join("?" * len(tcs))
    return {r["telecode"]: r["name"]
            for r in db.rows(f"SELECT telecode, name FROM stations WHERE telecode IN ({ph})", tuple(tcs))}


def _train_code_map(train_nos: set[str] | list[str]) -> dict[str, str]:
    tns = [x for x in set(train_nos) if x]
    if not tns:
        return {}
    out = {}
    ph = ",".join("?" * len(tns))
    for tbl in ("station_trains", "train_stops", "tickets"):
        for r in db.rows(
            f"SELECT train_no, station_train_code FROM {tbl} WHERE train_no IN ({ph}) AND station_train_code IS NOT NULL",
            tuple(tns),
        ):
            out.setdefault(r["train_no"], r["station_train_code"])
    return out


def _train_style_map(train_nos: set[str] | list[str]) -> dict[str, str]:
    """查询 train_no -> 车底车型（与 transfer._style_map 同源，供前端识别 CRH/CR/ZL 动车组避免 T/K 误转 N/V）。"""
    tns = [x for x in set(train_nos) if x]
    if not tns:
        return {}
    out = {}
    ph = ",".join("?" * len(tns))
    for r in db.rows(
        f"""SELECT train_no, COALESCE(NULLIF(train_style, ''), NULLIF(jiaolu_train_style, '')) AS style
            FROM station_trains
            WHERE train_no IN ({ph})
              AND (COALESCE(train_style, '') <> '' OR COALESCE(jiaolu_train_style, '') <> '')
            ORDER BY query_date DESC, id DESC""",
        tuple(tns),
    ):
        if r.get("style"):
            out.setdefault(r["train_no"], r["style"])
    return out


_style_tried_lock = threading.Lock()
_TRIED_STYLE_SCREENS: set[tuple[str, str, str]] = set()
MAX_PLAN_STYLE_SCREENS = 6


def _station_screen_cached(telecode: str, date: str) -> bool:
    if db.rows(
        "SELECT 1 FROM station_trains WHERE station_telecode=? AND station_train_date=? LIMIT 1",
        (telecode, date),
    ):
        return True
    k = (str(db.DB_PATH), telecode, date)
    with _style_tried_lock:
        return k in _TRIED_STYLE_SCREENS


def _ensure_station_style_screen(telecode: str, date: str) -> bool:
    """仅当该站当日无大屏入库且未成功抓取过时抓取一次车站大屏（1次请求覆盖整站全部经由车次车型）。"""
    if _station_screen_cached(telecode, date):
        return False
    k = (str(db.DB_PATH), telecode, date)
    # WHY: 抓取失败若也标记为"已尝试"，会在进程内永久跳过该站该日，车型信息一直缺失且无法重试。
    # 只有在抓取成功（库中出现大屏记录）后才记入该集合。
    try:
        crawler.crawl_station_trains(telecode, date)
    except Exception:
        with _style_tried_lock:
            _TRIED_STYLE_SCREENS.discard(k)
        raise
    if not db.rows(
        "SELECT 1 FROM station_trains WHERE station_telecode=? AND station_train_date=? LIMIT 1",
        (telecode, date),
    ):
        # 抓取返回但无有效记录（如空大屏）：不标记成功，允许后续重试
        with _style_tried_lock:
            _TRIED_STYLE_SCREENS.discard(k)
        return False
    with _style_tried_lock:
        if len(_TRIED_STYLE_SCREENS) > 5000:
            _TRIED_STYLE_SCREENS.clear()
        _TRIED_STYLE_SCREENS.add(k)
    return True


def _apply_train_features(item: dict, style: str = "", dw_flag: str = "",
                          ex_flag: str = "", train_flag: str = "") -> dict:
    if style:
        item["train_style"] = style
    if train_flag and not item.get("train_flag"):
        item["train_flag"] = train_flag
    feat = parsers.extract_train_features(
        train_style=style or item.get("train_style") or item.get("jiaolu_train_style"),
        dw_flag=dw_flag or item.get("dw_flag"),
        exchange_train_flag=ex_flag or item.get("exchange_train_flag"),
        train_flag=train_flag or item.get("train_flag"),
    )
    if feat["is_smart"]:
        item["is_smart"] = True
    if feat["is_fuxing"]:
        item["is_fuxing"] = True
    if feat["tags"]:
        item["train_tags"] = feat["tags"]
    return item


def _validate_date(d: str) -> str:
    """校验日期字符串为合法的 YYYY-MM-DD 格式。"""
    if not isinstance(d, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", d):
        raise ValueError(f"日期格式不合法“{d}”，请使用 YYYY-MM-DD")
    try:
        dt_date.fromisoformat(d)
    except ValueError:
        raise ValueError(f"日期不存在“{d}”，请使用有效的 YYYY-MM-DD")
    return d


def _check_date(d: str) -> str:
    try:
        return _validate_date(d)
    except ValueError as e:
        raise HTTPException(400, str(e))


def _station_or_400(q: str) -> dict:
    s = db.resolve_station(q)
    if not s:
        raise HTTPException(400, f"车站“{q}”不存在，请先在「爬取数据」页更新车站站名表")
    return s


def _run(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except (CrawlError, ValueError) as e:
        raise HTTPException(400, str(e))


# ---------- 基础 ----------
@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/stats")
def stats():
    out = {}
    for t in ("stations", "station_trains", "station_screen_coverage", "train_stops", "tickets", "prices", "raw_payloads"):
        out[t] = db.rows(f"SELECT COUNT(*) c FROM {t}")[0]["c"]
    return out


_CITY_MODES = ("single", "name", "string", "mixed", "all")


def _query_cities(q: str, limit: int = 8) -> list[dict]:
    if q:
        like, pref = f"%{q}%", f"{q}%"
        cities = db.rows(
            """SELECT city AS name, COUNT(*) AS station_count
               FROM stations
               WHERE city <> '' AND (
                   city LIKE ?
                   OR ((name = city OR name = city || '市' OR name LIKE city || '%')
                       AND (pinyin LIKE ? OR lower(short)=lower(?) OR lower(short) LIKE lower(?)))
               )
               GROUP BY city
               ORDER BY CASE WHEN city=? THEN 0
                             WHEN city LIKE ? THEN 1
                             WHEN MAX(CASE WHEN (name=city OR name=city||'市')
                                  AND (lower(short)=lower(?) OR lower(pinyin)=lower(?)) THEN 1 ELSE 0 END)=1 THEN 2
                             WHEN MAX(CASE WHEN name LIKE city||'%' AND lower(short)=lower(?) THEN 1 ELSE 0 END)=1 THEN 3
                             ELSE 4 END,
                        station_count DESC,
                        city
               LIMIT ?""",
            (like, pref, q, pref, q, pref, q, q, q, limit),
        )
    else:
        cities = db.rows(
            """SELECT city AS name, COUNT(*) AS station_count
               FROM stations WHERE city <> ''
               GROUP BY city ORDER BY station_count DESC, city LIMIT ?""",
            (limit,),
        )
    for c in cities:
        c["kind"] = "city"
        c["telecode"] = ""
    return cities


@app.get("/api/stations")
def stations(q: str = "", limit: int = 30, include_cities: bool = False, only_cities: bool = False):
    q = (q or "").strip()
    # WHY: SQLite 的 LIMIT 为负数时表示“不设上限”，会让 /api/stations 直接全表返回。
    limit = max(1, min(int(limit), 200))
    if only_cities:
        return _query_cities(q, min(limit, 15))
    if q:
        like = f"%{q}%"
        pref = f"{q}%"
        qu = q.upper()
        rows = db.rows(
            """SELECT * FROM stations WHERE name LIKE ? OR telecode LIKE ? OR pinyin LIKE ?
               OR short LIKE ?
               ORDER BY CASE WHEN name=? OR telecode=? THEN 0
                             WHEN name LIKE ? OR pinyin LIKE ? OR lower(short)=lower(?) THEN 1
                             WHEN lower(short) LIKE lower(?) THEN 2
                             ELSE 3 END, name
               LIMIT ?""",
            (like, like, like, like, q, qu, pref, pref, q, pref, limit),
        )
        if include_cities:
            cities = _query_cities(q, 8)
            return cities + rows[:max(limit - len(cities), 0)]
        return rows
    return db.rows("SELECT * FROM stations ORDER BY name LIMIT ?", (limit,))


@app.get("/api/stations/resolve")
def resolve_stations_preview(q: str = "", city_mode: str = "name", expand_city: bool = True):
    if city_mode not in _CITY_MODES:
        raise HTTPException(400, "city_mode 必须为 single / name / string / mixed / all")
    q_s = (q or "").strip()
    if not q_s:
        has_st = bool(db.rows("SELECT 1 FROM stations LIMIT 1"))
        return {
            "ok": False,
            "mode": city_mode,
            "count": 0,
            "stations": [],
            "empty_db": not has_st,
            "error": "" if has_st else "站名表为空，请先在「爬取数据」页更新车站站名表",
        }
    sts = db.resolve_stations(q_s, expand_city, city_mode)
    return {
        "ok": bool(sts),
        "mode": city_mode,
        "count": len(sts),
        "stations": [{"name": s["name"], "telecode": s["telecode"], "city": s.get("city", "")} for s in sts],
        "empty_db": False,
        "error": "" if sts else db.station_resolve_error(q_s, city_mode),
    }


@app.get("/api/hubs")
def hubs():
    return {"hubs": list(transfer.MAJOR_HUBS), "text": ",".join(transfer.MAJOR_HUBS)}


@app.get("/api/provinces/meta")
def provinces_meta():
    return china_geo.list_province_metadata()


@app.get("/api/provinces/recommend")
def recommend_provinces(
    from_station: str = "",
    to_station: str = "",
    city_mode: str | None = None,
    from_city_mode: str | None = None,
    to_city_mode: str | None = None,
    expand_city: bool = True,
    widen: str = "standard",
):
    fq = (from_station or "").strip()
    tq = (to_station or "").strip()
    if not fq or not tq:
        raise HTTPException(400, "请先填写出发地与到达地再推荐沿途省份")
    w = (widen or "standard").strip().lower()
    if w not in ("tight", "standard", "wide"):
        raise HTTPException(400, "widen 必须为 tight / standard / wide")
    f_mode = from_city_mode or city_mode
    t_mode = to_city_mode or city_mode
    fst = db.resolve_stations(fq, expand_city, f_mode)
    tst = db.resolve_stations(tq, expand_city, t_mode)
    return china_geo.recommend_corridor_provinces(fq, tq, from_stations=fst, to_stations=tst, widen=w)


# ---------- 请求速率 ----------
@app.get("/api/rate")
def get_rate():
    return crawler.status()


class RateBody(BaseModel):
    mode: str
    interval: float | None = None


@app.post("/api/rate")
def set_rate(body: RateBody):
    if body.mode not in ("auto", "manual"):
        raise HTTPException(400, "mode 必须为 auto 或 manual")
    return crawler.set_rate(body.mode, body.interval)


@app.post("/api/crawler/reset")
def reset_crawler_session():
    """手动重置爬虫 HTTP 会话与初始化状态。"""
    crawler.reset_session()
    return {"ok": True}


# ---------- 运行配置（实验性功能开关） ----------
def _config_payload() -> dict:
    return {
        "geo_experimental": db.geo_experimental(),
        "schema_version": db.SCHEMA_VERSION,
        "train_alias_count": db.rows("SELECT COUNT(*) c FROM train_code_aliases")[0]["c"],
        "geo_note": "异站换乘/同城回退依赖外部坐标与路网推断，属实验性功能，默认关闭。",
    }


@app.get("/api/config")
def get_config():
    return _config_payload()


class ConfigBody(BaseModel):
    geo_experimental: bool | None = None


@app.post("/api/config")
def set_config(body: ConfigBody):
    if body.geo_experimental is not None:
        db.set_setting(db.GEO_EXPERIMENTAL_KEY, "1" if body.geo_experimental else "0", bump=True)
    return _config_payload()


# ---------- 车次改号映射 ----------
class TrainAliasBody(BaseModel):
    old_train_no: str = ""
    old_code: str = ""
    new_train_no: str = ""
    new_code: str = ""
    note: str = ""


@app.get("/api/train_aliases")
def list_train_aliases(limit: int = 500):
    return {
        "aliases": db.list_train_aliases(limit),
        "resolved": db.train_alias_map(),
        "note": "只有 1:1 映射参与自动关联；一对多/多对一会保留在表里但不会被自动套用。",
    }


@app.post("/api/train_aliases")
def save_train_alias(body: TrainAliasBody):
    return {"alias": _run(db.save_train_alias, body.old_train_no, body.old_code,
                          body.new_train_no, body.new_code, "manual", 1.0, body.note)}


@app.delete("/api/train_aliases/{alias_id}")
def delete_train_alias(alias_id: int):
    return {"deleted": db.delete_train_alias(alias_id)}


@app.post("/api/train_aliases/learn")
def learn_train_aliases(dry_run: bool = True, limit: int = 2000):
    """从库内大屏/时刻表的数据里找“同一物理车次、不同车次号”的候选映射。

    只采纳双向唯一（1:1）且时刻吻合的证据；dry_run=True 仅预览不落库。
    """
    from . import train_alias
    return train_alias.learn(dry_run=dry_run, limit=limit)


# ---------- 导入 ----------
class ImportBody(BaseModel):
    payload: str
    api_type: str | None = None
    train_no: str | None = None
    station_train_code: str | None = None
    # WHY: 空大屏是“该站该日无车”的权威结论，必须能带上站与日期，否则无法清理旧行、
    # 也无法写覆盖证据（_apply_screen_context 依赖这两个字段）。
    station: str | None = None
    date: str | None = None
    from_station_no: str | None = None
    to_station_no: str | None = None
    # WHY: 导入历史样本时必须能带真实抓取时间，否则旧快照会按「当前时刻」盖掉库内更新的在线数据。
    fetched_at: str | None = None


def _check_fetched_at(value: str | None) -> str | None:
    """校验导入时显式指定的抓取时间（ISO 8601），非法直接 400。"""
    if value is None or not str(value).strip():
        return None
    raw = str(value).strip()
    try:
        datetime.fromisoformat(raw)
    except ValueError:
        raise HTTPException(400, "fetched_at 必须是 ISO 8601 时间（如 2026-11-20T08:30:00）")
    return raw


@app.post("/api/import")
def do_import(body: ImportBody):
    if body.date:
        _check_date(body.date)
    fetched_at = _check_fetched_at(body.fetched_at)
    ctx = body.model_dump(exclude={"payload", "api_type", "fetched_at"})
    return _run(importer.ingest, body.payload, body.api_type, ctx, "import",
                fetched_at=fetched_at)


@app.post("/api/import/file")
async def do_import_file(file: UploadFile, api_type: str | None = None,
                         train_no: str | None = None, station_train_code: str | None = None,
                         station: str | None = None,
                         date: str | None = None,
                         from_station_no: str | None = None, to_station_no: str | None = None,
                         fetched_at: str | None = None):
    if date:
        _check_date(date)
    fetched_at = _check_fetched_at(fetched_at)
    raw = await file.read()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        # WHY: 12306 留档可能是 GBK/GB18030；用 replace 强解会把站名静默变成 “�”。
        text = raw.decode("gb18030", errors="replace")
    ctx = {"train_no": train_no, "station_train_code": station_train_code, "station": station,
           "date": date, "from_station_no": from_station_no, "to_station_no": to_station_no}
    return _run(importer.ingest, text, api_type or None, ctx, "import",
                fetched_at=fetched_at)


@app.post("/api/import/rail_db")
async def do_import_rail_db(file: UploadFile, mode: str = "merge"):
    if mode not in ("merge", "replace"):
        raise HTTPException(400, "mode 必须为 merge 或 replace")
    data = await file.read()
    if not data:
        raise HTTPException(400, "上传文件为空")
    if len(data) > 2 * 1024 * 1024 * 1024:
        raise HTTPException(400, "数据库文件超过 2GB 上限")
    upload_dir = paths.data_dir() / "uploads"
    upload_dir.mkdir(parents=True, exist_ok=True)
    tmp = tempfile.NamedTemporaryFile(dir=upload_dir, suffix=".db", delete=False)
    try:
        tmp.write(data)
        tmp.close()
        try:
            return db_import.import_db(tmp.name, mode)
        except sqlite3.Error as e:
            raise HTTPException(400, f"数据库导入失败：{e}") from e
    finally:
        try:
            os.unlink(tmp.name)
        except OSError:
            pass


# ---------- 爬取 ----------
class StationDate(BaseModel):
    station: str
    date: str


@app.post("/api/crawl/stations")
def crawl_stations():
    return _run(crawler.crawl_stations)


@app.post("/api/crawl/station_trains")
def crawl_station_trains(body: StationDate):
    _check_date(body.date)
    s = _station_or_400(body.station)
    return _run(crawler.crawl_station_trains, s["telecode"], body.date)


class StationScreenBatchReq(BaseModel):
    telecodes: list[str]
    date: str


def _station_screen_batch_job(job_id: str, ev: threading.Event, stations: list[dict], date: str):
    crawler.set_cancel_event(ev)
    result = {"date": date, "requested": len(stations), "done": 0, "saved": 0, "errors": []}
    try:
        for idx, st in enumerate(stations, 1):
            if ev.is_set():
                _job_update(job_id, status="cancelled", result=result)
                return
            tc, name = st["telecode"], st["name"]
            _job_update(job_id, current=f"车站大屏 {name}({tc}) {idx}/{len(stations)}")
            try:
                crawled = crawler.crawl_station_trains(tc, date)
                result["saved"] += int(crawled.get("saved") or 0)
            except CrawlCancelled:
                _job_update(job_id, status="cancelled", result=result)
                return
            except Exception as e:
                result["errors"].append(f"{name}({tc}): {e}")
                _job_append(job_id, "errors", result["errors"][-1])
            result["done"] = idx
            _job_update(job_id, done=idx, result=result)
        _job_update(job_id, status="cancelled" if ev.is_set() else "done", result=result)
    except Exception as e:
        result["errors"].append(str(e))
        _job_update(job_id, status="error", error=str(e), result=result)
    finally:
        crawler.set_cancel_event(None)


@app.post("/api/crawl/station_trains/batch")
def crawl_station_trains_batch(body: StationScreenBatchReq):
    _check_date(body.date)
    codes = list(dict.fromkeys(str(tc).strip().upper() for tc in body.telecodes if str(tc).strip()))
    if not codes:
        raise HTTPException(400, "请至少选择一个车站")
    if len(codes) > 50:
        raise HTTPException(400, "单批最多刷新 50 个车站，请缩小范围")
    stations = []
    for tc in codes:
        st = db.resolve_station(tc)
        if not st:
            raise HTTPException(400, f"未知车站电报码：{tc}")
        stations.append(st)
    job_id, ev = _create_job({
        "status": "running", "done": 0, "total": len(stations), "phase": "station_screen",
        "current": "", "log": [], "errors": [], "result": {},
    })
    _start_job_thread(job_id, _station_screen_batch_job, args=(job_id, ev, stations, body.date))
    return {"job_id": job_id, "stations": len(stations)}


class CrawlScopeReq(BaseModel):
    scope: str = "nationwide"
    province: str = ""
    city: str = ""
    station_mode: str = "all"
    query: str = ""
    telecodes: list[str] = []
    date: str = ""
    phase: str = "all"
    force: bool = False
    retry_errors: bool = False
    skip_db_screens: bool = False
    refresh_stations: bool = True
    ignore_maintenance: bool = False
    rate_mode: str = "auto"
    interval: float | None = None


def _scope_stations_or_400(body: CrawlScopeReq) -> list[dict]:
    scope = crawl_scope.normalize_scope(body.scope)
    mode = crawl_scope.normalize_mode(body.station_mode)
    stations = crawl_scope.resolve_scope_stations(
        scope=scope, province=body.province, city=body.city, station_mode=mode,
        query=body.query, telecodes=body.telecodes,
    )
    if not stations:
        if body.phase == "stations" or (body.refresh_stations and body.phase in ("all", "screens")):
            return []
        raise HTTPException(400, "所选范围没有匹配到车站，请检查省份、城市或五档选站条件")
    if body.phase != "stations" and len(stations) > 1000:
        raise HTTPException(400, f"所选范围共 {len(stations)} 站，超过单任务 1000 站上限，请缩小范围")
    return stations


def _scope_train_count(stations: list[dict], date: str) -> int:
    codes = [s["telecode"] for s in stations]
    if not codes:
        return 0
    total = 0
    for start in range(0, len(codes), 400):
        chunk = codes[start:start + 400]
        ph = ",".join("?" * len(chunk))
        total += db.rows(
            f"""SELECT COUNT(DISTINCT train_no) c FROM station_trains
                WHERE (query_date=? OR station_train_date=?) AND station_telecode IN ({ph})""",
            (date, date, *chunk),
        )[0]["c"]
    return total


@app.post("/api/crawl/scope/preview")
def crawl_scope_preview(body: CrawlScopeReq):
    if body.date:
        _check_date(body.date)
    if body.phase not in ("all", "stations", "screens", "timetables"):
        raise HTTPException(400, "phase 必须为 all / stations / screens / timetables")
    stations = _scope_stations_or_400(body)
    date = body.date or db.cn_today().isoformat()
    train_count = _scope_train_count(stations, date) if body.phase in ("all", "timetables") else 0
    screen_count = len(stations) if body.phase in ("all", "screens") else 0
    return {
        "scope_key": crawl_scope.scope_fingerprint(
            scope=body.scope, province=body.province, city=body.city,
            station_mode=body.station_mode, query=body.query, telecodes=body.telecodes,
        ),
        "stations_total": len(stations),
        "sample": [{"name": s["name"], "telecode": s["telecode"], "city": s.get("city", "")}
                   for s in stations[:20]],
        "estimated_screen_requests": screen_count,
        "estimated_timetable_requests": train_count,
        "estimated_requests": screen_count + train_count + (1 if body.phase == "stations" else 0),
    }


def _scope_crawl_job(job_id: str, ev: threading.Event, body: CrawlScopeReq):
    from crawl_all_timetables import run_crawl

    def on_prog(p: dict):
        kw = {}
        for key in ("phase", "done", "total", "elapsed_sec", "eta_sec"):
            if key in p:
                kw[key] = p[key]
        if p.get("phase") and p.get("phase") != "done":
            kw["current"] = f"{p.get('phase')} {p.get('done', 0)}/{p.get('total', 0)}"
        if isinstance(p.get("summary"), dict):
            kw["result"] = p["summary"]
        _job_update(job_id, **kw)

    try:
        summary = run_crawl(
            date=body.date, phase=body.phase, stations=body.query, scope=body.scope,
            province=body.province, city=body.city, station_mode=body.station_mode,
            telecodes=body.telecodes, force=body.force, retry_errors=body.retry_errors,
            skip_db_screens=body.skip_db_screens, refresh_stations=body.refresh_stations,
            ignore_maintenance=body.ignore_maintenance, rate_mode=body.rate_mode,
            interval=body.interval, state_path=None, max_stations=1000,
            log_path=paths.data_dir() / f"scope_crawl_{job_id}.log",
            cancel_event=ev, progress_cb=on_prog,
        )
        _job_update(job_id, status="cancelled" if summary.get("interrupted") else "done",
                    result=summary, current="")
    except CrawlCancelled:
        _job_update(job_id, status="cancelled", current="")
    except Exception as e:
        _job_update(job_id, status="error", error=str(e), current="")
    finally:
        crawler.set_cancel_event(None)


@app.post("/api/crawl/scope/start")
def crawl_scope_start(body: CrawlScopeReq):
    _check_date(body.date)
    if body.phase not in ("all", "stations", "screens", "timetables"):
        raise HTTPException(400, "phase 必须为 all / stations / screens / timetables")
    stations = _scope_stations_or_400(body)
    job_id, ev = _create_job({
        "status": "running", "done": 0, "total": len(stations), "phase": "init",
        "current": "", "log": [], "errors": [], "result": {},
    })
    _start_job_thread(job_id, _scope_crawl_job, args=(job_id, ev, body))
    return {"job_id": job_id, "stations": len(stations), "scope_key": crawl_scope.scope_fingerprint(
        scope=body.scope, province=body.province, city=body.city,
        station_mode=body.station_mode, query=body.query, telecodes=body.telecodes,
    )}


@app.get("/api/crawl/scope/meta")
def crawl_scope_meta(province: str = ""):
    return crawl_scope.scope_metadata(province)


class TimetableReq(BaseModel):
    train_no: str
    live_train_no: str | None = None
    date: str | None = None
    from_telecode: str | None = None
    to_telecode: str | None = None


def _crawl_timetable_compat(train_no: str, live_train_no: str | None = None,
                            date: str | None = None, from_telecode: str | None = None,
                            to_telecode: str | None = None) -> dict:
    """兼顾 2026-11-25 改号后新旧 train_no 与停运前历史日期兜底的时刻表抓取。"""
    candidates = [x for x in dict.fromkeys([live_train_no, train_no]) if x]
    last_err = None
    tried = False
    for tn in candidates:
        ctx = station_timetable_context(tn)
        d = date or (ctx and ctx["date"])
        f = from_telecode or (ctx and ctx["from"])
        t = to_telecode or (ctx and ctx["to"])
        if not (d and f and t):
            continue
        tried = True
        try:
            return crawler.crawl_timetable(tn, d, f, t)
        except (CrawlError, ValueError) as e:
            last_err = e
            # 若原库旧号 train_no 在 >=2026-11-25 返空（已被 12306 替换为新 train_no），
            # 退回改号前一日(2026-11-24)仍可取到同一物理车次完整停站序列。
            if tn == train_no and d >= "2026-11-25" and "停站" in str(e):
                try:
                    return crawler.crawl_timetable(tn, "2026-11-24", f, t)
                except (CrawlError, ValueError) as e2:
                    last_err = e2
    if last_err is not None:
        raise last_err
    if not tried:
        raise HTTPException(400, "缺少日期或始发/终到站电报码，请先爬取该站经由车次或余票")
    raise HTTPException(400, "时刻表抓取失败")


@app.post("/api/crawl/timetable")
def crawl_timetable(body: TimetableReq):
    if body.date:
        _check_date(body.date)
    return _run(_crawl_timetable_compat, body.train_no, body.live_train_no,
                body.date, body.from_telecode, body.to_telecode)


class TicketReq(BaseModel):
    from_station: str
    to_station: str
    date: str
    with_prices: bool = False
    with_styles: bool = False


@app.post("/api/crawl/tickets")
def crawl_tickets(body: TicketReq):
    _check_date(body.date)
    f, t = _station_or_400(body.from_station), _station_or_400(body.to_station)
    result = _run(crawler.crawl_tickets, f["telecode"], t["telecode"], body.date)
    if body.with_styles and body.date >= db.cn_today().isoformat():
        try:
            _run(_ensure_station_style_screen, f["telecode"], body.date)
        except Exception:
            # 车站大屏补抓车型属增量装饰，失败不影响余票主流程返回
            pass
    if body.with_prices:
        job_id, ev = _create_job({"status": "running", "done": 0, "total": 0, "errors": []})
        _start_job_thread(job_id, _price_job, args=(job_id, ev, f["telecode"], t["telecode"], body.date))
        result["price_job"] = job_id
    return result


def _price_job(job_id, ev: threading.Event, f_tc, t_tc, date):
    crawler.set_cancel_event(ev)
    try:
        tk_rows = db.rows("""SELECT train_no,station_train_code,from_station_no,to_station_no,seat_types FROM tickets
                             WHERE from_telecode=? AND to_telecode=? AND train_date=?""", (f_tc, t_tc, date))
        have_prices = {
            (r["train_no"], str(r["from_station_no"] or "").zfill(2), str(r["to_station_no"] or "").zfill(2))
            for r in db.rows("SELECT train_no,from_station_no,to_station_no FROM prices WHERE train_date=?", (date,))
        }
        need = []
        seen_keys = set()
        for r in tk_rows:
            fno = str(r.get("from_station_no") or "").strip()
            tno = str(r.get("to_station_no") or "").strip()
            if not r.get("train_no") or not fno or not tno:
                continue
            key = (r["train_no"], fno.zfill(2), tno.zfill(2))
            if key in have_prices or key in seen_keys:
                continue
            seen_keys.add(key)
            need.append((r, key[1], key[2]))
        _job_update(job_id, total=len(need))
        for r, fno_s, tno_s in need:
            if ev.is_set():
                _job_update(job_id, status="cancelled")
                return
            t_label = _fmt_train(r["station_train_code"], r["train_no"])
            _job_update(job_id, current=f"票价 {t_label}")
            try:
                crawler.crawl_price(r["train_no"], fno_s, tno_s, r["seat_types"] or "", date)
            except CrawlCancelled:
                _job_update(job_id, status="cancelled")
                return
            except Exception as e:
                _job_append(job_id, "errors", f"票价 {t_label}: {e}")
            _job_inc(job_id, "done")
        _job_update(job_id, status="done")
    except Exception as e:
        # WHY: 只有 finally 没有 except 时，循环外的任何异常（如并发写库锁超时）会让线程
        # 直接死掉而不落终态，任务永久停在 running，前端随之无限轮询。
        _job_update(job_id, status="error", error=str(e))
    finally:
        crawler.set_cancel_event(None)
        db.close_conn()


_JOB_INTERNAL_KEYS = {
    "created_at",
    "finished_at",
    "phase_started_at",
    "phase_done_base",
    "sub_started_at",
    "sub_key",
}


@app.get("/api/jobs/{job_id}")
def job_status(job_id: str):
    now = time.time()
    with _jobs_lock:
        if job_id not in jobs:
            raise HTTPException(404, "任务不存在")
        j = jobs[job_id]
        snap = dict(j)
        out = {k: (list(v) if isinstance(v, list) else v) for k, v in j.items() if k not in _JOB_INTERNAL_KEYS}
        ctrl = _job_trees.get(job_id)
    if ctrl is not None:
        out.update(ctrl.get_status())
    end_t = snap.get("finished_at") or now
    created_t = snap.get("created_at") or end_t
    out["elapsed_sec"] = round(max(0.0, end_t - created_t), 1)
    if out.get("status") == "running":
        total = int(out.get("total") or 0)
        done = int(out.get("done") or 0)
        sub_total = int(out.get("sub_total") or 0)
        sub_done = int(out.get("sub_done") or 0)
        sub_t0 = snap.get("sub_started_at")
        if sub_total > 0 and 0 < sub_done < sub_total and sub_t0:
            sub_elapsed = max(0.0, now - sub_t0)
            if sub_done >= 5 or sub_elapsed >= 0.8:
                out["sub_eta_sec"] = round(sub_elapsed / sub_done * (sub_total - sub_done), 1)
        # 换乘搜索前几步为毫秒级内存构图，后续 BFS 为秒级重分支，禁止跨步骤线性外推总体剩余时间；
        # 仅同类请求队列（票价/余票/导入阶段）按当前 phase 的单步均速估算剩余时间。
        if out.get("phase") != "search" and total > done:
            phase_base = int(snap.get("phase_done_base") or 0)
            phase_done = done - phase_base
            phase_t0 = snap.get("phase_started_at") or created_t
            phase_elapsed = max(0.0, now - phase_t0)
            if phase_done >= 2 and phase_elapsed >= 0.8:
                out["eta_sec"] = round(phase_elapsed / phase_done * (total - done), 1)
    return out


@app.post("/api/jobs/{job_id}/cancel")
def cancel_job(job_id: str):
    with _jobs_lock:
        if job_id not in jobs:
            raise HTTPException(404, "任务不存在")
        ev = _job_cancels.get(job_id)
        if ev:
            ev.set()
        ctrl = _job_trees.get(job_id)
        if ctrl is not None:
            ctrl.resume_event.set()
        if jobs[job_id].get("status") == "running":
            jobs[job_id]["status"] = "cancelled"
            if not jobs[job_id].get("finished_at"):
                jobs[job_id]["finished_at"] = time.time()
        return {"job_id": job_id, "status": jobs[job_id]["status"]}


class PriceReq(BaseModel):
    train_no: str
    from_station_no: str
    to_station_no: str
    seat_types: str = ""
    date: str


@app.post("/api/crawl/price")
def crawl_price(body: PriceReq):
    _check_date(body.date)
    return _run(crawler.crawl_price, body.train_no, body.from_station_no,
                body.to_station_no, body.seat_types, body.date)


# ---------- 一键导入向导 / 在线模式共用 ----------
MAX_TIMETABLES = 200   # 单次向导最多抓取的车次时刻表数（大站车次很多时封顶）
_TRAIN_CLASS_ORDER = {
    "G": 0, "C": 0, "D": 0, "X": 0,
    "Z": 1, "T": 1, "N": 1, "K": 1, "V": 1,
    "S": 3,
}


def _train_rank(code: str | None) -> tuple[int, str]:
    """按车型优先级排序：G/C/D > Z/T/K > 普速/其他 > S(市郊)。"""
    c = (code or "").strip().upper()
    prefix = c[0] if c else ""
    return (_TRAIN_CLASS_ORDER.get(prefix, 2), c)


class RouteImportReq(BaseModel):
    from_city: str
    to_city: str
    date: str
    deep: bool = True
    city_mode: str | None = None
    from_city_mode: str | None = None
    to_city_mode: str | None = None


def _route_job(job_id: str, ev: threading.Event, from_q: str, to_q: str, date: str, deep: bool,
               city_mode: str | None = None, from_city_mode: str | None = None,
               to_city_mode: str | None = None):
    crawler.set_cancel_event(ev)

    def run(txt, fn, *args):
        if ev.is_set():
            raise CrawlCancelled("任务已取消")
        _job_update(job_id, current=txt)
        try:
            fn(*args)
        except CrawlCancelled:
            raise
        except Exception as e:
            _job_append(job_id, "errors", f"{txt}: {e}")
        _job_inc(job_id, "done")
        _job_append(job_id, "log", txt)

    try:
        f_mode = from_city_mode or city_mode
        t_mode = to_city_mode or city_mode
        fstations = db.resolve_stations(from_q, True, f_mode)
        tstations = db.resolve_stations(to_q, True, t_mode)
        if not fstations or not tstations:
            missing = from_q if not fstations else to_q
            miss_mode = f_mode if not fstations else t_mode
            _job_update(job_id, status="error", error=db.station_resolve_error(missing, miss_mode))
            return
        tc_name = {s["telecode"]: s["name"] for s in fstations + tstations}
        ftcs = [s["telecode"] for s in fstations]
        ttcs = [s["telecode"] for s in tstations]
        all_tcs = list(dict.fromkeys(ftcs + ttcs))

        _job_update(job_id, phase="screen", total=len(all_tcs))
        # 大屏当日"无任何经由车次"的车站（停办客运如厦门高崎/漳州东、季节性停运如永定仅 K230 汛期不开），
        # 其站名/电报码进此集合；后续区间余票按 OD 端点剔除它们，省去必然为空的查询。
        # WHY: 权威空站已由 parsers 判定并正常入库（parsed==0），crawl_station_trains 不再为“无数据”
        # 抛异常；因此这里任何异常都按“未知”处理，避免限流/维护响应把真实车站误剔出查询。
        no_train_stations: list[str] = []
        for tc in all_tcs:
            label = f"车站大屏 {_fmt_station(tc_name.get(tc), tc)}"
            _job_update(job_id, current=label)
            try:
                if ev.is_set():
                    raise CrawlCancelled("任务已取消")
                if not crawler.crawl_station_trains(tc, date).get("parsed"):
                    no_train_stations.append(tc)
            except CrawlCancelled:
                raise
            except Exception as e:
                _job_append(job_id, "errors", f"{label}: {e}")
            _job_inc(job_id, "done")
            _job_append(job_id, "log", label)

        if deep:
            ph = ",".join("?" * len(all_tcs))
            rows = db.rows(
                f"""SELECT DISTINCT train_no,station_train_code,start_station_telecode,end_station_telecode,start_train_date
                    FROM station_trains WHERE station_telecode IN ({ph}) AND station_train_date=?""",
                (*all_tcs, date))
            uniq = {}
            for r in rows:
                if r["train_no"] and r["train_no"] not in uniq:
                    uniq[r["train_no"]] = r
            all_items = sorted(uniq.values(), key=lambda r: _train_rank(r["station_train_code"]))
            items = all_items[:MAX_TIMETABLES]
            truncated = max(0, len(all_items) - len(items))
            with _jobs_lock:
                cur_total = jobs[job_id]["total"]
            _job_update(job_id, phase="timetable", total=cur_total + len(items), truncated=truncated)
            if truncated > 0:
                _job_append(
                    job_id,
                    "log",
                    f"【时刻表截断提示】共命中 {len(all_items)} 趟，按车型优先抓取前 {len(items)} 趟，跳过其余 {truncated} 趟",
                )
            for r in items:
                tn = r["train_no"]
                t_label = _fmt_train(r["station_train_code"], tn)
                f = r["start_station_telecode"]
                t = r["end_station_telecode"]
                d = r["start_train_date"] or date
                if not f or not t:
                    ctx = station_timetable_context(tn) or {}
                    f, t, d = ctx.get("from"), ctx.get("to"), ctx.get("date") or date
                if not f or not t:
                    run(f"时刻表 {t_label} 跳过（缺始发/终到站）", lambda: None)
                    continue
                run(f"时刻表 {t_label}", crawler.crawl_timetable, tn, d, f, t)

        # 区间余票 OD 组合剔除大屏当日无图定车次的车站：这些站发不出/接不到任何车，
        # leftTicket 必返空，跳过即减少无谓请求；抓取失败(非"无数据")的车站不在集合内，仍照常查询（保守不漏）。
        skip_st = set(no_train_stations)
        pairs = [(f, t) for f in ftcs if f not in skip_st
                 for t in ttcs if t not in skip_st if f != t]
        if skip_st:
            _job_append(job_id, "log",
                        "大屏无图定车次，跳过其区间余票：" +
                        "、".join(_fmt_station(tc_name.get(tc), tc) for tc in no_train_stations))
        with _jobs_lock:
            cur_total = jobs[job_id]["total"]
        _job_update(job_id, phase="tickets", total=cur_total + len(pairs))
        for f, t in pairs:
            run(f"余票 {_fmt_station(tc_name.get(f), f)}→{_fmt_station(tc_name.get(t), t)}",
                crawler.crawl_tickets, f, t, date)

        if deep:
            phf, pht = ",".join("?" * len(ftcs)), ",".join("?" * len(ttcs))
            have_prices = {
                (r["train_no"], str(r["from_station_no"] or "").zfill(2), str(r["to_station_no"] or "").zfill(2))
                for r in db.rows(
                    "SELECT train_no,from_station_no,to_station_no FROM prices WHERE train_date=?",
                    (date,),
                )
            }
            tk = [
                r for r in db.rows(
                    f"""SELECT train_no,station_train_code,from_station_no,to_station_no,seat_types
                        FROM tickets
                        WHERE from_telecode IN ({phf}) AND to_telecode IN ({pht}) AND train_date=?""",
                    (*ftcs, *ttcs, date),
                )
                if r["from_station_no"] and r["to_station_no"] and (
                    r["train_no"],
                    str(r["from_station_no"]).zfill(2),
                    str(r["to_station_no"]).zfill(2),
                ) not in have_prices
            ]
            with _jobs_lock:
                cur_total = jobs[job_id]["total"]
            _job_update(job_id, phase="price", total=cur_total + len(tk))
            for r in tk:
                run(f"票价 {_fmt_train(r['station_train_code'], r['train_no'])}",
                    crawler.crawl_price, r["train_no"], str(r["from_station_no"]).zfill(2),
                    str(r["to_station_no"]).zfill(2), r["seat_types"] or "", date)

        _job_update(job_id, phase="done", status="done")
    except CrawlCancelled:
        _job_update(job_id, status="cancelled")
    except Exception as e:
        _job_update(job_id, status="error", error=str(e))
    finally:
        crawler.set_cancel_event(None)
        db.close_conn()


@app.post("/api/import/route")
def import_route(body: RouteImportReq):
    _check_date(body.date)
    for m in (body.city_mode, body.from_city_mode, body.to_city_mode):
        if m is not None and m not in _CITY_MODES:
            raise HTTPException(400, "city_mode 必须为 single / name / string / mixed / all")
    f_mode = body.from_city_mode or body.city_mode
    t_mode = body.to_city_mode or body.city_mode
    fstations = db.resolve_stations(body.from_city, True, f_mode)
    tstations = db.resolve_stations(body.to_city, True, t_mode)
    if not fstations or not tstations:
        missing = body.from_city if not fstations else body.to_city
        miss_mode = f_mode if not fstations else t_mode
        raise HTTPException(400, db.station_resolve_error(missing, miss_mode))
    job_id, ev = _create_job({"status": "running", "done": 0, "total": 0, "phase": "init",
                               "current": "", "truncated": 0, "log": [], "errors": [], "result": {}})
    _start_job_thread(
        job_id,
        _route_job,
        args=(job_id, ev, body.from_city, body.to_city, body.date, body.deep,
              body.city_mode, body.from_city_mode, body.to_city_mode),
    )
    return {"job_id": job_id,
            "from_stations": [s["name"] for s in fstations],
            "to_stations": [s["name"] for s in tstations],
            "from_station_labels": [_fmt_station(s["name"], s["telecode"]) for s in fstations],
            "to_station_labels": [_fmt_station(s["name"], s["telecode"]) for s in tstations],
            "date": body.date, "deep": body.deep}


# ---------- 浏览 ----------
@app.get("/api/station_trains")
def station_trains(station: str, date: str | None = None):
    if date:
        _check_date(date)
    s = _station_or_400(station)
    if date:
        rows = db.rows("""SELECT * FROM station_trains WHERE station_telecode=? AND station_train_date=?
                          ORDER BY start_time""", (s["telecode"], date))
    else:
        rows = db.rows("""SELECT * FROM station_trains WHERE station_telecode=?
                          ORDER BY station_train_date, start_time LIMIT 500""", (s["telecode"],))
    for r in rows:
        _apply_train_features(r, style=(r.get("train_style") or r.get("jiaolu_train_style") or ""),
                              train_flag=(r.get("train_flag") or ""))
    return rows


@app.get("/api/station_trains/batch")
def station_trains_batch(telecodes: str, date: str):
    _check_date(date)
    codes = list(dict.fromkeys(x.strip().upper() for x in telecodes.split(",") if x.strip()))
    if not codes:
        raise HTTPException(400, "请至少选择一个车站")
    if len(codes) > 50:
        raise HTTPException(400, "单批最多查看 50 个车站")
    known = {r["telecode"]: r for r in db.rows(
        "SELECT telecode,name FROM stations WHERE telecode IN (%s)" % ",".join("?" * len(codes)),
        tuple(codes),
    )}
    missing = [tc for tc in codes if tc not in known]
    if missing:
        raise HTTPException(400, "未知车站电报码：" + ",".join(missing))
    rows = db.rows(
        """SELECT st.*, r.fetched_at FROM station_trains st
           LEFT JOIN raw_payloads r ON r.id=st.raw_id
           WHERE st.station_train_date=? AND st.station_telecode IN (%s)
           ORDER BY st.station_telecode, st.start_time""" % ",".join("?" * len(codes)),
        (date, *codes),
    )
    for r in rows:
        _apply_train_features(r, style=(r.get("train_style") or r.get("jiaolu_train_style") or ""),
                              train_flag=(r.get("train_flag") or ""))
    grouped = {tc: [] for tc in codes}
    for r in rows:
        grouped[r["station_telecode"]].append(r)
    return {
        "date": date,
        "stations": [
            {"telecode": tc, "name": known[tc]["name"], "rows": grouped[tc]}
            for tc in codes
        ],
    }


def _timetable_duration_min(stops: list[dict]) -> int | None:
    first = stops[0]
    start = transfer._minutes(first.get("start_time")) if stops else None
    if start is None:
        start = transfer._minutes(first.get("arrive_time")) if stops else None
    if start is None:
        return None
    prev, last_arr = start, None
    for s in stops[1:]:
        arr = transfer._minutes(s.get("arrive_time"))
        if arr is None:
            continue
        while arr < prev:
            arr += 1440
        dep = transfer._minutes(s.get("start_time"))
        if dep is None:
            dep = arr
        while dep < arr:
            dep += 1440
        last_arr, prev = arr, dep
    return last_arr - start if last_arr is not None else None


def _attach_timetable_schedule_speed(res: dict, distance_map: dict) -> None:
    rl, stops = res.get("rail_lines"), res.get("stops") or []
    if not rl or len(stops) < 2:
        return
    first, last = stops[0], stops[-1]
    transfer.attach_leg_schedule_speed({
        "rail_lines": rl,
        "train_no": res.get("train_no"),
        "from_telecode": first.get("telecode"),
        "from": first.get("station_name"),
        "to_telecode": last.get("telecode"),
        "to": last.get("station_name"),
        "duration_min": _timetable_duration_min(stops),
    }, distance_map)


@app.get("/api/timetable")
def timetable(train_no: str, live_train_no: str | None = None):
    n2c = db.station_lookup()
    cand_nos = [x for x in dict.fromkeys([live_train_no, train_no]) if x]
    distance_map = transfer.load_leg_distances(cand_nos)
    styles = _train_style_map(cand_nos)
    tk_flags = {}
    if cand_nos:
        ph_f = ",".join("?" * len(cand_nos))
        for rf in db.rows(
            f"""SELECT train_no, exchange_train_flag, dw_flag, train_flag
                FROM tickets WHERE train_no IN ({ph_f})
                  AND (COALESCE(dw_flag,'')<>'' OR COALESCE(exchange_train_flag,'')='1' OR COALESCE(train_flag,'')<>'')
                ORDER BY train_date DESC, id DESC LIMIT 1""",
            tuple(cand_nos),
        ):
            tk_flags = rf
            break
    for tn in cand_nos:
        r = db.rows("SELECT DISTINCT train_date FROM train_stops WHERE train_no=? ORDER BY train_date DESC LIMIT 1",
                    (tn,))
        if r:
            stops = db.rows("""SELECT * FROM train_stops WHERE train_no=? AND train_date=? ORDER BY station_no""",
                            (tn, r[0]["train_date"]))
            for s in stops:
                if not s.get("telecode"):
                    s["telecode"] = n2c.get(s.get("station_name"))
            code = next((s.get("station_train_code") for s in stops if s.get("station_train_code")), None)
            if not code:
                code = _train_code_map([tn]).get(tn)
            st, scr_flag = transfer._lookup_train_meta(
                tn, live_train_no if tn == train_no else train_no, code, style_map=styles
            )
            res = {"train_no": tn, "station_train_code": code,
                   "train_style": st or styles.get(tn) or styles.get(train_no) or "",
                   "stops": stops, "complete": True, "source": "train_stops"}
            if len(stops) >= 2:
                rl = rail_lines.infer_leg_lines(
                    stops[0].get("station_name") or "",
                    stops[-1].get("station_name") or "",
                    train_code=code or "",
                    train_style=res["train_style"],
                    stop_names=[s.get("station_name") or "" for s in stops],
                )
                if rl:
                    res["rail_lines"] = rl
                    _attach_timetable_schedule_speed(res, distance_map)
                hops = rail_lines.infer_timetable_hops(stops, train_code=code or "", train_style=res["train_style"])
                for s, h in zip(stops, hops):
                    if h:
                        s["rail_line"] = h
            return _apply_train_features(
                res,
                style=res["train_style"],
                dw_flag=tk_flags.get("dw_flag") or "",
                ex_flag=tk_flags.get("exchange_train_flag") or "",
                train_flag=tk_flags.get("train_flag") or scr_flag,
            )
    # 退回车站大屏：把已抓取各站的经停拼成（可能不完整的）时刻表
    for tn in cand_nos:
        scr = db.rows("""SELECT station_train_code, station_no, station_name, station_telecode, arrive_time, start_time,
                                stopover_time, station_train_date
                         FROM station_trains WHERE train_no=? AND station_no IS NOT NULL
                         ORDER BY station_no, station_train_date DESC""", (tn,))
        seen, stops, code = set(), [], None
        for s in scr:
            code = code or s.get("station_train_code")
            if s["station_no"] in seen:
                continue
            seen.add(s["station_no"])
            stops.append({"station_no": s["station_no"], "station_name": s["station_name"],
                          "telecode": s["station_telecode"] or n2c.get(s.get("station_name")),
                          "arrive_time": s["arrive_time"], "start_time": s["start_time"],
                          "stopover_time": s["stopover_time"], "enabled": 1})
        if stops:
            st, scr_flag = transfer._lookup_train_meta(
                tn, live_train_no if tn == train_no else train_no, code, style_map=styles
            )
            res = {"train_no": tn, "station_train_code": code,
                   "train_style": st or styles.get(tn) or styles.get(train_no) or "",
                   "stops": stops, "complete": False, "source": "station_screen"}
            if len(stops) >= 2:
                rl = rail_lines.infer_leg_lines(
                    stops[0].get("station_name") or "",
                    stops[-1].get("station_name") or "",
                    train_code=code or "",
                    train_style=res["train_style"],
                    stop_names=[s.get("station_name") or "" for s in stops],
                )
                if rl:
                    res["rail_lines"] = rl
                    _attach_timetable_schedule_speed(res, distance_map)
                hops = rail_lines.infer_timetable_hops(stops, train_code=code or "", train_style=res["train_style"])
                for s, h in zip(stops, hops):
                    if h:
                        s["rail_line"] = h
            return _apply_train_features(
                res,
                style=res["train_style"],
                dw_flag=tk_flags.get("dw_flag") or "",
                ex_flag=tk_flags.get("exchange_train_flag") or "",
                train_flag=tk_flags.get("train_flag") or scr_flag,
            )
    raise HTTPException(404, f"车次({train_no})暂无时刻表数据")


@app.get("/api/trains")
def trains(q: str = "", limit: int = 50):
    limit = max(1, min(int(limit), 500))
    qs = (q or "").strip()
    if not qs:
        rows = db.rows("""SELECT train_no, station_train_code, MAX(train_date) train_date,
                                 COUNT(*) stop_count FROM train_stops
                          GROUP BY train_no LIMIT ?""", (limit,))
    else:
        up = qs.upper()
        clauses = ["station_train_code LIKE ?", "train_no LIKE ?"]
        params: list = [f"%{qs}%", f"%{qs}%"]
        if up in ("K", "V", "T", "N"):
            alt = {"K": "V", "V": "K", "T": "N", "N": "T"}[up]
            clauses.append("station_train_code LIKE ?")
            params.append(f"{alt}%")
        else:
            for mode in ("znv", "ztk"):
                conv = parsers.convert_train_code(up, mode)
                if conv and conv != up:
                    clauses.append("station_train_code LIKE ?")
                    params.append(f"%{conv}%")
        params.append(limit)
        where = " OR ".join(clauses)
        rows = db.rows(f"""SELECT train_no, station_train_code, MAX(train_date) train_date,
                                  COUNT(*) stop_count FROM train_stops
                           WHERE {where}
                           GROUP BY train_no LIMIT ?""", tuple(params))
    styles = _train_style_map([r.get("train_no") for r in rows if r.get("train_no")])
    for r in rows:
        st, scr_flag = transfer._lookup_train_meta(
            r.get("train_no"), None, r.get("station_train_code"), style_map=styles
        )
        _apply_train_features(r, style=st, train_flag=scr_flag)
        seq = transfer._lookup_stop_names(r.get("train_no"), None, r.get("station_train_code"))
        if seq and len(seq) >= 2:
            rl = rail_lines.infer_leg_lines(
                seq[0], seq[-1], train_code=r.get("station_train_code") or "", train_style=st, stop_names=seq
            )
            if rl:
                r["rail_lines"] = rl
    return rows


@app.get("/api/tickets")
def tickets(from_station: str, to_station: str, date: str):
    _check_date(date)
    f, t = _station_or_400(from_station), _station_or_400(to_station)
    tk_rows = db.rows(
        """SELECT * FROM tickets WHERE from_telecode=? AND to_telecode=? AND train_date=?
           ORDER BY start_time""",
        (f["telecode"], t["telecode"], date),
    )
    if not tk_rows:
        return tk_rows
    tns = list({r["train_no"] for r in tk_rows if r.get("train_no")})
    distance_map = transfer.load_leg_distances(tns)
    styles = _train_style_map(tns)
    price_buckets: dict[tuple[str, str, str], dict[str, list[dict]]] = {}
    if tns:
        ph = ",".join("?" * len(tns))
        for pr in db.rows(
            f"""SELECT train_no,from_station_no,to_station_no,train_date,seat_type,seat_name,price
                FROM prices WHERE train_no IN ({ph})
                ORDER BY train_date DESC, price ASC""",
            tuple(tns),
        ):
            fno_s = str(pr.get("from_station_no") or "").zfill(2)
            tno_s = str(pr.get("to_station_no") or "").zfill(2)
            key = (pr["train_no"], fno_s, tno_s)
            d_str = pr.get("train_date") or ""
            price_buckets.setdefault(key, {}).setdefault(d_str, []).append({
                "seat_type": pr["seat_type"],
                "seat": pr.get("seat_name") or pr["seat_type"],
                "price": pr["price"],
            })
    for r in tk_rows:
        r["from_name"] = f["name"]
        r["to_name"] = t["name"]
        st, scr_flag = transfer._lookup_train_meta(
            r.get("train_no"), None, r.get("station_train_code"), style_map=styles
        )
        _apply_train_features(
            r,
            style=st,
            dw_flag=r.get("dw_flag") or "",
            ex_flag=r.get("exchange_train_flag") or "",
            train_flag=(r.get("train_flag") or "") or scr_flag,
        )
        rl = rail_lines.infer_leg_lines(
            f["name"],
            t["name"],
            train_code=r.get("station_train_code") or "",
            train_style=st,
            stop_names=transfer._lookup_stop_names(r.get("train_no"), None, r.get("station_train_code")),
        )
        if rl:
            duration = transfer._colon_dur(r.get("duration"))
            if duration is None:
                dep, arr = transfer._minutes(r.get("start_time")), transfer._minutes(r.get("arrive_time"))
                if dep is not None and arr is not None:
                    duration = arr - dep if arr >= dep else arr + 1440 - dep
            transfer.attach_leg_schedule_speed({
                "rail_lines": rl,
                "train_no": r.get("train_no"),
                "from_telecode": f["telecode"],
                "from": f["name"],
                "to_telecode": t["telecode"],
                "to": t["name"],
                "duration_min": duration,
            }, distance_map)
            r["rail_lines"] = rl
        fno_s = str(r.get("from_station_no") or "").zfill(2)
        tno_s = str(r.get("to_station_no") or "").zfill(2)
        by_date = price_buckets.get((r["train_no"], fno_s, tno_s), {})
        if date in by_date:
            r["prices"] = by_date[date]
            r["price_date"] = date
            r["price_stale"] = False
        elif by_date:
            # 优先最新实测单日快照，与 _plan_tickets_job / transfer._price_map 口径一致
            latest_d = max(by_date)
            r["prices"] = by_date[latest_d]
            r["price_date"] = latest_d
            r["price_stale"] = bool(latest_d)
        else:
            r["prices"] = []
    return tk_rows


@app.get("/api/prices")
def prices(train_no: str):
    return db.rows("SELECT * FROM prices WHERE train_no=? ORDER BY train_date DESC, seat_type", (train_no,))


@app.delete("/api/cache")
def clear_cache(before_date: str | None = None, include_raw: bool = False):
    # WHY: before_date 缺省时 db.clear_cache(None) 会全表删光 station_trains/train_stops/
    # tickets/prices（全国全量重爬需数小时）。HTTP 入口一律要求显式日期；确需全量清空请传
    # 远期日期（如 2100-01-01），或在脚本里直接调用 db.clear_cache(None)。
    if not before_date:
        raise HTTPException(400, "必须显式给出 before_date（YYYY-MM-DD），否则将清空全部已爬数据")
    _check_date(before_date)
    return {"deleted": db.clear_cache(before_date, include_raw)}


# ---------- 换乘搜索 ----------
def _parse_group_ids(raw: str | None) -> list[int] | None:
    if raw is None:
        return None
    s = raw.strip()
    if not s:
        return None
    if s.lower() in ("none", "-"):
        return []
    out: list[int] = []
    for part in s.split(","):
        p = part.strip()
        if not p:
            continue
        try:
            out.append(int(p))
        except ValueError:
            raise HTTPException(400, f"active_group_ids 格式不合法：“{p}”")
    return out


def _parse_cross_stations(raw: str | None) -> list[str]:
    return list(dict.fromkeys(x.strip().upper() for x in str(raw or "").split(",") if x.strip()))


def _resolve_custom_cross_stations(stations: list[str] | None, query: str = "",
                                   mode: str | None = None) -> list[str]:
    normalized = list(dict.fromkeys(str(x).strip().upper() for x in (stations or []) if str(x).strip()))
    q = str(query or "").strip()
    if not normalized and not q:
        raise HTTPException(400, "自定义异站模式至少需要 1 个车站")
    resolved = db.resolve_stations(q, True, mode) if q else []
    if q and not resolved:
        raise HTTPException(400, db.station_resolve_error(q, mode))
    out = sorted(set(normalized) | {str(s["telecode"]).strip().upper() for s in resolved if s.get("telecode")})
    if not out:
        raise HTTPException(400, "自定义异站模式未解析到有效车站")
    if len(out) > geo.MAX_CUSTOM_CROSS_STATIONS:
        raise HTTPException(400, f"自定义异站模式最多选择 {geo.MAX_CUSTOM_CROSS_STATIONS} 个车站，当前匹配 {len(out)} 个")
    return out


def _validate_search_params(date: str, max_legs: int, cross_extra: int,
                            frontier_k: int | None, prune_level: str,
                            max_total_min: int | None, detour_ratio: float | None,
                            include_stations_mode: str = "or",
                            city_mode: str | None = None,
                            from_city_mode: str | None = None,
                            to_city_mode: str | None = None,
                            cross_radius_km: float = geo.DEFAULT_CROSS_RADIUS_KM,
                            cross_time_mode: str = "smart",
                            transit_discount_on: bool = True,
                            transit_discount_min: int = geo.DEFAULT_TRANSIT_DISCOUNT_MIN,
                            transit_proximity_m: int = geo.DEFAULT_TRANSIT_PROXIMITY_M,
                            fallback_ungeocoded: bool = False,
                            tree_prune_mode: str = "off",
                            province_mode: str = "off",
                            min_wait: int | None = None,
                            max_wait: int | None = None,
                            limit: int | None = None,
                            cross_mode: str = "radius",
                            cross_stations: list[str] | None = None,
                            cross_station_query: str = "",
                            cross_station_mode: str | None = None):
    _check_date(date)
    if max_legs < 1 or max_legs > 6:
        raise HTTPException(400, "max_legs 必须在 1-6 之间")
    if min_wait is not None and min_wait < 0:
        raise HTTPException(400, "min_wait 不能为负数")
    if max_wait is not None and max_wait < 0:
        raise HTTPException(400, "max_wait 不能为负数")
    if min_wait is not None and max_wait is not None and max_wait < min_wait:
        raise HTTPException(400, "max_wait 不能小于 min_wait")
    if limit is not None and limit < 0:
        raise HTTPException(400, "limit 不能为负数（0 表示不设条数上限）")
    if limit is not None and limit > transfer.MAX_RESULT_LIMIT:
        raise HTTPException(400, f"limit 过大（上限 {transfer.MAX_RESULT_LIMIT}，全量请配合程数/剪枝收窄）")
    if cross_extra < 0 or cross_extra > 360:
        raise HTTPException(400, "cross_extra 必须在 0-360 之间")
    if cross_radius_km < 0 or cross_radius_km > geo.MAX_CROSS_RADIUS_KM:
        raise HTTPException(400, f"cross_radius_km 必须在 0-{int(geo.MAX_CROSS_RADIUS_KM)} km 之间")
    if (cross_time_mode or "smart").strip().lower() not in ("smart", "fixed"):
        raise HTTPException(400, "cross_time_mode 必须为 smart 或 fixed")
    if transit_discount_min < 0 or transit_discount_min > 60:
        raise HTTPException(400, "transit_discount_min 必须在 0-60 分钟之间")
    if transit_proximity_m < 200 or transit_proximity_m > 5000:
        raise HTTPException(400, "transit_proximity_m 必须在 200-5000 米之间")
    if cross_mode == "radius" and cross_radius_km == 0 and fallback_ungeocoded:
        raise HTTPException(400, "半径 R=0（关闭按距离跨站建边）时不允许开启无坐标同城回退")
    if (tree_prune_mode or "off").strip().lower() not in ("off", "live", "step"):
        raise HTTPException(400, "tree_prune_mode 必须为 off / live / step")
    if (province_mode or "off").strip().lower() not in ("off", "allow", "exclude"):
        raise HTTPException(400, "province_mode 必须为 off / allow / exclude")
    if frontier_k is not None and (frontier_k < 0 or frontier_k > 64):
        raise HTTPException(400, "frontier_k 必须在 0-64 之间（0 表示不限束宽）")
    if prune_level not in ("unbounded", "relaxed", "balanced", "strict", "custom"):
        raise HTTPException(400, "prune_level 必须为 unbounded / relaxed / balanced / strict / custom")
    if max_total_min is not None and max_total_min != 0 and (max_total_min < 60 or max_total_min > 20160):
        raise HTTPException(400, "max_total_min 必须为 0（不限）或在 60-20160 分钟之间")
    if detour_ratio is not None and (detour_ratio < 0 or detour_ratio > 20):
        raise HTTPException(400, "detour_ratio 必须在 0-20 之间")
    if (include_stations_mode or "or").strip().lower() not in ("or", "and"):
        raise HTTPException(400, "include_stations_mode 必须为 or 或 and")
    for m in (city_mode, from_city_mode, to_city_mode):
        if m is not None and m not in _CITY_MODES:
            raise HTTPException(400, "city_mode 必须为 single / name / string / mixed / all")
    if cross_mode not in ("radius", "custom"):
        raise HTTPException(400, "cross_mode 必须为 radius 或 custom")
    if cross_station_mode is not None and cross_station_mode not in _CITY_MODES:
        raise HTTPException(400, "cross_station_mode 必须为 single / name / string / mixed / all")
    if cross_mode == "custom":
        if not cross_stations and not str(cross_station_query or "").strip():
            raise HTTPException(400, "自定义异站模式至少需要 1 个车站")
        normalized_cross = {str(tc).strip().upper() for tc in (cross_stations or []) if str(tc).strip()}
        if len(normalized_cross) > geo.MAX_CUSTOM_CROSS_STATIONS:
            raise HTTPException(400, f"自定义异站模式最多选择 {geo.MAX_CUSTOM_CROSS_STATIONS} 个车站")
        for tc in normalized_cross:
            if not re.fullmatch(r"[A-Z0-9]+", str(tc).strip().upper()):
                raise HTTPException(400, f"自定义异站车站码不合法：{tc}")


# WHY: HTTP 默认必须带上限——两段换乘枚举不设限（深圳→广州实测 37.4 万条），全量 JSON 可达
# 数百 MB，会把服务端与浏览器一起打死的。要全量请显式 limit=0。
@app.get("/api/transfers")
def transfers(from_station: str, to_station: str, date: str,
              min_wait: int = transfer.DEFAULT_MIN_WAIT, max_wait: int = transfer.DEFAULT_MAX_WAIT, limit: int = 1000,
              max_legs: int = 2, expand_city: bool = True,
              cross_extra: int = 60, frontier_k: int | None = None,
              prune_level: str = "balanced",
              max_total_min: int | None = None,
              detour_ratio: float | None = None,
              prune_dominated: bool | None = None,
              allow_cross_station: bool = True,
              hub_only: bool = False,
              hub_stations: str = "",
              allow_prefixes: str = "",
              exclude_prefixes: str = "",
              include_stations: str = "",
              exclude_stations: str = "",
              include_stations_mode: str = "or",
              city_mode: str | None = None,
              from_city_mode: str | None = None,
              to_city_mode: str | None = None,
              cross_radius_km: float = geo.DEFAULT_CROSS_RADIUS_KM,
              cross_time_mode: str = "smart",
              transit_discount_on: bool = True,
              transit_discount_min: int = geo.DEFAULT_TRANSIT_DISCOUNT_MIN,
              transit_proximity_m: int = geo.DEFAULT_TRANSIT_PROXIMITY_M,
              active_group_ids: str | None = None,
              fallback_ungeocoded: bool = False,
              cross_mode: str = "radius",
              cross_stations: str = "",
              cross_station_query: str = "",
              cross_station_mode: str | None = None,
              province_mode: str = "off",
              allow_provinces: str = "",
              exclude_provinces: str = "",
              block_unknown_prov: bool = False):
    _validate_search_params(
        date, max_legs, cross_extra, frontier_k, prune_level,
        max_total_min, detour_ratio, include_stations_mode,
        city_mode, from_city_mode, to_city_mode,
        cross_radius_km=cross_radius_km,
        cross_time_mode=cross_time_mode,
        transit_discount_on=transit_discount_on,
        transit_discount_min=transit_discount_min,
        transit_proximity_m=transit_proximity_m,
        fallback_ungeocoded=fallback_ungeocoded,
        province_mode=province_mode,
        min_wait=min_wait, max_wait=max_wait, limit=limit,
        cross_mode=cross_mode,
        cross_stations=_parse_cross_stations(cross_stations),
        cross_station_query=cross_station_query,
        cross_station_mode=cross_station_mode,
    )
    gids = _parse_group_ids(active_group_ids)
    custom_stations = _resolve_custom_cross_stations(
        _parse_cross_stations(cross_stations), cross_station_query, cross_station_mode
    ) if cross_mode == "custom" else []
    # WHY: 异站换乘的半径/换乘组/同城回退/枢纽折价全部建立在外部坐标与路网推断上，误差会直接
    # 变成“跨站换乘”的错误结论，地理判定在稳定之前默认关闭（见 db.geo_experimental）。
    # 但 cross_mode=custom 的站集是用户显式勾选的封闭集合：不读坐标、不做半径扩张、不并入
    # 未选车站，因此不受该闸门约束——否则“自定义异站选站”在默认配置下永远不可能生效。
    geo_ok = db.geo_experimental()
    if not geo_ok:
        allow_cross_station = (allow_cross_station and cross_mode == "custom"
                               and bool(custom_stations))
        cross_radius_km = 0.0
        transit_discount_on = False
        fallback_ungeocoded = False
        gids = []
    res = _run(
        transfer.search, from_station, to_station, date,
        min_wait, max_wait, limit, max_legs, expand_city, cross_extra, frontier_k,
        prune_level, max_total_min, detour_ratio, prune_dominated,
        allow_cross_station, hub_only, hub_stations,
        allow_prefixes, exclude_prefixes,
        include_stations, exclude_stations, include_stations_mode,
        city_mode, from_city_mode, to_city_mode,
        cross_radius_km, cross_time_mode, transit_discount_on,
        transit_discount_min, transit_proximity_m, gids, fallback_ungeocoded,
        province_mode=province_mode,
        allow_provinces=allow_provinces,
        exclude_provinces=exclude_provinces,
        block_unknown_prov=block_unknown_prov,
        cross_mode=cross_mode,
        cross_stations=custom_stations,
    )
    if isinstance(res, dict):
        res["geo_experimental"] = geo_ok
    return res


class TransferSearchReq(BaseModel):
    from_station: str
    to_station: str
    date: str
    min_wait: int = transfer.DEFAULT_MIN_WAIT
    max_wait: int = transfer.DEFAULT_MAX_WAIT
    limit: int = 1000
    max_legs: int = 2
    expand_city: bool = True
    cross_extra: int = 60
    frontier_k: int | None = None
    prune_level: str = "balanced"
    max_total_min: int | None = None
    detour_ratio: float | None = None
    prune_dominated: bool | None = None
    allow_cross_station: bool = True
    hub_only: bool = False
    hub_stations: str = ""
    allow_prefixes: str = ""
    exclude_prefixes: str = ""
    include_stations: str = ""
    exclude_stations: str = ""
    include_stations_mode: str = "or"
    city_mode: str | None = None
    from_city_mode: str | None = None
    to_city_mode: str | None = None
    cross_radius_km: float = geo.DEFAULT_CROSS_RADIUS_KM
    cross_time_mode: str = "smart"
    transit_discount_on: bool = True
    transit_discount_min: int = geo.DEFAULT_TRANSIT_DISCOUNT_MIN
    transit_proximity_m: int = geo.DEFAULT_TRANSIT_PROXIMITY_M
    active_group_ids: list[int] | None = None
    fallback_ungeocoded: bool = False
    cross_mode: str = "radius"
    cross_stations: list[str] = []
    cross_station_query: str = ""
    cross_station_mode: str | None = None
    tree_prune_mode: str = "off"
    province_mode: str = "off"
    allow_provinces: list[str] | str = []
    exclude_provinces: list[str] | str = []
    block_unknown_prov: bool = False


class TreePruneReq(BaseModel):
    prune_provinces: list[str] = []
    prune_cities: list[str] = []
    prune_stations: list[str] = []
    prune_paths: list[list[str]] = []
    unprune_provinces: list[str] = []
    unprune_cities: list[str] = []
    unprune_stations: list[str] = []
    unprune_paths: list[list[str]] = []
    action: str = "prune"


@app.post("/api/jobs/{job_id}/prune_tree")
def prune_job_tree(job_id: str, body: TreePruneReq):
    act = (body.action or "prune").strip().lower()
    if act not in ("prune", "continue", "continue_all", "pause"):
        raise HTTPException(400, "action 必须为 prune / continue / continue_all / pause")
    with _jobs_lock:
        if job_id not in jobs:
            raise HTTPException(404, "任务不存在")
        ctrl = _job_trees.get(job_id)
    if ctrl is None:
        raise HTTPException(404, "该任务未开启交互式分支树剪枝（或任务已结束）")
    return ctrl.apply_command(
        prune_provinces=body.prune_provinces,
        prune_cities=body.prune_cities,
        prune_stations=body.prune_stations,
        prune_paths=body.prune_paths,
        unprune_provinces=body.unprune_provinces,
        unprune_cities=body.unprune_cities,
        unprune_stations=body.unprune_stations,
        unprune_paths=body.unprune_paths,
        action=act,
    )


def _effective_max_legs(max_legs: int, include_stations: str = "", include_stations_mode: str = "or") -> int:
    """与 transfer.search 同步：必经 AND 站数超限时自动升程（上限 5），避免 total_steps 与分支树控制器失步。"""
    inc_mode = "and" if str(include_stations_mode or "or").strip().lower() == "and" else "or"
    if inc_mode == "and" and include_stations:
        inc_st = transfer._parse_tokens(include_stations)
        if inc_st and len(inc_st) > max_legs - 1:
            need = len(inc_st) + 1
            if need <= 5:
                return need
    return max_legs


def _transfer_search_job(job_id: str, ev: threading.Event, body: TransferSearchReq):
    def on_prog(done: int, total: int, cur: str):
        _job_update(job_id, done=done, total=total, sub_done=0, sub_total=0, current=cur)

    def on_sub(s_done: int, s_total: int, cur: str):
        _job_update(job_id, sub_done=s_done, sub_total=s_total, current=cur)

    tree_mode = (body.tree_prune_mode or "off").strip().lower()
    eff_legs = _effective_max_legs(body.max_legs, body.include_stations, body.include_stations_mode)
    geo_ok = db.geo_experimental()
    # 与 /api/transfers 同一口径：闸门关闭时归零的是依赖坐标的参数；
    # cross_mode=custom 的站集由用户显式勾选、不需要坐标，因此仍可参与异站换乘。
    custom_cross = body.cross_mode == "custom" and bool(body.cross_stations)
    allow_cross = bool(body.allow_cross_station) and (geo_ok or custom_cross)
    cross_radius = body.cross_radius_km if geo_ok else 0.0
    transit_discount = bool(body.transit_discount_on) and geo_ok
    fallback_geo = bool(body.fallback_ungeocoded) and geo_ok
    group_ids = body.active_group_ids if geo_ok else []
    ctrl = None
    if tree_mode in ("live", "step") and eff_legs >= 3:
        ctrl = transfer.TreePruneController(pause_after_layer=(tree_mode == "step"))
        with _jobs_lock:
            if job_id in jobs:
                _job_trees[job_id] = ctrl

    try:
        res = transfer.search(
            body.from_station, body.to_station, body.date,
            min_wait=body.min_wait, max_wait=body.max_wait, limit=body.limit,
            max_legs=body.max_legs, expand_city=body.expand_city,
            cross_extra=body.cross_extra, frontier_k=body.frontier_k,
            prune_level=body.prune_level,
            max_total_min=body.max_total_min,
            detour_ratio=body.detour_ratio,
            prune_dominated=body.prune_dominated,
            allow_cross_station=allow_cross,
            hub_only=body.hub_only,
            hub_stations=body.hub_stations,
            allow_prefixes=body.allow_prefixes,
            exclude_prefixes=body.exclude_prefixes,
            include_stations=body.include_stations,
            exclude_stations=body.exclude_stations,
            include_stations_mode=body.include_stations_mode,
            city_mode=body.city_mode,
            from_city_mode=body.from_city_mode,
            to_city_mode=body.to_city_mode,
            cross_radius_km=cross_radius,
            cross_time_mode=body.cross_time_mode,
            transit_discount_on=transit_discount,
            transit_discount_min=body.transit_discount_min,
            transit_proximity_m=body.transit_proximity_m,
            active_group_ids=group_ids,
            fallback_ungeocoded=fallback_geo,
            cross_mode=body.cross_mode,
            cross_stations=body.cross_stations,
            progress_cb=on_prog, cancel_event=ev, sub_cb=on_sub,
            tree_ctrl=ctrl,
            province_mode=body.province_mode,
            allow_provinces=body.allow_provinces,
            exclude_provinces=body.exclude_provinces,
            block_unknown_prov=body.block_unknown_prov,
        )
        if ev.is_set():
            _job_update(job_id, status="cancelled")
        else:
            if isinstance(res, dict):
                res["geo_experimental"] = geo_ok
            extra_tree = {}
            if ctrl is not None:
                # WHY: 搜索结束前保留最终分支树摘要与快照（tree_paused 置 False），
                # 便于前端从实时面板平稳过渡到“已完成·人工已剪 N 条”的复盘视图。
                extra_tree = ctrl.get_status()
                extra_tree["tree_paused"] = False
            _job_update(job_id, status="done", phase="done", sub_done=0, sub_total=0, result=res, **extra_tree)
    except transfer.SearchCancelled:
        _job_update(job_id, status="cancelled")
    except Exception as e:
        _job_update(job_id, status="error", error=str(e))
    finally:
        with _jobs_lock:
            _job_trees.pop(job_id, None)
        db.close_conn()


@app.post("/api/transfers/start")
def start_transfers(body: TransferSearchReq):
    """启动可实时查询进度与中途打断的换乘搜索任务。"""
    _validate_search_params(
        body.date, body.max_legs, body.cross_extra, body.frontier_k,
        body.prune_level, body.max_total_min, body.detour_ratio,
        body.include_stations_mode, body.city_mode,
        body.from_city_mode, body.to_city_mode,
        cross_radius_km=body.cross_radius_km,
        cross_time_mode=body.cross_time_mode,
        transit_discount_on=body.transit_discount_on,
        transit_discount_min=body.transit_discount_min,
        transit_proximity_m=body.transit_proximity_m,
        fallback_ungeocoded=body.fallback_ungeocoded,
        tree_prune_mode=body.tree_prune_mode,
        province_mode=body.province_mode,
        min_wait=body.min_wait, max_wait=body.max_wait, limit=body.limit,
        cross_mode=body.cross_mode,
        cross_stations=body.cross_stations,
        cross_station_query=body.cross_station_query,
        cross_station_mode=body.cross_station_mode,
    )
    if body.cross_mode == "custom":
        body.cross_stations = _resolve_custom_cross_stations(
            body.cross_stations, body.cross_station_query, body.cross_station_mode
        )
    f_mode = body.from_city_mode or body.city_mode
    t_mode = body.to_city_mode or body.city_mode
    fstations = db.resolve_stations(body.from_station, body.expand_city, f_mode)
    tstations = db.resolve_stations(body.to_station, body.expand_city, t_mode)
    if not fstations or not tstations:
        missing = body.from_station if not fstations else body.to_station
        miss_mode = f_mode if not fstations else t_mode
        raise HTTPException(400, db.station_resolve_error(missing, miss_mode))
    eff_legs = _effective_max_legs(body.max_legs, body.include_stations, body.include_stations_mode)
    total_steps = 6 if eff_legs < 3 else 5 + (eff_legs - 1)
    job_id, ev = _create_job({
        "status": "running", "phase": "search", "done": 0, "total": total_steps,
        "sub_done": 0, "sub_total": 0,
        "current": "正在准备换乘搜索...", "errors": [], "result": {},
    })
    _start_job_thread(job_id, _transfer_search_job, args=(job_id, ev, body))
    return {"job_id": job_id}


# ---------- 地理坐标、重轨邻近与换乘规则管理（方案 C v2） ----------
@app.get("/api/geo/status")
def geo_status():
    st = geo.geo_coverage_status()
    st["max_radius_km"] = geo.MAX_CROSS_RADIUS_KM
    st["default_radius_km"] = geo.DEFAULT_CROSS_RADIUS_KM
    st["default_proximity_m"] = geo.DEFAULT_TRANSIT_PROXIMITY_M
    st["default_discount_min"] = geo.DEFAULT_TRANSIT_DISCOUNT_MIN
    st["transfer_facilities"] = db.transfer_facility_stats()
    return st


@app.get("/api/geo/stations")
def geo_stations(status: str = "suspect", q: str = "", limit: int = 80):
    st_f = (status or "all").strip().lower()
    if st_f not in ("all", "missing", "suspect", "ok", "verified"):
        raise HTTPException(400, "status 必须为 all / missing / suspect / ok / verified")
    lim = max(1, min(500, int(limit)))
    clauses = []
    params: list = []
    if st_f == "missing":
        clauses.append("(lat IS NULL OR lon IS NULL OR coord_status='missing')")
    elif st_f != "all":
        clauses.append("coord_status=?")
        params.append(st_f)
    q_s = (q or "").strip()
    if q_s:
        like = f"%{q_s}%"
        clauses.append("(name LIKE ? OR telecode LIKE ? OR city LIKE ? OR pinyin LIKE ?)")
        params.extend([like, like, like, like])
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    total = db.rows(f"SELECT COUNT(*) c FROM stations {where}", tuple(params))[0]["c"]
    items = db.rows(
        f"""SELECT telecode, name, city, lat, lon, coord_source, coord_updated_at,
                   coord_status, coord_confidence, coord_issue,
                   transit_zone_id, nearest_rail_stop_distance_m, rail_access_mode,
                   is_major_hub, hub_override,
                   transfer_facility_status, transfer_facility_source,
                   transfer_facility_checked_at, transfer_facility_note
            FROM stations {where}
            ORDER BY CASE coord_status WHEN 'suspect' THEN 0 WHEN 'missing' THEN 1 WHEN 'ok' THEN 2 ELSE 3 END, name
            LIMIT ?""",
        (*params, lim),
    )
    # 前端勾选框要显示“有效枢纽”而不是物化列，否则人工关闭后仍显示为已勾选。
    for r in items:
        r["is_major_hub"] = geo.effective_hub(r.get("is_major_hub"), r.get("hub_override"), r.get("name"))
    return {"stations": items, "total": total}


class GeoStationReq(BaseModel):
    lat: float | None = None
    lon: float | None = None
    coord_status: str = "verified"
    transit_zone_id: str | None = None
    nearest_rail_stop_distance_m: int | None = -1
    is_major_hub: bool | None = None
    issue: str = ""


@app.post("/api/geo/station/{telecode}")
def geo_update_station(telecode: str, body: GeoStationReq):
    tc = (telecode or "").strip().upper()
    if body.lat is not None and body.lon is not None and not geo.in_china_bbox(body.lat, body.lon):
        st_info = db.resolve_station(tc) or {}
        st_prov = china_geo.infer_station_province(st_info.get("name"), st_info.get("city"))
        laos_ok = (st_prov == "老挝") and (13.5 <= body.lat <= 23.0 and 100.0 <= body.lon <= 108.0)
        if not laos_ok:
            raise HTTPException(400, "经纬度超出中国境内边界，拒绝保存")
    _run(
        db.update_station_coords,
        tc, body.lat, body.lon, "manual", body.coord_status,
        1.0 if body.coord_status == "verified" else None,
        body.issue,
        body.transit_zone_id,
        body.nearest_rail_stop_distance_m,
        None,
        body.is_major_hub,
    )
    if body.nearest_rail_stop_distance_m == -1 and body.lat is not None and body.lon is not None:
        geo.recompute_rail_proximity()
    row = db.rows("SELECT * FROM stations WHERE telecode=?", (tc,))
    return {"station": row[0] if row else None, "status": geo.geo_coverage_status()}


@app.post("/api/geo/nominatim/{telecode}")
def geo_manual_nominatim(telecode: str):
    try:
        return geo.manual_nominatim_lookup(telecode)
    except ValueError as e:
        msg_s = str(e)
        code = 429 if "礼貌间隔" in msg_s else 400
        raise HTTPException(code, msg_s)
    except Exception as e:
        raise HTTPException(502, f"Nominatim 请求失败：{e}")


@app.post("/api/geo/audit")
def geo_audit():
    audit = geo.audit_station_coords()
    prox = geo.recompute_rail_proximity()
    return {"audit": audit, "proximity": prox, "status": geo.geo_coverage_status()}


class GeoCrawlReq(BaseModel):
    trial_tiles: int | None = None
    force: bool = False
    reset_checkpoint: bool = False
    use_overpass: bool = True
    use_wikidata: bool = True
    overpass_delay: float = 3.5


def _geo_crawl_job(job_id: str, ev: threading.Event, body: GeoCrawlReq):
    def on_prog(done_u: int, tot_u: int, cur_msg: str, sub_d: int = 0, sub_t: int = 0):
        _job_update(job_id, done=done_u, total=tot_u, sub_done=sub_d, sub_total=sub_t, current=cur_msg)

    def on_log(line: str):
        _job_append(job_id, "log", line)

    try:
        crawler_geo = geo.GeoCoordCrawler()
        res = crawler_geo.run(
            force=body.force,
            reset_checkpoint=body.reset_checkpoint,
            use_overpass=body.use_overpass,
            use_wikidata=body.use_wikidata,
            trial_tiles=body.trial_tiles,
            overpass_delay=max(1.0, float(body.overpass_delay)),
            cancel_event=ev,
            progress_cb=on_prog,
            log_cb=on_log,
        )
        for err in res.get("errors") or []:
            _job_append(job_id, "errors", err)
        if ev.is_set():
            _job_update(job_id, status="cancelled", result=res)
        else:
            _job_update(job_id, status="done", phase="done", result=res)
    except InterruptedError:
        _job_update(job_id, status="cancelled")
    except Exception as e:
        _job_update(job_id, status="error", error=str(e))
    finally:
        db.close_conn()


@app.post("/api/geo/crawl/start")
def geo_crawl_start(body: GeoCrawlReq):
    if body.trial_tiles is not None and (body.trial_tiles < 1 or body.trial_tiles > len(geo.CHINA_OVERPASS_TILES)):
        raise HTTPException(400, f"trial_tiles 必须在 1-{len(geo.CHINA_OVERPASS_TILES)} 之间")
    tot = (body.trial_tiles or len(geo.CHINA_OVERPASS_TILES)) if body.use_overpass else 0
    if body.use_wikidata and body.trial_tiles is None:
        tot += 1
    job_id, ev = _create_job({
        "status": "running", "phase": "geo", "done": 0, "total": max(1, tot),
        "sub_done": 0, "sub_total": 0, "current": "准备公共地理数据源抓取…",
        "log": [], "errors": [], "result": {},
    })
    _start_job_thread(job_id, _geo_crawl_job, args=(job_id, ev, body))
    return {"job_id": job_id}


class TransferFacilitySyncReq(BaseModel):
    force: bool = False


def _transfer_facilities_job(job_id: str, ev: threading.Event, force: bool):
    crawler.set_cancel_event(ev)
    try:
        where = ("WHERE transfer_facility_source!='manual' OR transfer_facility_status='unknown'" if force else
                 "WHERE transfer_facility_status='unknown' OR transfer_facility_status=''")
        tcs = [r["telecode"] for r in db.rows(f"SELECT telecode FROM stations {where} ORDER BY telecode")]
        _job_update(job_id, total=len(tcs), current=f"待同步 {len(tcs)} 站")

        def on_prog(done: int, total: int, message: str):
            _job_update(job_id, done=done, total=total, current=message)

        res = crawler.crawl_transfer_facilities(tcs, cancel_event=ev, progress_cb=on_prog)
        for err in res.get("errors") or []:
            _job_append(job_id, "errors", err)
        if ev.is_set():
            _job_update(job_id, status="cancelled", result=res)
        else:
            _job_update(job_id, status="done", phase="done", result=res)
    except CrawlCancelled:
        _job_update(job_id, status="cancelled")
    except Exception as e:
        _job_update(job_id, status="error", error=str(e))
    finally:
        db.close_conn()


@app.post("/api/geo/transfer_facilities/start")
def transfer_facilities_start(body: TransferFacilitySyncReq):
    job_id, ev = _create_job({
        "status": "running", "phase": "facilities", "done": 0, "total": 0,
        "current": "准备同步车站换乘设施清单…", "log": [], "errors": [], "result": {},
    })
    _start_job_thread(job_id, _transfer_facilities_job, args=(job_id, ev, body.force))
    return {"job_id": job_id, "force": body.force}


class TransferFacilityReq(BaseModel):
    status: str
    note: str = ""


@app.post("/api/geo/transfer_facility/{telecode}")
def transfer_facility_manual(telecode: str, body: TransferFacilityReq):
    station = _run(db.set_transfer_facility_manual, telecode, body.status, body.note)
    return {"station": station, "transfer_facilities": db.transfer_facility_stats()}


@app.get("/api/transfer_groups")
def get_transfer_groups():
    return {"groups": db.list_transfer_groups()}


class TransferGroupReq(BaseModel):
    id: int | None = None
    name: str
    members: list[str]
    default_extra_min: int | None = 45
    enabled_by_default: bool = True
    connect_mode: str = "full_mesh"
    hub_telecode: str = ""
    note: str = ""


@app.post("/api/transfer_groups")
def save_transfer_group_api(body: TransferGroupReq):
    grp = _run(
        db.save_transfer_group,
        body.name, body.members, body.default_extra_min, body.note,
        body.enabled_by_default, body.connect_mode, body.hub_telecode, body.id,
    )
    return {"group": grp, "groups": db.list_transfer_groups()}


@app.delete("/api/transfer_groups/{group_id}")
def delete_transfer_group_api(group_id: int):
    ok = db.delete_transfer_group(group_id)
    if not ok:
        raise HTTPException(404, f"换乘组 #{group_id} 不存在")
    return {"ok": True, "groups": db.list_transfer_groups()}


@app.get("/api/transfer_pairs")
def get_transfer_pairs():
    return {"pairs": db.list_transfer_pair_overrides()}


class TransferPairReq(BaseModel):
    a_telecode: str
    b_telecode: str
    mode: str = "allow"
    custom_extra_min: int | None = None
    note: str = ""


@app.post("/api/transfer_pairs")
def save_transfer_pair_api(body: TransferPairReq):
    a_st = db.resolve_station(body.a_telecode)
    b_st = db.resolve_station(body.b_telecode)
    t1 = a_st["telecode"] if a_st else body.a_telecode
    t2 = b_st["telecode"] if b_st else body.b_telecode
    pair = _run(db.save_transfer_pair_override, t1, t2, body.mode, body.custom_extra_min, body.note)
    return {"pair": pair, "pairs": db.list_transfer_pair_overrides()}


@app.delete("/api/transfer_pairs/{pair_id}")
def delete_transfer_pair_api(pair_id: int):
    ok = db.delete_transfer_pair_override(pair_id)
    if not ok:
        raise HTTPException(404, f"站对覆盖规则 #{pair_id} 不存在")
    return {"ok": True, "pairs": db.list_transfer_pair_overrides()}


@app.get("/api/transfer_pairs/preview")
def preview_transfer_pair(a: str, b: str,
                          cross_radius_km: float = geo.DEFAULT_CROSS_RADIUS_KM,
                          cross_time_mode: str = "smart",
                          transit_discount_on: bool = True,
                          transit_discount_min: int = geo.DEFAULT_TRANSIT_DISCOUNT_MIN,
                          transit_proximity_m: int = geo.DEFAULT_TRANSIT_PROXIMITY_M,
                          active_group_ids: str | None = None,
                          fallback_ungeocoded: bool = False):
    sa, sb = _station_or_400(a), _station_or_400(b)
    st_rows = db.rows(
        """SELECT telecode, name, city, lat, lon, coord_status, coord_confidence,
                  transit_zone_id, nearest_rail_stop_distance_m, rail_access_mode, is_major_hub
           FROM stations"""
    )
    idx = geo.StationGeoIndex(st_rows, db.list_transfer_groups(), db.list_transfer_pair_overrides(), geo.load_transit_cities())
    cfg = geo.resolve_cross_cfg(
        cross_extra=60,
        cross_radius_km=cross_radius_km,
        cross_time_mode=cross_time_mode,
        transit_discount_on=transit_discount_on,
        transit_discount_min=transit_discount_min,
        transit_proximity_m=transit_proximity_m,
        active_group_ids=_parse_group_ids(active_group_ids),
        fallback_ungeocoded=fallback_ungeocoded,
        geo_index=idx,
    )
    tc1, tc2 = sa["telecode"], sb["telecode"]
    ev_res = geo.eval_cross_pair(tc1, tc2, idx, cfg)
    c1, c2 = idx.coords.get(tc1), idx.coords.get(tc2)
    raw_dist = geo.haversine_km(c1[0], c1[1], c2[0], c2[1]) if (c1 and c2) else None
    return {
        "a": {"telecode": tc1, "name": sa["name"], "city": sa.get("city", ""), "coord_status": idx.status_of.get(tc1, "missing"), "transit_zone_id": idx.zone_of.get(tc1, ""), "nearest_rail_stop_distance_m": idx.rail_dist_of.get(tc1), "rail_access_mode": idx.access_mode_of.get(tc1, "none"), "is_major_hub": bool(idx.is_hub.get(tc1))},
        "b": {"telecode": tc2, "name": sb["name"], "city": sb.get("city", ""), "coord_status": idx.status_of.get(tc2, "missing"), "transit_zone_id": idx.zone_of.get(tc2, ""), "nearest_rail_stop_distance_m": idx.rail_dist_of.get(tc2), "rail_access_mode": idx.access_mode_of.get(tc2, "none"), "is_major_hub": bool(idx.is_hub.get(tc2))},
        "distance_km": raw_dist,
        "connected": ev_res is not None,
        "eval": ev_res,
    }


@app.get("/api/transit_cities")
def get_transit_cities():
    cities = geo.load_transit_cities()
    return {
        "cities": [{"city": k, "label": v} for k, v in sorted(cities.items())],
        "zones": geo.CROSS_CITY_TRANSIT_ZONES,
    }


class TransitCityReq(BaseModel):
    city: str
    label: str | None = "地铁/市域"
    enabled: bool = True


@app.post("/api/transit_cities")
def save_transit_city_api(body: TransitCityReq):
    if not (body.city or "").strip():
        raise HTTPException(400, "城市名称不能为空")
    cities = geo.save_transit_city_override(body.city, body.label, body.enabled)
    return {"cities": [{"city": k, "label": v} for k, v in sorted(cities.items())]}


@app.post("/api/transit_cities/reset")
def reset_transit_cities_api():
    cities = geo.reset_transit_cities()
    return {"cities": [{"city": k, "label": v} for k, v in sorted(cities.items())]}


# ---------- 方案票价/余票实时查询 ----------
class PlanLeg(BaseModel):
    train_no: str
    train: str | None = None
    date: str
    from_telecode: str | None = None
    to_telecode: str | None = None
    from_name: str = ""
    to_name: str = ""
    depart: str | None = None
    arrive: str | None = None
    from_station_no: str | None = None
    to_station_no: str | None = None
    service_check: str = ""


class PlanTicketsReq(BaseModel):
    legs: list[PlanLeg]
    fetch_styles: bool = False
    max_style_screens: int = MAX_PLAN_STYLE_SCREENS
    mode: str = "both"
    seat_types: list[str] = []
    match_level: str = "standard"


def _leg_ident(l: PlanLeg) -> tuple:
    return (l.train_no, l.from_telecode or l.from_name, l.to_telecode or l.to_name, l.date)


PLAN_SEAT_CODES = {
    "swz": "9", "tz": "P", "yxyz": "D", "zy": "M", "ze": "O",
    "gr": "6", "rw": "4", "yw": "3", "rz": "2", "yz": "1", "wz": "WZ",
    "ydw": "I", "edw": "J", "dwo": "D", "fwo": "F",
}


def _plan_seat_codes(seat_types: list[str] | None) -> str:
    out = []
    for seat in seat_types or []:
        code = PLAN_SEAT_CODES.get(str(seat).strip())
        if code and code not in out:
            out.append(code)
    return "".join(out)


def _hm_slice(s: str | None) -> str:
    v = (s or "").strip()
    if len(v) >= 16 and v[10] in (" ", "T"):
        return v[11:16]
    if len(v) == 5 and v[2] == ":":
        return v
    return ""


@app.post("/api/plan_tickets")
def plan_tickets(body: PlanTicketsReq):
    if body.mode not in ("tickets", "prices", "both"):
        raise HTTPException(400, "mode 必须为 tickets / prices / both")
    if body.match_level not in ("loose", "standard", "strict"):
        raise HTTPException(400, "match_level 必须为 loose / standard / strict")
    # WHY: 每个行程段都会落到 crawler 的限速队列上，数百段会在 SQL 变量上限前先把任务拖成小时级，
    # 因此显式限制单次提交的段数（前端一页最多 50 个方案 × 5 段，远低于此上限）。
    if len(body.legs) > 300:
        raise HTTPException(400, "单次最多提交 300 个行程段，请分页查询")
    legs, seen = [], set()
    for l in body.legs:
        if l.service_check == "not_running":
            continue
        _check_date(l.date)
        fs = db.resolve_station(l.from_telecode) if l.from_telecode else db.resolve_station(l.from_name)
        ts = db.resolve_station(l.to_telecode) if l.to_telecode else db.resolve_station(l.to_name)
        # WHY: 显式电报码需规范化为库中的标准码（resolve_station 会 strip+upper），且解析失败必须报错，
        # 否则 "vnp"/" VNP"/"ZZZ" 会用原始串进查询，静默拿到空余票或被当成合法车站。
        if l.from_telecode and not fs:
            raise HTTPException(400, f"无法识别电报码：{l.from_telecode}")
        if l.to_telecode and not ts:
            raise HTTPException(400, f"无法识别电报码：{l.to_telecode}")
        f = (fs or {}).get("telecode")
        t = (ts or {}).get("telecode")
        if not f or not t:
            raise HTTPException(400, f"无法识别车站：{l.from_name or l.from_telecode} / {l.to_name or l.to_telecode}")
        key = _leg_ident(l)
        if key in seen:
            continue
        seen.add(key)
        legs.append({
            "key": "|".join(key), "train_no": l.train_no, "train": l.train or "",
            "from": f, "to": t,
            "from_name": l.from_name or (fs or {}).get("name") or "",
            "to_name": l.to_name or (ts or {}).get("name") or "",
            "date": l.date,
            "depart": l.depart or "",
            "arrive": l.arrive or "",
            "fno": l.from_station_no,
            "tno": l.to_station_no,
        })
    if not legs:
        raise HTTPException(400, "没有可查询的行程段")
    max_sc = max(0, min(int(body.max_style_screens or 0), 10))
    job_id, ev = _create_job({"status": "running", "phase": "tickets", "done": 0, "total": 0,
                               "current": "正在准备查询余票...", "errors": [], "result": {}})
    _start_job_thread(
        job_id,
        _plan_tickets_job,
        args=(job_id, ev, legs),
        kwargs={"fetch_styles": bool(body.fetch_styles), "max_style_screens": max_sc,
                "mode": body.mode, "seat_types": body.seat_types, "match_level": body.match_level},
    )
    return {"job_id": job_id, "legs": len(legs)}


def _plan_tickets_job(job_id: str, ev: threading.Event, legs: list[dict],
                      fetch_styles: bool = False, max_style_screens: int = MAX_PLAN_STYLE_SCREENS,
                      mode: str = "both", seat_types: list[str] | None = None,
                      match_level: str = "standard"):
    crawler.set_cancel_event(ev)
    try:
        today = db.cn_today().isoformat()
        tc_name = _station_name_map({l["from"] for l in legs} | {l["to"] for l in legs})
        for l in legs:
            if l.get("from_name"):
                tc_name.setdefault(l["from"], l["from_name"])
            if l.get("to_name"):
                tc_name.setdefault(l["to"], l["to_name"])
        train_codes = _train_code_map({l["train_no"] for l in legs})
        for l in legs:
            if l.get("train"):
                train_codes.setdefault(l["train_no"], l["train"])
        style_map = transfer._style_map()
        query_tickets = mode in ("tickets", "both")
        query_prices = mode in ("prices", "both")
        selected_seat_codes = _plan_seat_codes(seat_types)

        # 若调用方未传入 depart/arrive（如旧接口直调），从本地时刻表/大屏补出物理时刻用于跨号匹配
        db_sched: dict[tuple[str, str, str], tuple[str, str]] = {}
        need_sched_tns = {
            l["train_no"] for l in legs
            if not (_hm_slice(l.get("depart")) and _hm_slice(l.get("arrive")))
        }
        if need_sched_tns:
            ph_s = ",".join("?" * len(need_sched_tns))
            n2c = db.station_lookup()
            dep_by: dict[tuple[str, str], str] = {}
            arr_by: dict[tuple[str, str], str] = {}
            for r in db.rows(
                f"SELECT train_no,telecode,station_name,start_time,arrive_time FROM train_stops WHERE train_no IN ({ph_s}) ORDER BY train_date DESC",
                tuple(need_sched_tns),
            ):
                tc = r["telecode"] or n2c.get(r["station_name"])
                if tc:
                    if r["start_time"] and r["start_time"] != "----":
                        dep_by.setdefault((r["train_no"], tc), r["start_time"])
                    if r["arrive_time"] and r["arrive_time"] != "----":
                        arr_by.setdefault((r["train_no"], tc), r["arrive_time"])
            for r in db.rows(
                f"SELECT train_no,station_telecode,start_time,arrive_time FROM station_trains WHERE train_no IN ({ph_s}) ORDER BY station_train_date DESC",
                tuple(need_sched_tns),
            ):
                tc = r["station_telecode"]
                if tc:
                    if r["start_time"] and r["start_time"] != "----":
                        dep_by.setdefault((r["train_no"], tc), r["start_time"])
                    if r["arrive_time"] and r["arrive_time"] != "----":
                        arr_by.setdefault((r["train_no"], tc), r["arrive_time"])
            for l in legs:
                dh = dep_by.get((l["train_no"], l["from"]))
                ah = arr_by.get((l["train_no"], l["to"]))
                if dh and ah:
                    db_sched[(l["train_no"], l["from"], l["to"])] = (dh, ah)

        pairs = list(dict.fromkeys((l["from"], l["to"], l["date"]) for l in legs))
        sno = transfer._load_sno()
        done_pairs: set[tuple] = set()
        failed_pairs: dict[tuple, str] = {}

        def _leg_times(l: dict) -> tuple[str, str]:
            dh = _hm_slice(l.get("depart"))
            ah = _hm_slice(l.get("arrive"))
            if dh and ah:
                return dh, ah
            return db_sched.get((l["train_no"], l["from"], l["to"]), ("", ""))

        distance_map: dict = {}
        loaded_distance_tns: set[str] = set()

        def ensure_distances(tns, force: bool = False) -> None:
            missing = {x for x in tns if x and (force or x not in loaded_distance_tns)}
            if missing:
                distance_map.update(transfer.load_leg_distances(missing))
                loaded_distance_tns.update(missing)

        def find_tk(maps, l: dict):
            """三层实时余票匹配：train_no 精确 -> 同大类数字(T↔N,K↔V) -> 同物理时刻(K8278→V4278)。

            WHY（根级口径）：2026-11-25 普速车次调整不仅改字母（K→V, T→N），8xxx/7xxx 等区间车次
            还同步重编了数字段（如 K8278→V4278, train_no 47000K827850→47000V427810）；
            因此仅靠 _train_digits 会漏匹配并报错。在同区间同日期下依次校验：
            1) 精确 train_no；
            2) 同大类数字（防 K10 误配 G10，也靠 train_style 防未来真动车 T/K 误配 N/V）；
            3) 普速物理发/到时刻 (dep_hm, arr_hm)，唯一锚定改头+改号车次。
            """
            tk_map, by_code, by_sched = maps
            r = tk_map.get((l["train_no"], l["from"], l["to"], l["date"]))
            if r:
                return r
            plan_code = l.get("train") or train_codes.get(l["train_no"], "")
            is_emu = parsers.is_emu_style(style_map.get(l["train_no"]))
            fam = parsers.train_class_family(plan_code, is_emu=is_emu)
            dep_hm, arr_hm = _leg_times(l)

            digs = []
            for src in (plan_code, parsers.train_no_root_code(l["train_no"])):
                d_val = parsers.train_digits(src)
                if d_val and d_val not in digs:
                    digs.append(d_val)
            for dig in digs:
                cands = by_code.get((dig, l["from"], l["to"], l["date"]))
                if cands:
                    matched = [
                        x for x in cands
                        if (not fam or parsers.train_class_family(
                            x["station_train_code"] or parsers.train_no_root_code(x["train_no"]),
                            is_emu=parsers.is_emu_style(style_map.get(x["train_no"])),
                        ) == fam)
                    ]
                    if matched:
                        if dep_hm and arr_hm:
                            exact_tm = [x for x in matched if x.get("start_time") == dep_hm and x.get("arrive_time") == arr_hm]
                            if exact_tm:
                                return max(exact_tm, key=lambda x: x["id"])
                        return max(matched, key=lambda x: x["id"])

            if (not plan_code or parsers.is_conv_code(plan_code, is_emu=is_emu)) and dep_hm and arr_hm:
                cands = by_sched.get((l["from"], l["to"], l["date"], dep_hm, arr_hm))
                if cands:
                    conv = [
                        x for x in cands
                        if parsers.is_conv_code(
                            x["station_train_code"],
                            is_emu=parsers.is_emu_style(style_map.get(x["train_no"])),
                        )
                    ]
                    if conv:
                        if fam:
                            same_fam = [
                                x for x in conv
                                if parsers.train_class_family(
                                    x["station_train_code"],
                                    is_emu=parsers.is_emu_style(style_map.get(x["train_no"])),
                                ) == fam
                            ]
                            if same_fam:
                                return max(same_fam, key=lambda x: x["id"])
                        return max(conv, key=lambda x: x["id"])
            return None

        def build_out(maps, allow_missing_error: bool) -> dict:
            out = {}
            ensure_distances([l["train_no"] for l in legs] + [r["train_no"] for r in maps[0].values()])
            for l in legs:
                pair = (l["from"], l["to"], l["date"])
                res = {}
                r = find_tk(maps, l)
                if r:
                    res["seats"] = json.loads(r["seats"] or "{}")
                    res["can_web_buy"] = r["can_web_buy"]
                    res["seat_statuses"] = {
                        seat: transfer.classify_seat_status(res["seats"], res["can_web_buy"], seat, match_level)
                        for seat in res["seats"]
                    }
                    # WHY: tickets 自身也带 fetched_at（写入时刻判序用），JOIN 列必须改名，
                    # 否则 sqlite3.Row 的同名列按首个取值会退化成空串。
                    ts = (r.get("raw_fetched_at") or r.get("fetched_at")
                          or db.cn_now().isoformat(timespec="seconds"))
                    res["ticket_updated"] = ts.replace("T", " ")[:16]
                    live_code = r["station_train_code"] or ""
                    plan_code = l.get("train") or train_codes.get(l["train_no"], "")
                    if live_code and (not plan_code or live_code != plan_code):
                        res["live_train"] = live_code
                    if r["train_no"] and r["train_no"] != l["train_no"]:
                        res["live_train_no"] = r["train_no"]
                elif allow_missing_error and pair in failed_pairs:
                    res["error"] = f"余票请求失败：{failed_pairs[pair]}"
                elif allow_missing_error and pair in done_pairs:
                    res["error"] = "当日该区间余票查询中无此车次"

                plan_fno = l.get("fno") or sno.get((l["train_no"], l["from"]))
                plan_tno = l.get("tno") or sno.get((l["train_no"], l["to"]))
                price_attempts = []
                if r:
                    rf = r.get("from_station_no") or plan_fno
                    rt = r.get("to_station_no") or plan_tno
                    if rf and rt:
                        price_attempts.append((r["train_no"], str(rf).zfill(2), str(rt).zfill(2)))
                if plan_fno and plan_tno:
                    item = (l["train_no"], str(plan_fno).zfill(2), str(plan_tno).zfill(2))
                    if item not in price_attempts:
                        price_attempts.append(item)

                pr = []
                for pno, fno_s, tno_s in price_attempts:
                    pr = db.rows("""SELECT seat_type,seat_name,price,train_date FROM prices
                                    WHERE train_no=? AND from_station_no=? AND to_station_no=? AND train_date=?
                                    ORDER BY price""",
                                 (pno, fno_s, tno_s, l["date"]))
                    if not pr:
                        pr = db.rows("""SELECT seat_type,seat_name,price,train_date FROM prices
                                        WHERE train_no=? AND from_station_no=? AND to_station_no=?
                                        AND train_date=(SELECT MAX(train_date) FROM prices WHERE train_no=? AND from_station_no=? AND to_station_no=?)
                                        ORDER BY price""",
                                     (pno, fno_s, tno_s, pno, fno_s, tno_s))
                    if pr:
                        break
                if pr:
                    res["prices"] = [{"seat_type": x["seat_type"], "seat": x["seat_name"], "price": x["price"]} for x in pr]
                    if pr[0]["train_date"]:
                        res["price_date"] = pr[0]["train_date"]
                        if pr[0]["train_date"] != l["date"]:
                            res["price_stale"] = True
                plan_code_now = l.get("train") or train_codes.get(l["train_no"], "")
                live_code_now = (r.get("station_train_code") if r else "") or ""
                st, scr_flag = transfer._lookup_train_meta(
                    r["train_no"] if r else None,
                    l["train_no"],
                    live_code_now or plan_code_now,
                )
                _apply_train_features(
                    res,
                    style=st,
                    dw_flag=(r.get("dw_flag") if r else "") or "",
                    ex_flag=(r.get("exchange_train_flag") if r else "") or "",
                    train_flag=((r.get("train_flag") if r else "") or "") or scr_flag,
                )
                rl = rail_lines.infer_leg_lines(
                    l.get("from_name") or tc_name.get(l["from"], ""),
                    l.get("to_name") or tc_name.get(l["to"], ""),
                    train_code=live_code_now or plan_code_now,
                    train_style=st,
                    stop_names=transfer._lookup_stop_names(
                        r["train_no"] if r else None, l["train_no"], live_code_now or plan_code_now
                    ),
                )
                if rl:
                    duration = None
                    if len(l.get("depart") or "") >= 16 and len(l.get("arrive") or "") >= 16:
                        try:
                            duration = transfer._epoch(l["arrive"]) - transfer._epoch(l["depart"])
                        except (TypeError, ValueError):
                            pass
                    if duration is None:
                        dh, ah = _leg_times(l)
                        dep, arr = transfer._minutes(dh), transfer._minutes(ah)
                        if dep is not None and arr is not None:
                            duration = arr - dep if arr >= dep else arr + 1440 - dep
                    transfer.attach_leg_schedule_speed({
                        "rail_lines": rl,
                        "train_no": r["train_no"] if r else l["train_no"],
                        "live_train_no": r["train_no"] if r and r["train_no"] != l["train_no"] else None,
                        "from_telecode": l["from"],
                        "from": l.get("from_name") or tc_name.get(l["from"], ""),
                        "to_telecode": l["to"],
                        "to": l.get("to_name") or tc_name.get(l["to"], ""),
                        "duration_min": duration,
                    }, distance_map)
                    res["rail_lines"] = rl
                if res:
                    out[l["key"]] = res
            return out

        def load_tk(target_pairs):
            tk_map, by_code, by_sched = {}, {}, {}
            for f, t, d in target_pairs:
                for r in db.rows("""SELECT t.*, r.fetched_at AS raw_fetched_at FROM tickets t
                                    LEFT JOIN raw_payloads r ON r.id=t.raw_id
                                    WHERE t.from_telecode=? AND t.to_telecode=? AND t.train_date=?""",
                                 (f, t, d)):
                    tk_map[(r["train_no"], f, t, d)] = r
                    if r["station_train_code"]:
                        train_codes.setdefault(r["train_no"], r["station_train_code"])
                    seen_digs = set()
                    for c_src in (r["station_train_code"], parsers.train_no_root_code(r["train_no"])):
                        dig = parsers.train_digits(c_src)
                        if dig and dig not in seen_digs:
                            seen_digs.add(dig)
                            by_code.setdefault((dig, f, t, d), []).append(r)
                    if r.get("start_time") and r.get("arrive_time"):
                        by_sched.setdefault((f, t, d, r["start_time"], r["arrive_time"]), []).append(r)
            return tk_map, by_code, by_sched

        if query_tickets:
            _job_update(job_id, phase="tickets", total=len(pairs))
            for f, t, d in pairs:
                if ev.is_set():
                    _job_update(job_id, result=build_out(load_tk(done_pairs), False), status="cancelled")
                    return
                _job_update(job_id, current=f"余票 {_fmt_station(tc_name.get(f), f)}→{_fmt_station(tc_name.get(t), t)} ({d})")
                # 已过去的日期不再实时查询，仅用已入库缓存
                ok = True
                if d >= today:
                    try:
                        crawler.crawl_tickets(f, t, d)
                    except CrawlCancelled:
                        _job_update(job_id, result=build_out(load_tk(done_pairs), False), status="cancelled")
                        return
                    except Exception as e:
                        ok = False
                        failed_pairs[(f, t, d)] = str(e)
                        _job_append(job_id, "errors",
                                    f"余票 {_fmt_station(tc_name.get(f), f)}→{_fmt_station(tc_name.get(t), t)} {d}: {e}")
                if ok:
                    done_pairs.add((f, t, d))
                _job_inc(job_id, "done")
        else:
            _job_update(job_id, phase="cache", total=len(pairs), done=len(pairs), current="仅查询价格，使用本地余票/站序缓存")

        maps = load_tk(pairs)
        if not query_prices:
            _job_update(job_id, result=build_out(maps, query_tickets), phase="done", status="done")
            return
        need = {}
        for l in legs:
            r = find_tk(maps, l)
            if r:
                fno = r["from_station_no"] or l.get("fno") or sno.get((l["train_no"], l["from"]))
                tno = r["to_station_no"] or l.get("tno") or sno.get((l["train_no"], l["to"]))
                pno = r["train_no"]
            else:
                fno = l.get("fno") or sno.get((l["train_no"], l["from"]))
                tno = l.get("tno") or sno.get((l["train_no"], l["to"]))
                pno = l["train_no"]
            if not fno or not tno or l["date"] < today:
                continue
            fno, tno = str(fno).zfill(2), str(tno).zfill(2)
            if db.rows("SELECT 1 FROM prices WHERE train_no=? AND from_station_no=? AND to_station_no=? AND train_date=? LIMIT 1",
                       (pno, fno, tno, l["date"])):
                continue
            need.setdefault((pno, fno, tno, l["date"]), selected_seat_codes or (r["seat_types"] if r else "") or "")

        # 余票阶段结束先回传一次结果，界面可立即展示席别余票与内嵌票价
        _job_update(job_id, result=build_out(maps, True))

        with _jobs_lock:
            cur_total = jobs[job_id]["total"]
        _job_update(job_id, phase="price", total=cur_total + len(need))
        for (tn, fno, tno, d), st in need.items():
            if ev.is_set():
                _job_update(job_id, result=build_out(maps, True), status="cancelled")
                return
            t_label = _fmt_train(train_codes.get(tn), tn)
            _job_update(job_id, current=f"票价 {t_label} {fno}→{tno}")
            try:
                crawler.crawl_price(tn, fno, tno, st, d)
            except CrawlCancelled:
                _job_update(job_id, result=build_out(maps, True), status="cancelled")
                return
            except Exception as e:
                _job_append(job_id, "errors", f"票价 {t_label} {fno}→{tno}: {e}")
            _job_inc(job_id, "done")
            _job_update(job_id, result=build_out(maps, True))

        # 增量补抓车型：仅对缺 train_style 的车次，按出发站(station,date)去重并优先枢纽，
        # 单批硬上限 max_style_screens（默认6次），1 次大屏请求可覆盖整站上百趟车且入库不重复查
        if fetch_styles and max_style_screens > 0:
            missing_counts: dict[tuple[str, str], int] = {}
            for l in legs:
                if l["date"] < today:
                    continue
                r = find_tk(maps, l)
                code_now = ((r.get("station_train_code") if r else "") or l.get("train")
                            or train_codes.get(l["train_no"], ""))
                st_cur, _ = transfer._lookup_train_meta(
                    r["train_no"] if r else None, l["train_no"], code_now
                )
                if not st_cur and not _station_screen_cached(l["from"], l["date"]):
                    sk = (l["from"], l["date"])
                    missing_counts[sk] = missing_counts.get(sk, 0) + 1
            style_targets = [
                k for k, _ in sorted(missing_counts.items(), key=lambda kv: -kv[1])[:max_style_screens]
            ]
            if style_targets:
                with _jobs_lock:
                    cur_total = jobs[job_id]["total"]
                _job_update(job_id, phase="style", total=cur_total + len(style_targets))
                for ftc, sd in style_targets:
                    if ev.is_set():
                        _job_update(job_id, result=build_out(maps, True), status="cancelled")
                        return
                    still_missing = False
                    for l in legs:
                        if l["from"] == ftc and l["date"] == sd:
                            r = find_tk(maps, l)
                            code_now = ((r.get("station_train_code") if r else "") or l.get("train")
                                        or train_codes.get(l["train_no"], ""))
                            st_cur, _ = transfer._lookup_train_meta(
                                r["train_no"] if r else None, l["train_no"], code_now
                            )
                            if not st_cur:
                                still_missing = True
                                break
                    _job_update(job_id, current=f"补查车型 {_fmt_station(tc_name.get(ftc), ftc)} ({sd})")
                    if still_missing:
                        try:
                            _ensure_station_style_screen(ftc, sd)
                        except CrawlCancelled:
                            _job_update(job_id, result=build_out(maps, True), status="cancelled")
                            return
                        except Exception:
                            # 车型大屏补查失败不阻断余票/票价成功返回
                            pass
                    ensure_distances(
                        [l["train_no"] for l in legs] + [r["train_no"] for r in maps[0].values()],
                        force=True,
                    )
                    _job_inc(job_id, "done")
                    _job_update(job_id, result=build_out(maps, True))

        _job_update(job_id, result=build_out(maps, True), phase="done", status="done")
    except CrawlCancelled:
        _job_update(job_id, status="cancelled")
    except Exception as e:
        _job_append(job_id, "errors", f"查票任务异常：{e}")
        _job_update(job_id, status="error", error=str(e))
    finally:
        crawler.set_cancel_event(None)
        db.close_conn()


app.mount("/static", StaticFiles(directory=STATIC), name="static")
