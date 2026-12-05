"""内置爬虫：车站经由车次（车站大屏）、车次时刻表、站间余票、票价。

仅访问 12306 公开查询接口，全局限速，原始返回全部留档。
"""
import json
import re
import threading
import time

try:
    import requests
except ImportError:
    # 无 requests 三方库时回退至标准库 HTTP 会话，保证纯 Python 环境可直接启动与抓取
    import http.cookiejar
    import urllib.error
    import urllib.parse
    import urllib.request

    class _StdlibRequestException(Exception):
        pass

    class _StdlibResponse:
        def __init__(self, status_code: int, body: bytes, charset: str = "utf-8", headers=None):
            self.status_code = status_code
            self.headers = dict(headers or {})
            self._body = body
            self.text = body.decode(charset or "utf-8", errors="replace")

        def raise_for_status(self):
            if self.status_code >= 400:
                raise _StdlibRequestException(f"HTTP {self.status_code}")

        def json(self):
            return json.loads(self.text)

    class _StdlibSession:
        def __init__(self):
            self.headers: dict[str, str] = {}
            self._opener = urllib.request.build_opener(
                urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar())
            )

        def request(self, method: str, url: str, params=None, data=None, headers=None, timeout=20):
            if params:
                qs = urllib.parse.urlencode(params)
                url = f"{url}{'&' if '?' in url else '?'}{qs}"
            req_headers = dict(self.headers)
            if headers:
                req_headers.update(headers)
            body = None
            if data is not None:
                body = urllib.parse.urlencode(data).encode("utf-8") if isinstance(data, dict) else data
            req = urllib.request.Request(url, data=body, headers=req_headers, method=method.upper())
            try:
                with self._opener.open(req, timeout=timeout) as resp:
                    charset = resp.headers.get_content_charset() or "utf-8"
                    return _StdlibResponse(resp.status, resp.read(), charset, resp.headers)
            except urllib.error.HTTPError as e:
                charset = e.headers.get_content_charset() if e.headers else "utf-8"
                return _StdlibResponse(e.code, e.read(), charset or "utf-8", e.headers)
            except (urllib.error.URLError, TimeoutError, OSError) as e:
                raise _StdlibRequestException(str(e)) from e

        def close(self):
            pass

    class _RequestsFallback:
        RequestException = _StdlibRequestException
        Session = _StdlibSession

    requests = _RequestsFallback()

from . import db, importer, parsers

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
KYFW = "https://kyfw.12306.cn"
MOBILE = "https://mobile.12306.cn"
TRANSFER_FACILITY_URL = (
    f"{MOBILE}/wxxcx/openplatform-inner/miniprogram/wifiapps/appFrontEnd/v2/"
    "lounge/open-smooth-common/stationEquipment/getStationEquipmentInfoList"
)
MIN_INTERVAL = 1.0    # 初始/默认请求间隔（秒）
MIN_FLOOR = 0.4       # 智能模式最快间隔
MAX_CEIL = 12.0       # 智能模式最慢间隔（触发风控后）


class CrawlError(Exception):
    pass


class CrawlCancelled(CrawlError):
    pass


def _is_maintenance_window() -> bool:
    t = db.cn_now().time()
    return (t.hour == 23 and t.minute >= 30) or t.hour < 5


def _maint_hint() -> str:
    return "（当前处于北京时间 23:30–05:00 12306 夜间维护时段）" if _is_maintenance_window() else ""


class Crawler:
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": UA})
        self._lock = threading.Lock()
        self._req_lock = threading.Lock()
        self._cancel_tls = threading.local()
        # WHY: 请求串行但后续解析可跨线程；元数据按线程保存，避免并发抓取串用状态码/响应头。
        self._http_tls = threading.local()
        self._last = 0.0
        self._left_ticket_url = None
        self._inited = False
        self._interval = MIN_INTERVAL
        self._ok_streak = 0
        self._manual = None
        self._load_rate()

    def set_cancel_event(self, ev: threading.Event | None):
        self._cancel_tls.ev = ev

    def _check_cancel(self, ev: threading.Event | None = None):
        token = ev or getattr(self._cancel_tls, "ev", None)
        if token is not None and token.is_set():
            raise CrawlCancelled("任务已取消")

    def _sleep(self, sec: float, ev: threading.Event | None = None):
        token = ev or getattr(self._cancel_tls, "ev", None)
        if sec <= 0:
            self._check_cancel(token)
            return
        if token is None:
            time.sleep(sec)
            return
        if token.wait(sec):
            raise CrawlCancelled("任务已取消")

    def _load_rate(self):
        try:
            if db.get_setting("rate_mode") == "manual":
                v = db.get_setting("rate_interval")
                if v:
                    self._manual = max(MIN_FLOOR, min(MAX_CEIL, float(v)))
        except Exception:
            self._manual = None

    # ---- 自适应限速 ----
    def status(self) -> dict:
        with self._lock:
            return {
                "mode": "manual" if self._manual is not None else "auto",
                "interval": round(self._interval, 2),
                "manual_interval": round(self._manual, 2) if self._manual is not None else None,
                "ok_streak": self._ok_streak,
                "floor": MIN_FLOOR,
                "ceiling": MAX_CEIL,
            }

    def set_rate(self, mode: str, interval: float | None = None) -> dict:
        with self._lock:
            if mode == "manual":
                val = float(interval if interval is not None else MIN_INTERVAL)
                self._manual = max(MIN_FLOOR, min(MAX_CEIL, val))
            else:
                self._manual = None
            manual = self._manual
        db.set_setting("rate_mode", "manual" if manual is not None else "auto")
        if manual is not None:
            db.set_setting("rate_interval", manual)
        return self.status()

    def _note_ok(self):
        with self._lock:
            self._ok_streak += 1
            if self._ok_streak >= 3:
                self._interval = max(MIN_FLOOR, self._interval * 0.8)
                self._ok_streak = 0

    def _note_throttled(self):
        with self._lock:
            self._ok_streak = 0
            self._interval = min(MAX_CEIL, self._interval * 2.0 + 0.3)

    def _throttle(self, ev: threading.Event | None = None):
        while True:
            self._check_cancel(ev)
            with self._lock:
                target = self._manual if self._manual is not None else self._interval
                wait = target - (time.monotonic() - self._last)
                if wait <= 0:
                    self._last = time.monotonic()
                    return
            self._sleep(min(wait, 0.25), ev)

    def _remember_http(self, method, url, *, params=None, data=None, resp=None):
        self._http_tls.meta = {
            "url": url,
            "method": method,
            "params": params,
            "data": data,
            "http_status": getattr(resp, "status_code", None),
            "response_headers": dict(getattr(resp, "headers", None) or {}),
        }

    def _take_http_meta(self):
        meta = getattr(self._http_tls, "meta", None)
        self._http_tls.meta = None
        return meta

    def _archive_http_error(self, method, url, *, params=None, data=None, error, resp=None):
        meta = self._take_http_meta()
        if meta is None:
            self._remember_http(method, url, params=params, data=data, resp=resp)
            meta = self._take_http_meta()
        # WHY: 非 JSON/HTTP 失败不能走 ingest；仍保存 URL、方法、请求参数和错误正文，
        # 否则风控页、代理错误页与真正空数据无法区分，也无法离线复盘。
        request_params = {
            "url": meta.get("url") or url,
            "method": meta.get("method") or method,
            "params": meta.get("params"),
            "data": meta.get("data"),
        }
        payload = getattr(resp, "text", None) or str(error)
        db.archive_raw("http_error", payload, request_params, "crawl",
                       http_meta=meta, error=str(error))

    def _archive_business_error(self, url: str, payload, error):
        meta = self._take_http_meta() or {}
        request_params = {
            "url": meta.get("url") or url,
            "method": meta.get("method") or "",
            "params": meta.get("params"),
            "data": meta.get("data"),
        }
        db.archive_raw("http_error", json.dumps(payload, ensure_ascii=False), request_params,
                       "crawl", http_meta=meta, error=str(error))

    def _request(self, method: str, url: str, *, params=None, data=None, referer=None,
                 cancel_event: threading.Event | None = None):
        headers = {"Referer": referer} if referer else {}
        last_err = None
        last_resp = None
        self._http_tls.meta = None
        for attempt in range(3):
            self._check_cancel(cancel_event)
            last_resp = None
            self._http_tls.meta = None
            with self._req_lock:
                self._throttle(cancel_event)
                try:
                    resp = self.session.request(method, url, params=params, data=data,
                                                headers=headers, timeout=20)
                    last_resp = resp
                    self._remember_http(method, url, params=params, data=data, resp=resp)
                    if resp.status_code in (403, 429):
                        self._note_throttled()
                        resp.raise_for_status()
                    resp.raise_for_status()
                    self._note_ok()
                    return resp
                except CrawlCancelled:
                    raise
                except requests.RequestException as e:
                    last_err = e
                    if last_resp is None:
                        last_resp = getattr(e, "response", None)
                    self._note_throttled()
            try:
                self._sleep(2 * (attempt + 1), cancel_event)
            except CrawlCancelled:
                if last_err is not None:
                    self._archive_http_error(method, url, params=params, data=data,
                                             error=f"请求失败 {url}: {last_err}", resp=last_resp)
                raise
        reason = f"请求失败 {url}: {last_err}{_maint_hint()}"
        # WHY: 三次重试只留一条最终失败，避免一次业务失败被重复计为三次 HTTP 故障。
        self._archive_http_error(method, url, params=params, data=data,
                                 error=reason, resp=last_resp)
        raise CrawlError(reason)

    def reset_session(self):
        """重置 HTTP 会话与左票初始化状态，用于会话失效自愈或人工排障。"""
        with self._req_lock:
            try:
                self.session.close()
            except Exception:
                pass
            self.session = requests.Session()
            self.session.headers.update({"User-Agent": UA})
            self._left_ticket_url = None
            self._inited = False

    def _json(self, method, url, **kw):
        self._http_tls.meta = None
        resp = self._request(method, url, **kw)
        self._remember_http(method, url, params=kw.get("params"), data=kw.get("data"), resp=resp)
        try:
            return resp.json()
        except ValueError as e:
            # 遇到非 JSON（如登录跳转/维护 HTML）时清除初始化标记，触发上层重初始化
            with self._req_lock:
                self._inited = False
            self._note_throttled()
            reason = f"{url} 返回非 JSON（可能被风控或跳转维护页）{_maint_hint()}"
            self._archive_http_error(method, url, params=kw.get("params"), data=kw.get("data"),
                                     error=reason, resp=resp)
            raise CrawlError(reason) from e

    def ensure_init(self) -> str:
        with self._req_lock:
            if self._inited and self._left_ticket_url:
                return self._left_ticket_url
        resp = self._request("GET", f"{KYFW}/otn/leftTicket/init")
        db.archive_raw("left_ticket_init", resp.text, {"url": f"{KYFW}/otn/leftTicket/init"},
                       "crawl", http_meta=self._take_http_meta())
        m = re.search(r"CLeftTicketUrl\s*=\s*'([^']+)'", resp.text)
        with self._req_lock:
            self._left_ticket_url = m.group(1) if m else "leftTicket/query"
            self._inited = True
            return self._left_ticket_url

    # ---- 车站站名表 ----
    def crawl_stations(self) -> dict:
        resp = self._request("GET", f"{KYFW}/otn/resources/js/framework/station_name.js")
        return importer.ingest(resp.text, "stations", source="crawl",
                               http_meta=self._take_http_meta())

    def crawl_transfer_facilities(self, telecodes: list[str], *, cancel_event=None,
                                  progress_cb=None) -> dict:
        """批量同步官方小程序“中转换乘”设施清单；每批最多 100 站。"""
        tcs = list(dict.fromkeys(str(tc).strip().upper() for tc in telecodes if str(tc).strip()))
        result = {"requested": len(tcs), "listed": 0, "not_listed": 0, "unknown": 0,
                  "requests": 0, "raw_ids": [], "errors": []}
        if not tcs:
            return result
        done = 0
        for start in range(0, len(tcs), 100):
            self._check_cancel(cancel_event)
            chunk = tcs[start:start + 100]
            params = {"stationTelecode": ",".join(chunk), "reqType": "json"}
            try:
                payload = self._json(
                    "GET", TRANSFER_FACILITY_URL, params=params,
                    referer=f"{MOBILE}/wxxcx/",
                    cancel_event=cancel_event,
                )
                content = payload.get("content") if isinstance(payload, dict) else None
                data = content.get("data") if isinstance(content, dict) else None
                facility = next(
                    (x for x in data if isinstance(x, dict) and
                     (x.get("code") == 4 or x.get("title") == "中转换乘")),
                    None,
                ) if isinstance(data, list) else None
                if payload.get("status") != 0 or facility is None:
                    reason = f"车站设施返回异常: {str(payload)[:200]}{_maint_hint()}"
                    self._archive_business_error(TRANSFER_FACILITY_URL, payload, reason)
                    raise CrawlError(reason)
                listed = {
                    str(s.get("stationTelecode") or "").strip().upper()
                    for s in facility.get("stationList") or []
                    if isinstance(s, dict) and s.get("stationTelecode")
                }
                records = [
                    {"telecode": tc, "status": "listed" if tc in listed else "not_listed"}
                    for tc in chunk
                ]
                raw_text = json.dumps(payload, ensure_ascii=False)
                raw_id = db.archive_raw("station_facilities", raw_text, params, "crawl",
                                        http_meta=self._take_http_meta())
                db.update_transfer_facilities(records, source="official")
                result["requests"] += 1
                result["raw_ids"].append(raw_id)
                result["listed"] += sum(1 for r in records if r["status"] == "listed")
                result["not_listed"] += sum(1 for r in records if r["status"] == "not_listed")
            except CrawlCancelled:
                raise
            except (CrawlError, ValueError, KeyError, TypeError) as e:
                result["unknown"] += len(chunk)
                result["errors"].append(f"设施批次 {start // 100 + 1} 失败：{e}")
            done += len(chunk)
            if progress_cb:
                progress_cb(done, len(tcs), f"换乘设施清单 {done}/{len(tcs)}")
        return result

    # ---- 车站经由的所有车次（车站大屏，含到发时刻/跨天数/开行日期） ----
    def crawl_station_trains(self, telecode: str, date: str) -> dict:
        payload = self._json(
            "POST", f"{MOBILE}/wxxcx/wechat/bigScreen/queryTrainByStation",
            data={"train_start_date": date.replace("-", ""), "train_station_code": telecode})
        if not isinstance(payload.get("data"), list):
            # WHY: 空大屏会删除该站当日车次并标记停运，只有 parsers 判定的“权威空结果”
            # 才允许继续入库；限流/维护/超时等临时失败必须留档并报错，保留旧数据。
            if not parsers.station_screen_empty_is_authoritative(payload):
                self._note_throttled()
                reason = f"车站大屏返回异常: {str(payload)[:200]}{_maint_hint()}"
                self._archive_business_error(f"{MOBILE}/wxxcx/wechat/bigScreen/queryTrainByStation",
                                             payload, reason)
                raise CrawlError(reason)
        return importer.ingest(json.dumps(payload, ensure_ascii=False), "station_screen",
                               ctx={"station": telecode, "date": date}, source="crawl",
                               http_meta=self._take_http_meta())

    # ---- 车次时刻表（全部经停站） ----
    def crawl_timetable(self, train_no: str, date: str,
                        from_telecode: str, to_telecode: str) -> dict:
        tt_url = f"{KYFW}/otn/czxx/queryByTrainNo"
        payload = self._json(
            "GET", tt_url,
            params={"train_no": train_no, "from_station_telecode": from_telecode,
                    "to_station_telecode": to_telecode, "depart_date": date},
            referer=f"{KYFW}/otn/leftTicket/init")
        ctx = {"train_no": train_no, "date": date}
        try:
            return importer.ingest(json.dumps(payload, ensure_ascii=False),
                                   "train_stops", ctx=ctx, source="crawl",
                                   http_meta=self._take_http_meta())
        except ValueError as e:
            # 网页接口失败时退回小程序停站接口；原响应仍留档，避免失败原因丢失。
            self._archive_business_error(tt_url, payload, e)
            stop_url = f"{MOBILE}/wxxcx/wechat/ticketInfo/getStopStation"
            payload = self._json(
                "POST", stop_url,
                data={"train_no": train_no, "train_date": date.replace("-", ""),
                      "f_station_telcode": from_telecode})
            try:
                return importer.ingest(json.dumps(payload, ensure_ascii=False),
                                       "train_stops", ctx=ctx, source="crawl",
                                       http_meta=self._take_http_meta())
            except ValueError as stop_err:
                self._archive_business_error(stop_url, payload, stop_err)
                raise

    # ---- 站间余票（含车次/时刻/席别余票） ----
    def crawl_tickets(self, from_telecode: str, to_telecode: str, date: str) -> dict:
        params = {"leftTicketDTO.train_date": date,
                  "leftTicketDTO.from_station": from_telecode,
                  "leftTicketDTO.to_station": to_telecode,
                  "purpose_codes": "ADULT"}
        for retry in range(2):
            lt_url = self.ensure_init()
            try:
                payload = self._json("GET", f"{KYFW}/otn/{lt_url}",
                                     params=params, referer=f"{KYFW}/otn/leftTicket/init")
                if payload.get("status") is False and payload.get("c_url"):
                    with self._req_lock:
                        self._left_ticket_url = payload["c_url"]
                        lt_url = self._left_ticket_url
                    payload = self._json("GET", f"{KYFW}/otn/{lt_url}",
                                         params=params, referer=f"{KYFW}/otn/leftTicket/init")
                break
            except CrawlCancelled:
                raise
            except CrawlError:
                with self._req_lock:
                    need_reinit = not self._inited
                if retry == 0 and need_reinit:
                    continue
                raise
        if not isinstance((payload.get("data") or {}).get("result"), list):
            msgs = str(payload.get("messages") or "")
            if not any(k in msgs for k in ("预售", "日期", "暂无", "不存在", "没有")):
                self._note_throttled()
            reason = f"余票查询返回异常: {str(payload)[:200]}{_maint_hint()}"
            self._archive_business_error(f"{KYFW}/otn/{lt_url}", payload, reason)
            raise CrawlError(reason)
        return importer.ingest(json.dumps(payload, ensure_ascii=False), "left_ticket",
                               ctx={"from": from_telecode, "to": to_telecode, "date": date},
                               source="crawl", http_meta=self._take_http_meta())

    # ---- 票价 ----
    def crawl_price(self, train_no: str, from_station_no: str, to_station_no: str,
                    seat_types: str, date: str) -> dict:
        for retry in range(2):
            self.ensure_init()
            try:
                payload = self._json(
                    "GET", f"{KYFW}/otn/leftTicket/queryTicketPrice",
                    params={"train_no": train_no, "from_station_no": from_station_no,
                            "to_station_no": to_station_no, "seat_types": seat_types,
                            "train_date": date},
                    referer=f"{KYFW}/otn/leftTicket/init")
                break
            except CrawlCancelled:
                raise
            except CrawlError:
                with self._req_lock:
                    need_reinit = not self._inited
                if retry == 0 and need_reinit:
                    continue
                raise
        if not isinstance(payload.get("data"), dict) or "train_no" not in payload["data"]:
            msgs = str(payload.get("messages") or "")
            if not any(k in msgs for k in ("暂无", "不存在", "预售")):
                self._note_throttled()
            reason = f"票价查询返回异常: {str(payload)[:200]}{_maint_hint()}"
            self._archive_business_error(f"{KYFW}/otn/leftTicket/queryTicketPrice", payload, reason)
            raise CrawlError(reason)
        return importer.ingest(json.dumps(payload, ensure_ascii=False), "price",
                               ctx={"train_no": train_no, "date": date,
                                    "from_station_no": from_station_no,
                                    "to_station_no": to_station_no},
                               source="crawl", http_meta=self._take_http_meta())


crawler = Crawler()


def station_timetable_context(train_no: str) -> dict | None:
    """从已入库数据中找车次的始发/终到电报码，供时刻表查询使用。"""
    r = db.rows("""SELECT start_station_telecode a, end_station_telecode b, start_train_date d
                   FROM station_trains WHERE train_no=? AND start_station_telecode IS NOT NULL
                   ORDER BY station_train_date DESC LIMIT 1""", (train_no,))
    if r:
        return {"from": r[0]["a"], "to": r[0]["b"], "date": r[0]["d"]}
    r = db.rows("""SELECT from_telecode a, to_telecode b, train_date d FROM tickets
                   WHERE train_no=? ORDER BY train_date DESC LIMIT 1""", (train_no,))
    if r:
        return {"from": r[0]["a"], "to": r[0]["b"], "date": r[0]["d"]}
    return None
