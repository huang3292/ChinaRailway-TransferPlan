"""导入模块：原始 12306 API 返回 -> 留档 + 解析入库。爬虫与手动导入共用。"""
import json

from . import db, parsers

API_TYPES = ("stations", "left_ticket", "price", "train_stops", "station_screen")

# 车站大屏以“站 + 查询日”为快照单位整体替换：
# WHY: 跨零点车次的 station_train_date 是前一开行日，只按 station_train_date 删除会漏掉这些行，
# 使其在“该站该日已确认无车”之后仍残留；而按 query_date 删除又必须兼容旧库 query_date 为空的记录。
_SCREEN_DELETE_SQL = (
    """DELETE FROM station_trains
       WHERE station_telecode=?
         AND (query_date=? OR (COALESCE(query_date,'')='' AND station_train_date=?))"""
)


def ingest(text: str, api_type: str | None = None, ctx: dict | None = None,
           source: str = "import", http_meta: dict | None = None) -> dict:
    ctx = {k: v for k, v in (ctx or {}).items() if v}
    api_type = api_type or parsers.detect_type(text)
    if api_type not in API_TYPES:
        raise ValueError(f"未知类型 {api_type}，可选：{API_TYPES}")

    extra_prices = []
    if api_type == "stations":
        records = parsers.parse_stations(text)
    else:
        payload = json.loads(text)
        if api_type == "left_ticket":
            records = parsers.parse_left_ticket(payload, ctx)
            extra_prices = parsers.parse_left_ticket_prices(payload, ctx)
        elif api_type == "price":
            records = parsers.parse_price(payload, ctx)
        elif api_type == "train_stops":
            records = parsers.parse_train_stops(payload, ctx, db.station_lookup())
        else:
            records = parsers.parse_station_screen(payload, ctx)

    # 单事务 + 写锁完成原始留档与结构化批量入库，将每次抓取的磁盘提交同步从 2~3 次降为 1 次
    # WHY: 若当日大屏已停运清空(valid empty list)，必须清理旧记录，否则过时停运车次会永久残留在 station_trains 中。
    with db._write_lock, db.tx() as conn:
        http_status, response_headers = db._raw_http_fields(http_meta)
        fetched_at = db.cn_now().isoformat(timespec="seconds")
        cur = conn.execute(
            """INSERT INTO raw_payloads(api_type,params,source,fetched_at,payload,
                   http_status,response_headers,error) VALUES(?,?,?,?,?,?,?,?)""",
            (api_type, json.dumps(ctx, ensure_ascii=False), source,
             fetched_at, text, http_status, response_headers, None),
        )
        raw_id = cur.lastrowid
        st_tc = d_str = ""
        if api_type == "station_screen":
            st_tc = str(ctx.get("station") or "").strip().upper()
            d_str = str(ctx.get("date") or "").strip()
            if len(d_str) == 8 and d_str.isdigit():
                d_str = f"{d_str[:4]}-{d_str[4:6]}-{d_str[6:]}"
            if st_tc and d_str:
                # WHY: 空大屏是权威“该站该日无车”结果，必须单独留痕，避免旧时刻表继续平移出鬼车。
                conn.execute(
                    """INSERT INTO station_screen_coverage
                         (station_telecode,service_date,status,fetched_at,raw_id)
                       VALUES(?,?,?,?,?)
                       ON CONFLICT(station_telecode,service_date) DO UPDATE SET
                         status=excluded.status,fetched_at=excluded.fetched_at,raw_id=excluded.raw_id""",
                    (st_tc, d_str, "ok" if records else "empty", fetched_at, raw_id),
                )
        if api_type == "station_screen" and not records:
            if st_tc and d_str:
                conn.execute(_SCREEN_DELETE_SQL, (st_tc, d_str, d_str))
        count = _save_with_conn(conn, api_type, records, raw_id)
        if extra_prices:
            _save_with_conn(conn, "price", extra_prices, raw_id)
    return {"api_type": api_type, "parsed": len(records), "saved": count, "raw_id": raw_id}


def _save_with_conn(conn, api_type: str, records: list[dict], raw_id: int) -> int:
    if not records:
        return 0
    if api_type == "stations":
        conn.executemany(
            """INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(:telecode,:name,:pinyin,:short,:city)
               ON CONFLICT(telecode) DO UPDATE SET name=:name,pinyin=:pinyin,short=:short,city=:city""",
            records)
    elif api_type == "left_ticket":
        rows_data = [
            dict(
                r,
                seats=json.dumps(r["seats"], ensure_ascii=False),
                exchange_train_flag=r.get("exchange_train_flag") or "",
                dw_flag=r.get("dw_flag") or "",
                train_flag=r.get("train_flag") or "",
                raw_id=raw_id,
            )
            for r in records
        ]
        conn.executemany(
            """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                 from_station_no,to_station_no,start_time,arrive_time,duration,can_web_buy,seat_types,seats,
                 exchange_train_flag,dw_flag,train_flag,raw_id)
               VALUES(:train_no,:station_train_code,:train_date,:from_telecode,:to_telecode,
                 :from_station_no,:to_station_no,:start_time,:arrive_time,:duration,:can_web_buy,:seat_types,:seats,
                 :exchange_train_flag,:dw_flag,:train_flag,:raw_id)
               ON CONFLICT(train_no,train_date,from_telecode,to_telecode) DO UPDATE SET
                 station_train_code=:station_train_code,from_station_no=:from_station_no,
                 to_station_no=:to_station_no,start_time=:start_time,arrive_time=:arrive_time,
                 duration=:duration,can_web_buy=:can_web_buy,seat_types=:seat_types,seats=:seats,
                 exchange_train_flag=:exchange_train_flag,dw_flag=:dw_flag,train_flag=:train_flag,raw_id=:raw_id""",
            rows_data)
    elif api_type == "price":
        # 唯一键列不允许 NULL，否则 SQLite 视为互不相同导致重复；非空站序统一 zfill(2) 对齐票价表口径
        def _norm_sno(v):
            s = str(v).strip() if v is not None else ""
            return s.zfill(2) if s else ""
        rows_data = [
            dict(r, train_date=r["train_date"] or "",
                 from_station_no=_norm_sno(r.get("from_station_no")),
                 to_station_no=_norm_sno(r.get("to_station_no")),
                 raw_id=raw_id)
            for r in records
        ]
        conn.executemany(
            """INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,to_station_no,
                 seat_type,seat_name,price,raw_id)
               VALUES(:train_no,:station_train_code,:train_date,:from_station_no,:to_station_no,
                 :seat_type,:seat_name,:price,:raw_id)
               ON CONFLICT(train_no,train_date,from_station_no,to_station_no,seat_type) DO UPDATE SET
                 station_train_code=:station_train_code,seat_name=:seat_name,price=:price,raw_id=:raw_id""",
            rows_data)
    elif api_type == "train_stops":
        # 整份时刻表以最后一次爬取为准：先清掉该车次该日期的旧停站
        del_keys = list({(r["train_no"], r["train_date"] or "") for r in records})
        conn.executemany("DELETE FROM train_stops WHERE train_no=? AND train_date=?", del_keys)
        rows_data = [dict(r, train_date=r["train_date"] or "", raw_id=raw_id) for r in records]
        conn.executemany(
            """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,
                 telecode,arrive_time,start_time,stopover_time,enabled,raw_id)
               VALUES(:train_no,:station_train_code,:train_date,:station_no,:station_name,
                 :telecode,:arrive_time,:start_time,:stopover_time,:enabled,:raw_id)
               ON CONFLICT(train_no,train_date,station_no) DO UPDATE SET
                 station_train_code=:station_train_code,station_name=:station_name,telecode=:telecode,
                 arrive_time=:arrive_time,start_time=:start_time,stopover_time=:stopover_time,
                 enabled=:enabled,raw_id=:raw_id""",
            rows_data)
    else:  # station_screen
        # 该站该日期的经由车次以最后一次爬取为准：按“查询日”整体替换快照，
        # 否则已从大屏消失的车次（尤其跨零点、station_train_date 为前一日的）会永久残留。
        days = {
            (r["station_telecode"], r.get("query_date") or r["station_train_date"] or "")
            for r in records
        }
        conn.executemany(_SCREEN_DELETE_SQL, [(tc, d, d) for tc, d in days if d])
        rows_data = [dict(r, train_flag=r.get("train_flag") or "", raw_id=raw_id) for r in records]
        conn.executemany(
            """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                 station_train_date,start_train_date,station_no,arrive_time,start_time,stopover_time,
                 arrive_day_diff,start_day_diff,start_station_name,start_station_telecode,
                 end_station_name,end_station_telecode,train_class_name,seat_types,running_fig,train_style,jiaolu_train_style,
                 train_flag,start_start_time,end_arrive_time,running_time,distance,raw_id)
               VALUES(:station_telecode,:station_name,:query_date,:station_train_code,:train_no,
                 :station_train_date,:start_train_date,:station_no,:arrive_time,:start_time,:stopover_time,
                 :arrive_day_diff,:start_day_diff,:start_station_name,:start_station_telecode,
                 :end_station_name,:end_station_telecode,:train_class_name,:seat_types,:running_fig,:train_style,:jiaolu_train_style,
                 :train_flag,:start_start_time,:end_arrive_time,:running_time,:distance,:raw_id)
               ON CONFLICT(station_telecode,station_train_code,station_train_date) DO UPDATE SET
                 station_name=:station_name,query_date=:query_date,
                 train_no=:train_no,start_train_date=:start_train_date,station_no=:station_no,
                 arrive_time=:arrive_time,start_time=:start_time,stopover_time=:stopover_time,
                 arrive_day_diff=:arrive_day_diff,start_day_diff=:start_day_diff,
                 start_station_name=:start_station_name,start_station_telecode=:start_station_telecode,
                 end_station_name=:end_station_name,end_station_telecode=:end_station_telecode,
                 train_class_name=:train_class_name,seat_types=:seat_types,running_fig=:running_fig,
                 train_style=:train_style,jiaolu_train_style=:jiaolu_train_style,train_flag=:train_flag,
                 start_start_time=:start_start_time,end_arrive_time=:end_arrive_time,
                 running_time=:running_time,distance=:distance,raw_id=:raw_id""",
            rows_data)
    return len(records)


def _save(api_type: str, records: list[dict], raw_id: int, conn=None) -> int:
    if not records:
        return 0
    if conn is not None:
        return _save_with_conn(conn, api_type, records, raw_id)
    with db.tx() as c:
        return _save_with_conn(c, api_type, records, raw_id)
