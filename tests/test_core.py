import gc
import json
import re
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
SAMPLES = ROOT / "samples"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import crawler, db, fare, importer, parsers, transfer


class TempDBTestCase(unittest.TestCase):
    def setUp(self):
        # WHY: Windows 上 SQLite 连接由 GC 延迟关闭，HTTP 用例的请求/任务线程可能在本用例结束后
        # 仍短暂持有 .db 文件；ignore_cleanup_errors 让清理失败不把已通过的断言变成 tearDown 错误。
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self._orig_db_path = db.DB_PATH
        db.close_conn()
        db.DB_PATH = Path(self._tmp.name) / "test.db"
        db.init_db()
        # WHY: 爬虫是模块级单例，风控冷却与自适应间隔会跨用例残留；不清零会让后续用例
        # 无谓等待数十秒（不是产品缺陷，但会把测试拖慢数倍）。
        crawler.crawler._interval = crawler.MIN_INTERVAL
        crawler.crawler._cooldown_until = 0.0
        crawler.crawler._hit_streak = 0
        crawler.crawler._ok_streak = 0
        crawler.crawler._manual = None

    def tearDown(self):
        # WHY: 后台任务/HTTP 线程使用线程局部 SQLite 连接；必须等线程退出后再删临时库，
        # 否则 Windows 会因连接仍占用而抛 WinError 32。
        for thread in threading.enumerate():
            if thread.name.startswith("job-"):
                thread.join(timeout=5)
        db.close_conn()
        db.DB_PATH = self._orig_db_path
        last_error = None
        for _ in range(20):
            try:
                self._tmp.cleanup()
                return
            except PermissionError as exc:
                last_error = exc
                gc.collect()
                time.sleep(0.05)
        raise last_error


class TestParsersAndSamples(TempDBTestCase):
    def test_station_name_and_city_proper_hubs(self):
        text = (SAMPLES / "station_name.js").read_text(encoding="utf-8")
        res = importer.ingest(text, "stations", source="test")
        self.assertGreater(res["saved"], 1000)

        bj = {s["name"] for s in db.city_stations("北京")}
        for expected in ("北京", "北京南", "北京西", "北京朝阳", "清河"):
            self.assertIn(expected, bj)

        sh = {s["name"] for s in db.city_stations("上海")}
        for expected in ("上海", "上海虹桥", "上海南", "上海松江", "练塘"):
            self.assertIn(expected, sh)

        wh = {s["name"] for s in db.city_stations("武汉")}
        for expected in ("武汉", "汉口", "武昌"):
            self.assertIn(expected, wh)

    def test_left_ticket_embedded_prices_and_new_seats(self):
        lt_text = (SAMPLES / "leftTicket_BJP_SHH.json").read_text(encoding="utf-8")
        res = importer.ingest(lt_text, "left_ticket", ctx={"date": "2026-11-20"}, source="test")
        self.assertEqual(res["api_type"], "left_ticket")
        self.assertGreater(res["saved"], 10)

        # G531 实票价核对 (vs queryTicketPrice_G531.json: swz=1744, zy=836, ze=498, wz=498)
        g531_prices = {
            r["seat_type"]: r["price"]
            for r in db.rows(
                "SELECT seat_type, price FROM prices WHERE train_no='240000G53106' AND train_date='2026-11-20'"
            )
        }
        self.assertEqual(g531_prices["swz"], 1744.0)
        self.assertEqual(g531_prices["zy"], 836.0)
        self.assertEqual(g531_prices["ze"], 498.0)
        self.assertEqual(g531_prices["wz"], 498.0)

        # G547 优选一等 (field[20] & yp_info_new 'D' on non-D train -> yxyz)
        g547_tk = db.rows("SELECT seats FROM tickets WHERE train_no='240000G54700'")[0]
        g547_seats = json.loads(g547_tk["seats"])
        self.assertEqual(g547_seats.get("yxyz"), "19")
        g547_prices = {
            r["seat_type"]: r["price"]
            for r in db.rows("SELECT seat_type, price FROM prices WHERE train_no='240000G54700'")
        }
        self.assertEqual(g547_prices.get("yxyz"), 1277.0)

        # D17 CR200J 一等卧/二等卧 (I -> ydw, J -> edw; 余票复用 rw/yw)
        d17_prices = {
            r["seat_type"]: r["price"]
            for r in db.rows("SELECT seat_type, price FROM prices WHERE train_no='2400000D170O'")
        }
        self.assertEqual(d17_prices.get("ydw"), 697.0)
        self.assertEqual(d17_prices.get("edw"), 516.0)

    def test_running_fig_allows(self):
        self.assertTrue(parsers.running_fig_allows("20260126#1#1#20261124", "2026-11-20"))
        self.assertFalse(parsers.running_fig_allows("20260126#1#1#20261124", "2026-11-25"))
        self.assertFalse(parsers.running_fig_allows("20260126#1#1#20261124", "2026-01-25"))
        weekly = "20260126#113#7#20501231"  # 周一、五、六、日
        self.assertTrue(parsers.running_fig_allows(weekly, "2026-01-26"))
        self.assertTrue(parsers.running_fig_allows(weekly, "2026-01-30"))
        self.assertTrue(parsers.running_fig_allows(weekly, "2026-01-31"))
        self.assertTrue(parsers.running_fig_allows(weekly, "2026-02-01"))
        self.assertFalse(parsers.running_fig_allows(weekly, "2026-01-27"))
        self.assertTrue(parsers.running_fig_allows("20260126#1#2#20261124", "2026-11-20"))
        self.assertFalse(parsers.running_fig_allows("20260126#1#2#20261124", "2026-11-21"))
        self.assertIsNone(parsers.running_fig_allows("20260126#1#0#20261124", "2026-11-20"))
        self.assertIsNone(parsers.running_fig_allows(None, "2026-11-20"))
        self.assertIsNone(parsers.running_fig_allows("bad-fig", "2026-11-20"))

    def test_query_by_train_no_and_screen_samples(self):
        st_text = (SAMPLES / "station_name.js").read_text(encoding="utf-8")
        importer.ingest(st_text, "stations", source="test")
        tt_text = (SAMPLES / "queryByTrainNo_G531.json").read_text(encoding="utf-8")
        res = importer.ingest(tt_text, "train_stops", ctx={"train_no": "240000G53106", "date": "2026-11-20"}, source="test")
        self.assertEqual(res["saved"], 13)
        scr_text = (SAMPLES / "queryTrainByStation_BJP.json").read_text(encoding="utf-8")
        res2 = importer.ingest(scr_text, "station_screen", ctx={"station": "BJP", "date": "2026-11-20"}, source="test")
        self.assertGreater(res2["saved"], 20)


class TestTransferFixes(TempDBTestCase):
    def _seed_stations(self, items):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode, name, pinyin, short, city) VALUES(?,?,?,?,?)",
                items,
            )

    def test_price_map_date_isolation_and_fallback(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,to_station_no,seat_type,seat_name,price) VALUES(?,?,?,?,?,?,?,?)",
                [
                    ("T1", "G1", "2026-11-19", "01", "05", "ze", "二等座", 100.0),
                    ("T1", "G1", "2026-11-20", "01", "05", "ze", "二等座", 120.0),
                    ("T2", "G2", "2026-11-18", "01", "03", "ze", "二等座", 80.0),
                    ("T2", "G2", "2026-11-19", "01", "03", "ze", "二等座", 95.0),
                ],
            )
        pm = transfer._price_map("2026-11-20")
        self.assertEqual(len(pm[("T1", "01", "05")]["items"]), 1)
        self.assertEqual(pm[("T1", "01", "05")]["items"][0]["price"], 120.0)
        self.assertEqual(pm[("T1", "01", "05")]["items"][0]["seat_type"], "ze")
        self.assertFalse(pm[("T1", "01", "05")]["stale"])

        # 无当日价时只取最新单日快照，不把 18/19 号堆叠在一起
        self.assertEqual(len(pm[("T2", "01", "03")]["items"]), 1)
        self.assertEqual(pm[("T2", "01", "03")]["items"][0]["price"], 95.0)
        self.assertEqual(pm[("T2", "01", "03")]["date"], "2026-11-19")
        self.assertTrue(pm[("T2", "01", "03")]["stale"])

    def test_screen_loopback_and_running_fig_rejection(self):
        self._seed_stations([
            ("AAA", "甲站", "jiazhan", "jz", "甲市"),
            ("BBB", "乙站", "yizhan", "yz", "乙市"),
            ("CCC", "丙站", "bingzhan", "bz", "丙市"),
        ])
        with db.tx() as conn:
            # 车次1：甲站(01) -> 乙站(02) 2026-11-19（将被平移到 11-20，running_fig 允许到 11-30）
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode,running_fig,start_start_time,end_arrive_time,running_time)
                   VALUES('AAA','甲站','2026-11-19','G10','TN10','2026-11-19','2026-11-19',1,'08:00','08:00',
                     '甲站','AAA','乙站','BBB','20261101#1#1#20261130','08:00','09:00','1小时0分')"""
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode,running_fig,start_start_time,end_arrive_time,running_time)
                   VALUES('BBB','乙站','2026-11-20','G10','TN10','2026-11-20','2026-11-20',2,'09:00','09:00',
                     '甲站','AAA','乙站','BBB','20261101#1#1#20261130','08:00','09:00','1小时0分')"""
            )
            # 车次2：从乙站(01) 经过甲站(02) 到丙站(03) -> 第二程经过出发站甲站，应被折返剔除
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode,running_fig,start_start_time,end_arrive_time,running_time)
                   VALUES('BBB','乙站','2026-11-20','G20','TN20','2026-11-20','2026-11-20',1,'10:00','10:00',
                     '乙站','BBB','丙站','CCC','20261101#1#1#20261130','10:00','12:00','2小时0分')"""
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode,running_fig,start_start_time,end_arrive_time,running_time)
                   VALUES('AAA','甲站','2026-11-20','G20','TN20','2026-11-20','2026-11-20',2,'10:50','10:55',
                     '乙站','BBB','丙站','CCC','20261101#1#1#20261130','10:00','12:00','2小时0分')"""
            )
            # 车次3：已超出 running_fig 有效期的车次 (止于 2026-11-19)，查询 2026-11-20 不应平移命中
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode,running_fig,start_start_time,end_arrive_time,running_time)
                   VALUES('AAA','甲站','2026-11-19','G30','TN30','2026-11-19','2026-11-19',1,'08:30','08:30',
                     '甲站','AAA','丙站','CCC','20261101#1#1#20261119','08:30','11:30','3小时0分')"""
            )
            # 车次4：源日期 11/19 在周四开行，但查询日 11/20 不在该周周期内，不能按每日开行平移。
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode,running_fig,start_start_time,end_arrive_time,running_time)
                   VALUES('AAA','甲站','2026-11-19','G40','TN40','2026-11-19','2026-11-19',1,'09:00','09:00',
                     '甲站','AAA','丙站','CCC','20261105#1#7#20261130','09:00','12:00','3小时0分')"""
            )

        res = transfer.search("甲站", "丙站", "2026-11-20", expand_city=False)
        direct_nos = [p["legs"][0]["train_no"] for p in res["direct"]]
        self.assertEqual(set(direct_nos), {"TN20", "TN30", "TN40"})
        self.assertEqual(direct_nos[0], "TN20")
        by_no = {p["legs"][0]["train_no"]: p["legs"][0] for p in res["direct"]}
        self.assertEqual(by_no["TN30"]["service_check"], "not_running")
        self.assertEqual(by_no["TN40"]["service_check"], "not_running")
        self.assertNotEqual(by_no["TN20"]["service_check"], "not_running")
        # TN20 从甲站出发后续到丙站可直达，但 TN10(甲->乙)+TN20(乙->甲->丙) 的换乘经过甲站，必须被折返过滤剔除
        self.assertEqual(len(res["transfers"]), 0)

    def test_seat_status_classifier_is_evidence_first(self):
        self.assertEqual(transfer.classify_seat_status({"ze": "有"}, "Y", "ze")["status"], "available")
        self.assertEqual(transfer.classify_seat_status({"ze": "候补"}, "Y", "ze")["status"], "waitlist")
        self.assertEqual(transfer.classify_seat_status({"ze": "无"}, "N", "ze")["status"], "not_waitlist")
        self.assertEqual(transfer.classify_seat_status({"ze": "无"}, "Y", "ze")["status"], "unknown")
        self.assertEqual(transfer.classify_seat_status({"ze": "无"}, "Y", "ze", "loose")["status"], "waitlist")
        self.assertEqual(transfer.classify_seat_status({"ze": "无"}, "N", "ze", "strict")["status"], "unknown")
        self.assertEqual(transfer.classify_seat_status({"edw": "有"}, "Y", "yw")["status"], "available")
        self.assertEqual(transfer.classify_seat_status({"rw": "无", "ydw": "有"}, "Y", "rw")["status"], "available")

    def test_dominance_never_hides_normal_plan_for_not_running(self):
        self.assertFalse(transfer._dominates(
            2, 0, 100, (), 0, 30, 100, 1,
            2, 0, 120, (), 0, 30, 100, 1,
            k_not_running=True, p_not_running=False,
        ))

    def test_dominance_respects_used_trains(self):
        # BUG-1: k 用过 T1、p 用过 T2，k 虽更早到达但 p 才是后续唯一能接 T1 的分支，
        # 已用车次集合不满足 k⊆p 时不得支配，否则漏解。
        k_used = frozenset(("T1",))
        p_used = frozenset(("T2",))
        self.assertFalse(transfer._dominates(
            1, 0, 100, (), 0, 999999, 100.0, 2,
            1, 0, 110, (), 0, 999999, 100.0, 2,
            k_used_trains=k_used, p_used_trains=p_used,
        ))
        # k 的已用车次是 p 的子集时才允许支配
        self.assertTrue(transfer._dominates(
            1, 0, 100, (), 0, 999999, 100.0, 2,
            1, 0, 110, (), 0, 999999, 100.0, 2,
            k_used_trains=frozenset(("T1",)),
            p_used_trains=frozenset(("T1", "T2")),
        ))
        # 车次码维度同样必须满足子集
        self.assertFalse(transfer._dominates(
            1, 0, 100, (), 0, 999999, 100.0, 2,
            1, 0, 110, (), 0, 999999, 100.0, 2,
            k_used_codes=frozenset(("G1",)), p_used_codes=frozenset(("G2",)),
        ))

    def test_dominance_cost_unknown_does_not_beat_known(self):
        # BUG-2: k 价格未知、p 价格已知时不得判支配，否则误删已知低价方案。
        self.assertFalse(transfer._dominates(
            1, 0, 100, (), 0, 999999, None, 0,
            1, 0, 110, (), 0, 999999, 30.0, 2,
        ))
        # 双方都未知时仍可按车型分级保守比较
        self.assertTrue(transfer._dominates(
            1, 0, 100, (), 0, 999999, None, 0,
            1, 0, 110, (), 0, 999999, None, 2,
        ))

    def test_timetable_running_fig_uses_actual_service_date(self):
        from datetime import date, datetime

        stops = [
            {"station_no": 1, "station_name": "甲站", "telecode": "AAA", "enabled": 1,
             "arr": 22 * 60, "dep": 22 * 60, "key": "AAA"},
            {"station_no": 2, "station_name": "乙站", "telecode": "BBB", "enabled": 1,
             "arr": 30 * 60, "dep": 30 * 60, "key": "BBB"},
            {"station_no": 3, "station_name": "丙站", "telecode": "CCC", "enabled": 1,
             "arr": 33 * 60, "dep": 33 * 60, "key": "CCC"},
        ]
        train = transfer.Train("TN50", "G50", "2026-11-19", stops)
        cities = (
            {"AAA": "甲市", "BBB": "乙市", "CCC": "丙市"},
            {"甲市": {"AAA"}, "乙市": {"BBB"}, "丙市": {"CCC"}},
            {"AAA": "甲站", "BBB": "乙站", "CCC": "丙站"},
        )
        base = datetime(2026, 11, 20)
        # 乙站 11/20 06:00 上车，实际始发日是 11/19；周四运行图有效，不能误用查询日 11/20 判停运。
        direct, _ = transfer._search_timetable(
            [train], {"BBB"}, {"CCC"}, base, 5, 600, {}, {}, {}, {}, cities,
            need_transfers=False, fig_by_no={"TN50": {"20261105#1#7#20261130"}},
        )
        self.assertEqual([p["legs"][0]["train_no"] for p in direct], ["TN50"])
        direct, _ = transfer._search_timetable(
            [train], {"BBB"}, {"CCC"}, base, 5, 600, {}, {}, {}, {}, cities,
            need_transfers=False, fig_by_no={"TN50": {"20261102#1#7#20261130"}},
        )
        self.assertEqual(len(direct), 1)
        self.assertEqual(direct[0]["legs"][0]["service_check"], "not_running")
        # 旧周期仍有效也不能污染已过期的最新周期；按始发日选最近一期运行图。
        direct, _ = transfer._search_timetable(
            [train], {"BBB"}, {"CCC"}, base, 5, 600, {}, {}, {}, {}, cities,
            need_transfers=False,
            fig_by_no={"TN50": {
                date(2026, 10, 1).toordinal(): {"20261001#1#1#20261130"},
                date(2026, 11, 1).toordinal(): {"20261101#1#1#20261118"},
            }},
        )
        self.assertEqual(len(direct), 1)
        self.assertEqual(direct[0]["legs"][0]["service_check"], "not_running")
        direct, _ = transfer._search_timetable(
            [train], {"BBB"}, {"CCC"}, base, 5, 600, {}, {}, {}, {}, cities,
            need_transfers=False,
            fig_by_no={"TN50": {date(2026, 11, 1).toordinal(): {
                "20261001#1#1#20261130", "20261101#1#1#20261118",
            }}},
        )
        self.assertEqual(len(direct), 1)
        self.assertEqual(direct[0]["legs"][0]["service_check"], "not_running")
        direct, _ = transfer._search_timetable(
            [train], {"BBB"}, {"CCC"}, base, 5, 600, {}, {}, {}, {}, cities,
            need_transfers=False,
            fig_by_no={"TN50": {date(2026, 11, 1).toordinal(): {
                "20261101#1#1#20261118", "20261115#1#1#20261130",
            }}},
        )
        self.assertEqual([p["legs"][0]["train_no"] for p in direct], ["TN50"])
        multi_day = transfer.Train("TN51", "G51", "2026-11-18", [
            {"station_no": 1, "station_name": "甲站", "telecode": "AAA", "enabled": 1,
             "arr": 60, "dep": 60, "key": "AAA"},
            {"station_no": 2, "station_name": "乙站", "telecode": "BBB", "enabled": 1,
             "arr": 2940, "dep": 2940, "key": "BBB"},
            {"station_no": 3, "station_name": "丙站", "telecode": "CCC", "enabled": 1,
             "arr": 3000, "dep": 3000, "key": "CCC"},
        ])
        direct, _ = transfer._search_timetable(
            [multi_day], {"BBB"}, {"CCC"}, base, 5, 600, {}, {}, {}, {}, cities,
            need_transfers=False, fig_by_no={"TN51": {date(2026, 11, 18).toordinal(): {"20261118#1#1#20261130"}}},
        )
        self.assertEqual([p["legs"][0]["train_no"] for p in direct], ["TN51"])

    def test_empty_station_screen_blocks_stale_timetable(self):
        self._seed_stations([
            ("AAA", "甲站", "jia", "j", "甲市"),
            ("CCC", "丙站", "bing", "b", "丙市"),
        ])
        with db.tx() as conn:
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,
                     station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                [
                    ("TN60", "G60", "2026-11-19", 1, "甲站", "AAA", "08:00", "08:00", 1),
                    ("TN60", "G60", "2026-11-19", 2, "丙站", "CCC", "10:00", "10:00", 1),
                ],
            )
        importer.ingest(
            '{"data":[]}', "station_screen", ctx={"station": "AAA", "date": "2026-11-20"},
            source="test",
        )
        self.assertEqual(db.rows(
            "SELECT status FROM station_screen_coverage WHERE station_telecode='AAA' AND service_date='2026-11-20'"
        )[0]["status"], "empty")
        res = transfer.search("甲站", "丙站", "2026-11-20", expand_city=False, max_legs=1)
        self.assertIn("TN60", [p["legs"][0]["train_no"] for p in res["direct"]])
        self.assertEqual(res["direct"][0]["legs"][0]["service_check"], "not_running")
        with db.tx() as conn:
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                     from_station_no,to_station_no,seats,can_web_buy)
                   VALUES('TN60','G60','2026-11-20','AAA','CCC','01','02','{"yz":"有"}','Y')"""
            )
        res = transfer.search("甲站", "丙站", "2026-11-20", expand_city=False, max_legs=1)
        self.assertEqual(res["direct"][0]["legs"][0]["service_check"], "ticket")
        with db.tx() as conn:
            conn.execute("DELETE FROM tickets WHERE train_no='TN60'")
            conn.execute("DELETE FROM station_screen_coverage WHERE station_telecode='AAA' AND service_date='2026-11-20'")
        res = transfer.search("甲站", "丙站", "2026-11-20", expand_city=False, max_legs=1)
        self.assertIn("TN60", [p["legs"][0]["train_no"] for p in res["direct"]])
        self.assertEqual(res["direct"][0]["legs"][0]["service_check"], "unknown")
        with db.tx() as conn:
            conn.execute(
                "INSERT INTO station_screen_coverage(station_telecode,service_date,status,fetched_at) VALUES('AAA','2026-11-20','empty','2026-11-20T00:00:00')"
            )
        db.clear_cache()
        self.assertEqual(db.rows("SELECT COUNT(*) n FROM station_screen_coverage")[0]["n"], 0)

    def test_empty_screen_blocks_bridged_screen_candidate(self):
        self._seed_stations([
            ("AAA", "甲站", "jia", "j", "甲市"),
            ("BBB", "乙站", "yi", "y", "乙市"),
        ])
        with db.tx() as conn:
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,
                     station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                [
                    ("TN70", "G70", "2026-11-19", 1, "甲站", "AAA", "08:00", "08:00", 1),
                    ("TN70", "G70", "2026-11-19", 2, "乙站", "BBB", "10:00", "10:00", 1),
                ],
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,
                     start_station_name,start_station_telecode,end_station_name,end_station_telecode)
                   VALUES('BBB','乙站','G70','TN70','2026-11-19','2026-11-19',2,'10:00','10:00',
                     '甲站','AAA','乙站','BBB')"""
            )
        importer.ingest(
            '{"data":[]}', "station_screen", ctx={"station": "AAA", "date": "2026-11-20"},
            source="test",
        )
        res = transfer.search("甲站", "乙站", "2026-11-20", expand_city=False, max_legs=1)
        self.assertIn("TN70", [p["legs"][0]["train_no"] for p in res["direct"]])
        self.assertEqual(res["direct"][0]["legs"][0]["service_check"], "not_running")

    def test_timetable_multiple_city_stops_and_cross_extra(self):
        self._seed_stations([
            ("A01", "甲东", "jiadong", "jd", "甲市"),
            ("A02", "甲西", "jiaxi", "jx", "甲市"),
            ("M01", "中站", "zhongzhan", "zz", "中市"),
            ("M02", "中南", "zhongnan", "zn", "中市"),
            ("B01", "乙南", "yinan", "yn", "乙市"),
            ("B02", "乙北", "yibei", "yb", "乙市"),
        ])
        with db.tx() as conn:
            # 列车 A 同城停两站：先甲东再甲西，然后到中站
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("TA", "G101", "2026-11-20", 1, "甲东", "A01", "----", "08:00"),
                    ("TA", "G101", "2026-11-20", 2, "甲西", "A02", "08:18", "08:20"),
                    ("TA", "G101", "2026-11-20", 3, "中站", "M01", "09:20", "09:20"),
                    # 列车 B：中南(异站) 10:05 发 (距 09:20 仅 45 分钟，默认 cross_extra=60 + min_wait=30 = 90 分钟会拒；调 cross_extra=10 可命中)
                    # 且在终点城市先停乙南、再停乙北
                    ("TB", "G202", "2026-11-20", 1, "中南", "M02", "----", "10:05"),
                    ("TB", "G202", "2026-11-20", 2, "乙南", "B01", "11:00", "11:05"),
                    ("TB", "G202", "2026-11-20", 3, "乙北", "B02", "11:20", "11:20"),
                ],
            )

        with db.tx() as conn:
            conn.execute("UPDATE stations SET lat=31.20, lon=121.40, coord_status='verified' WHERE telecode='M01'")
            conn.execute("UPDATE stations SET lat=31.28, lon=121.40, coord_status='verified' WHERE telecode='M02'")

        res_default = transfer.search("甲市", "乙市", "2026-11-20", min_wait=30, max_wait=360, expand_city=True, cross_time_mode="fixed")
        # 默认 cross_extra=60，45 分钟异站换乘不满足 30+60=90
        self.assertEqual(len(res_default["transfers"]), 0)

        res_relaxed = transfer.search("甲市", "乙市", "2026-11-20", min_wait=30, max_wait=360, expand_city=True, cross_extra=10, cross_time_mode="fixed")
        # 应能枚举出 甲东/甲西 × 乙南/乙北（不止 [0]）
        combos = {(p["legs"][0]["from"], p["legs"][1]["to"]) for p in res_relaxed["transfers"]}
        self.assertIn(("甲西", "乙北"), combos)
        self.assertIn(("甲东", "乙南"), combos)

    def test_multi_leg_overnight_first_leg_and_cache_clear(self):
        self._seed_stations([
            ("S01", "始站", "shizhan", "sz", "始市"),
            ("S02", "一转", "yizhuan", "yz", "一市"),
            ("S03", "二转", "erzhuan", "ez", "二市"),
            ("S04", "终站", "zhongzhan", "zz", "终市"),
        ])
        with db.tx() as conn:
            # S1 跨天运行：Day0 18:00 从前站开 -> Day1 01:00 到始站(用户从始站上车!) -> Day1 02:30 到一转
            # 注意 st["dep"] >= 1440, n0 = -1; 第二程当日 03:10 从一转发（如果 S2 首站前日 23:00 始发 -> n 可能是负数！）
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("M1", "K1", "2026-11-20", 1, "始站", "S01", "----", "08:00"),
                    ("M1", "K1", "2026-11-20", 2, "一转", "S02", "09:00", "09:05"),
                    # M2 前一站昨天 23:00 发 -> 今天 09:45 到一转 (dep_min = 1440+585=2025), 用 math.ceil 需要 n=-1 才能接当天 09:45！
                    ("M2", "K2", "2026-11-20", 1, "一转前", "S00", "----", "23:00"),
                    ("M2", "K2", "2026-11-20", 2, "一转", "S02", "09:40", "09:45"),
                    ("M2", "K2", "2026-11-20", 3, "二转", "S03", "11:00", "11:05"),
                    ("M3", "K3", "2026-11-20", 1, "二转", "S03", "----", "11:45"),
                    ("M3", "K3", "2026-11-20", 2, "终站", "S04", "13:00", "13:00"),
                ],
            )
            conn.execute("INSERT INTO stations(telecode,name,pinyin,short,city) VALUES('S00','一转前','y','y','')")

        res = transfer.search("始站", "终站", "2026-11-20", min_wait=30, max_wait=180, max_legs=3, expand_city=False)
        three_leg = [p for p in res["transfers"] if len(p["legs"]) == 3]
        self.assertTrue(three_leg, "应支持 n<0 的跨天次日时刻表衔接 3 程方案")
        self.assertEqual(three_leg[0]["legs"][1]["depart"], "2026-11-20 09:45")
        self.assertEqual(three_leg[0]["transfers"][0]["wait_min"], 45)

        # 验证过期缓存清理
        with db.tx() as conn:
            conn.execute(
                "INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,seats) VALUES('M1','K1','2026-11-15','S01','S02','{}')"
            )
        deleted = db.clear_cache(before_date="2026-11-18", include_raw=False)
        self.assertEqual(deleted["tickets"], 1)
        self.assertEqual(deleted["train_stops"], 0)

    def test_pruning_hard_rules_and_multi_level_custom(self):
        self._seed_stations([
            ("A01", "甲东", "jd", "jd", "甲市"),
            ("A02", "甲西", "jx", "jx", "甲市"),
            ("B01", "乙站", "yz", "yz", "乙市"),
            ("B02", "乙南", "yn", "yn", "乙市"),
            ("C01", "丙站", "bz", "bz", "丙市"),
            ("D01", "丁站", "dz", "dz", "丁市"),
            ("D02", "丁东", "dd", "dd", "丁市"),
        ])
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    # G1: 甲东(08:00) -> 乙站(09:00) -> 丁站(11:30)（可直达丁站，用于检验 detour_ratio 与过终点剪枝）
                    ("T_G1", "G1", "2026-11-20", 1, "甲东", "A01", "----", "08:00"),
                    ("T_G1", "G1", "2026-11-20", 2, "乙站", "B01", "09:00", "09:05"),
                    ("T_G1", "G1", "2026-11-20", 3, "丁站", "D01", "11:30", "11:30"),
                    # G2: 乙站(09:40) -> 丙站(10:30)
                    ("T_G2", "G2", "2026-11-20", 1, "乙站", "B01", "----", "09:40"),
                    ("T_G2", "G2", "2026-11-20", 2, "丙站", "C01", "10:30", "10:30"),
                    # T_G1_DUP 与 G1 同车次号（模拟第3程再坐回同名车次 G1，即使 train_no 不同也应按 repeat_train 剪掉）
                    ("T_G1_DUP", "G1", "2026-11-20", 1, "丙站", "C01", "----", "11:05"),
                    ("T_G1_DUP", "G1", "2026-11-20", 2, "丁东", "D02", "12:00", "12:00"),
                    # G3: 丙站(11:10) -> 丁东(12:10)（合法3程：G1 -> G2 -> G3）
                    ("T_G3", "G3", "2026-11-20", 1, "丙站", "C01", "----", "11:10"),
                    ("T_G3", "G3", "2026-11-20", 2, "丁东", "D02", "12:10", "12:10"),
                    # G4: 乙站(09:50) -> 甲西(10:40) -> 丙站(11:30)（经过已离城市甲市，应触发 city_loop 剪枝）
                    ("T_G4", "G4", "2026-11-20", 1, "乙站", "B01", "----", "09:50"),
                    ("T_G4", "G4", "2026-11-20", 2, "甲西", "A02", "10:35", "10:40"),
                    ("T_G4", "G4", "2026-11-20", 3, "丙站", "C01", "11:30", "11:30"),
                    # G5: 丁站(12:10) -> 丁东(12:30)（若前程已到终点丁站，不得继续向丁东换乘绕行）
                    ("T_G5", "G5", "2026-11-20", 1, "丁站", "D01", "----", "12:10"),
                    ("T_G5", "G5", "2026-11-20", 2, "丁东", "D02", "12:30", "12:30"),
                    # K9: 慢车 2 程方案 甲东(08:00)->乙南(10:00) + K10 乙南(11:00)->丁站(17:00)（总耗时 540 分钟 > G1 直达 210 分钟的 2.0 倍）
                    ("T_K9", "K9", "2026-11-20", 1, "甲东", "A01", "----", "08:00"),
                    ("T_K9", "K9", "2026-11-20", 2, "乙南", "B02", "10:00", "10:00"),
                    ("T_K10", "K10", "2026-11-20", 1, "乙南", "B02", "----", "11:00"),
                    ("T_K10", "K10", "2026-11-20", 2, "丁站", "D01", "17:00", "17:00"),
                    # D8: 甲东(08:10) -> 乙站(09:10) + D9 乙站(09:45) -> 丁站(12:30)（被 G1+G2/直达等对比，且比另一同站早到方案慢时用于检验支配剪枝）
                    ("T_D8", "D8", "2026-11-20", 1, "甲东", "A01", "----", "08:10"),
                    ("T_D8", "D8", "2026-11-20", 2, "乙站", "B01", "09:10", "09:10"),
                    ("T_D9", "D9", "2026-11-20", 1, "乙站", "B01", "----", "09:45"),
                    ("T_D9", "D9", "2026-11-20", 2, "丁站", "D01", "12:30", "12:30"),
                    # 另一更优同站换乘：甲东(08:20) -> 乙站(09:10) + D9(09:45 -> 12:30) 晚发同到，支配 D8+D9
                    ("T_D7", "D7", "2026-11-20", 1, "甲东", "A01", "----", "08:20"),
                    ("T_D7", "D7", "2026-11-20", 2, "乙站", "B01", "09:10", "09:10"),
                ],
            )

        # 1) 均衡模式下：校验 3 程硬剪枝（禁止同车次 G1 重复、禁止经过甲市绕回、禁止过终点丁站再转）
        res_bal = transfer.search("甲市", "丁市", "2026-11-20", min_wait=30, max_wait=120, max_legs=3, prune_level="balanced")
        self.assertGreater(res_bal["prune_stats"]["repeat_train"], 0)
        self.assertGreater(res_bal["prune_stats"]["city_loop"], 0)
        self.assertGreater(res_bal["prune_stats"]["passed_dest"], 0)
        for p in res_bal["transfers"]:
            codes = [l["train"] for l in p["legs"]]
            self.assertEqual(len(codes), len(set(codes)), "同一方案内不得出现重复车次")
            self.assertNotIn("G4", codes, "不得出现绕回甲市的方案")
            self.assertNotIn("G5", codes, "不得出现已到丁站再转丁东的方案")
        self.assertTrue(any([l["train"] for l in p["legs"]] == ["G1", "G2", "G3"] for p in res_bal["transfers"]))

        # 2) 严格级别：detour_ratio=2.0 应剪除 540 分钟的 K9+K10，prune_dominated=True 应剪除被 D7+D9 支配的 D8+D9
        res_strict = transfer.search("甲市", "丁市", "2026-11-20", min_wait=30, max_wait=120, max_legs=3, prune_level="strict")
        self.assertEqual(res_strict["prune_config"]["frontier_k"], 4)
        self.assertGreater(res_strict["prune_stats"]["dominated"], 0)
        strict_chains = {[l["train"] for l in p["legs"]].__str__() for p in res_strict["transfers"]}
        self.assertNotIn("['K9', 'K10']", strict_chains)
        self.assertNotIn("['D8', 'D9']", strict_chains)
        self.assertIn("['D7', 'D9']", strict_chains)

        # 3) 自定义剪枝组合：排除丙站中转 + 剪除 K 字头 + 禁止同城异站换乘
        res_custom = transfer.search(
            "甲市", "丁市", "2026-11-20", min_wait=30, max_wait=120, max_legs=3,
            prune_level="custom", exclude_stations="丙站", exclude_prefixes="K", allow_cross_station=False,
        )
        for p in res_custom["transfers"]:
            self.assertTrue(all(tr["same"] for tr in p["transfers"]))
            for l in p["legs"]:
                self.assertFalse(l["train"].startswith("K"))
            for tr in p["transfers"]:
                self.assertNotIn("丙", tr["station"])

        # 4) 必经中转站 + 只含车型头（仅保留含丙站且只乘 G 字头的方案）
        res_inc = transfer.search(
            "甲市", "丁市", "2026-11-20", min_wait=30, max_wait=120, max_legs=3,
            prune_level="custom", allow_prefixes="G", include_stations="丙站",
        )
        self.assertTrue(res_inc["transfers"])
        for p in res_inc["transfers"]:
            self.assertTrue(all(l["train"].startswith("G") for l in p["legs"]))
            self.assertTrue(any("丙" in tr["station"] for tr in p["transfers"]))



class TestTransferFacilityCache(TempDBTestCase):
    def _seed_stations(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("AOH", "上海虹桥", "shanghaihongqiao", "ahhq", "上海"),
                 ("VNP", "北京南", "beijingnan", "bjn", "北京")],
            )

    def test_manual_override_map_stats_and_advice(self):
        from app import transfer

        self._seed_stations()
        db.set_transfer_facility_manual("AOH", "listed", "人工确认有通道")
        db.set_transfer_facility_manual("VNP", "not_listed")
        fmap = db.transfer_facility_map(["AOH", "VNP"])
        self.assertEqual(fmap["AOH"]["transfer_facility_source"], "manual")
        self.assertEqual(fmap["VNP"]["transfer_facility_status"], "not_listed")
        stats = db.transfer_facility_stats()
        self.assertEqual((stats["listed"], stats["not_listed"], stats["manual"]), (1, 1, 2))

        plans = [{"transfers": [
            {"telecode": "AOH", "same": True, "wait_min": 15},
            {"telecode": "VNP", "same": True, "wait_min": 19},
        ]}]
        transfer.attach_transfer_facilities(plans)
        self.assertEqual(plans[0]["transfers"][0]["transfer_recommendation"], "caution")
        self.assertEqual(plans[0]["transfers"][1]["transfer_recommendation"], "not_recommended")
        with self.assertRaises(ValueError):
            db.set_transfer_facility_manual("AOH", "yes")

    def test_crawler_batch_facility_parse_and_archive(self):
        from app import crawler as crawler_mod

        payload = {"status": 0, "httpCode": 200, "content": {"data": [
            {"code": 4, "title": "中转换乘", "stationList": [
                {"stationTelecode": "AOH", "stationName": "上海虹桥"}
            ]}
        ]}}
        c = crawler_mod.Crawler()
        with mock.patch.object(c, "_json", return_value=payload) as m_json, \
             mock.patch("app.crawler.db.archive_raw", return_value=7) as m_archive, \
             mock.patch("app.crawler.db.update_transfer_facilities") as m_update:
            res = c.crawl_transfer_facilities(["AOH", "VNP"])
        self.assertEqual((res["listed"], res["not_listed"], res["requests"]), (1, 1, 1))
        self.assertEqual(res["raw_ids"], [7])
        self.assertEqual(m_json.call_args.kwargs["params"]["stationTelecode"], "AOH,VNP")
        m_archive.assert_called_once()
        records = m_update.call_args.args[0]
        self.assertEqual([(r["telecode"], r["status"]) for r in records],
                         [("AOH", "listed"), ("VNP", "not_listed")])

    def test_geo_status_and_manual_api_expose_facility_cache(self):
        from app import main as main_mod

        self._seed_stations()
        st = main_mod.geo_status()
        self.assertEqual(st["transfer_facilities"]["unknown"], 2)
        out = main_mod.transfer_facility_manual(
            "AOH", main_mod.TransferFacilityReq(status="listed", note="人工确认")
        )
        self.assertEqual(out["station"]["transfer_facility_status"], "listed")
        self.assertEqual(out["transfer_facilities"]["listed"], 1)


class TestCrawlerAndMainStubbed(TempDBTestCase):
    @classmethod
    def setUpClass(cls):
        # app.crawler 与 app.main 已内置无三方库兼容层，无需注入临时桩模块
        pass

    def test_search_params_wait_and_limit_validation(self):
        from app import main as main_mod

        base = dict(date="2026-11-20", max_legs=2, cross_extra=60, frontier_k=None,
                    prune_level="balanced", max_total_min=None, detour_ratio=None)
        # min_wait 负数 / max_wait 负数 / max_wait<min_wait / limit 负数 必须拦截
        for kw in ({"min_wait": -1}, {"max_wait": -1}, {"min_wait": 120, "max_wait": 30}, {"limit": -1}):
            with self.assertRaises(main_mod.HTTPException):
                main_mod._validate_search_params(**base, **kw)
        # 合法值及"不限"哨兵 0 必须通过
        main_mod._validate_search_params(**base, min_wait=5, max_wait=600, limit=0)

    def test_style_screen_failure_is_retryable(self):
        from app import main as main_mod

        telecode, date = "AAA", "2026-11-20"
        main_mod._TRIED_STYLE_SCREENS.clear()
        with mock.patch.object(main_mod.crawler, "crawl_station_trains", side_effect=RuntimeError("boom")):
            with self.assertRaises(RuntimeError):
                main_mod._ensure_station_style_screen(telecode, date)
        # 失败后不得残留"已尝试"标记，下次仍可重试
        self.assertNotIn((str(db.DB_PATH), telecode, date), main_mod._TRIED_STYLE_SCREENS)
        main_mod._TRIED_STYLE_SCREENS.clear()

    def test_plan_tickets_normalizes_telecode(self):
        from app import main as main_mod

        with db.tx() as conn:
            conn.execute("INSERT OR REPLACE INTO stations(telecode,name,city) VALUES('VNP','厦门北','厦门')")
            conn.execute("INSERT OR REPLACE INTO stations(telecode,name,city) VALUES('AAA','甲站','甲市')")
        req = main_mod.PlanTicketsReq(legs=[main_mod.PlanLeg(
            train_no="TN1", train="G1", date="2026-11-20",
            from_name="", to_name="", from_telecode="vnp", to_telecode="AAA",
        )])
        with mock.patch.object(main_mod, "_start_job_thread") as sj:
            main_mod.plan_tickets(req)
        # 小写电报码应被规范化为大写标准码（legs[0]["from"]）
        legs_arg = sj.call_args[1]["args"][2]
        self.assertEqual(legs_arg[0]["from"], "VNP")
        self.assertEqual(legs_arg[0]["to"], "AAA")
        # 不存在的电报码必须报错
        bad = main_mod.PlanTicketsReq(legs=[main_mod.PlanLeg(
            train_no="TN1", train="G1", date="2026-11-20",
            from_name="", to_name="", from_telecode="ZZZ", to_telecode="AAA",
        )])
        with self.assertRaises(main_mod.HTTPException):
            main_mod.plan_tickets(bad)

    def test_crawler_cancel_and_maint_hint(self):
        from app import crawler as crawler_mod

        c = crawler_mod.Crawler()
        ev = threading.Event()
        ev.set()
        c.set_cancel_event(ev)
        with self.assertRaises(crawler_mod.CrawlCancelled):
            c._sleep(5.0)
        c.set_cancel_event(None)

        # 业务提示（如“预售”）不应触发请求间隔翻倍
        c._interval = 1.0
        with mock.patch.object(c, "ensure_init"), mock.patch.object(
            c, "_json", return_value={"status": False, "messages": ["不在预售期内"]}
        ):
            with self.assertRaises(crawler_mod.CrawlError):
                c.crawl_tickets("BJP", "SHH", "2026-12-31")
        self.assertEqual(c.status()["interval"], 1.0)

    def test_plan_ticket_mode_splits_requests_and_passes_seat_types(self):
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("BJP", "北京", "bj", "bj", "北京"), ("SHH", "上海", "sh", "sh", "上海")],
            )
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,?,?,?,?,?,?,1)""",
                [("TN_MODE", "G1", "2099-02-01", 1, "北京", "BJP", "----", "08:00"),
                 ("TN_MODE", "G1", "2099-02-01", 2, "上海", "SHH", "12:00", "12:00")],
            )
        legs = [{"key": "TN_MODE|BJP|SHH|2099-02-01", "train_no": "TN_MODE", "train": "G1",
                 "from": "BJP", "to": "SHH", "date": "2099-02-01", "fno": "01", "tno": "02"}]
        jid1, ev1 = main_mod._create_job({"status": "running", "done": 0, "total": 0,
                                          "phase": "tickets", "current": "", "errors": [], "result": {}})
        with mock.patch.object(main_mod.crawler, "crawl_tickets", return_value={"saved": 1}) as m_tk, \
             mock.patch.object(main_mod.crawler, "crawl_price") as m_pr:
            main_mod._plan_tickets_job(jid1, ev1, legs, mode="tickets")
        m_tk.assert_called_once()
        m_pr.assert_not_called()
        jid2, ev2 = main_mod._create_job({"status": "running", "done": 0, "total": 0,
                                          "phase": "price", "current": "", "errors": [], "result": {}})
        with mock.patch.object(main_mod.crawler, "crawl_tickets") as m_tk2, \
             mock.patch.object(main_mod.crawler, "crawl_price", return_value={"saved": 1}) as m_pr2:
            main_mod._plan_tickets_job(jid2, ev2, legs, mode="prices", seat_types=["ze", "zy"])
        m_tk2.assert_not_called()
        self.assertEqual(m_pr2.call_args.args[3], "OM")

    def test_default_transfer_wait_values(self):
        import inspect
        from app import main as main_mod, transfer

        req = main_mod.TransferSearchReq(from_station="北京", to_station="上海", date="2099-01-01")
        self.assertEqual(req.min_wait, 5)
        self.assertEqual(req.max_wait, 600)
        params = inspect.signature(transfer.search).parameters
        self.assertEqual(params["min_wait"].default, 5)
        self.assertEqual(params["max_wait"].default, 600)

    def test_plan_tickets_job_exception_marks_error(self):
        from app import main as main_mod

        jid, ev = main_mod._create_job({"status": "running", "done": 0, "total": 0, "errors": [], "result": {}})
        with mock.patch("app.main.transfer._load_sno", side_effect=RuntimeError("boom")):
            main_mod._plan_tickets_job(
                jid, ev,
                [{"key": "k1", "train_no": "T1", "train": "G1", "from": "BJP", "to": "SHH",
                  "from_name": "北京", "to_name": "上海", "date": "2099-01-01"}],
            )
        status = main_mod.job_status(jid)
        self.assertEqual(status["status"], "error")
        self.assertIn("boom", status["error"])

    def test_main_job_eviction_cancel_and_plan_tickets_cache(self):
        from app import main as main_mod

        main_mod.jobs.clear()
        main_mod._job_cancels.clear()
        for i in range(main_mod.MAX_JOBS + 5):
            jid, _ = main_mod._create_job({"status": "done", "n": i})
        self.assertLessEqual(len(main_mod.jobs), main_mod.MAX_JOBS)

        jid, ev = main_mod._create_job({"status": "running", "done": 0, "total": 1})
        res = main_mod.cancel_job(jid)
        self.assertEqual(res["status"], "cancelled")
        self.assertTrue(ev.is_set())

        # 校验 _plan_tickets_job 使用北京时间今日并按 train_date 命中票价缓存
        future_date = "2099-01-01"
        with db.tx() as conn:
            conn.execute(
                "INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,from_station_no,to_station_no,seat_types,seats,can_web_buy) "
                "VALUES('T9','G9',?,'BJP','SHH','01','05','OM','{\"ze\":\"有\"}','Y')",
                (future_date,),
            )
            conn.execute(
                "INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,to_station_no,seat_type,seat_name,price) "
                "VALUES('T9','G9',?,'01','05','ze','二等座',555.0)",
                (future_date,),
            )
            # 仅存在精确 future_date 的票价缓存时才会跳过实时抓价
        jid2, ev2 = main_mod._create_job({"status": "running", "done": 0, "total": 0, "errors": [], "result": {}})
        with mock.patch.object(main_mod.crawler, "crawl_tickets") as m_tk, mock.patch.object(
            main_mod.crawler, "crawl_price"
        ) as m_pr:
            main_mod._plan_tickets_job(
                jid2,
                ev2,
                [{"key": f"T9|BJP|SHH|{future_date}", "train_no": "T9", "from": "BJP", "to": "SHH", "date": future_date}],
            )
            m_tk.assert_called_once_with("BJP", "SHH", future_date)
            m_pr.assert_not_called()

        status = main_mod.job_status(jid2)
        self.assertEqual(status["status"], "done")
        leg_res = status["result"][f"T9|BJP|SHH|{future_date}"]
        self.assertEqual(leg_res["prices"][0]["seat_type"], "ze")
        self.assertEqual(leg_res["price_date"], future_date)
        self.assertNotIn("price_stale", leg_res)

    def test_unified_timetable_and_route_job_labels(self):
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("BJP", "北京", "bj", "bj", "北京"), ("SHH", "上海", "sh", "sh", "上海")],
            )
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("5u000D645402", "D6454", "2026-11-20", 1, "北京", None, "----", "08:00"),
                    ("5u000D645402", "D6454", "2026-11-20", 2, "上海", "SHH", "14:00", "14:00"),
                ],
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,start_station_name,start_station_telecode,
                     end_station_name,end_station_telecode)
                   VALUES('BJP','北京','2026-11-20','D6454','5u000D645402','2026-11-20','2026-11-20',1,'北京','BJP','上海','SHH')"""
            )

        # 时刻表接口同时返回代号与车次号，并自动兜底补齐站点电报码
        tt = main_mod.timetable("5u000D645402")
        self.assertEqual(tt["train_no"], "5u000D645402")
        self.assertEqual(tt["station_train_code"], "D6454")
        self.assertEqual(tt["stops"][0]["telecode"], "BJP")
        self.assertEqual(tt["stops"][1]["telecode"], "SHH")

        # 搜索返回值包含带电报码的车站标签
        sr = transfer.search("北京", "上海", "2026-11-20", expand_city=False)
        self.assertEqual(sr["from_station_labels"], ["北京(BJP)"])
        self.assertEqual(sr["to_station_labels"], ["上海(SHH)"])

        # 一键导入任务日志同时记录 站名(电报码) 与 车次(代号)
        jid, ev = main_mod._create_job({"status": "running", "done": 0, "total": 0, "phase": "init", "current": "", "log": [], "errors": [], "result": {}})
        with mock.patch.object(main_mod.crawler, "crawl_station_trains"), \
             mock.patch.object(main_mod.crawler, "crawl_timetable"), \
             mock.patch.object(main_mod.crawler, "crawl_tickets"):
            main_mod._route_job(jid, ev, "北京", "上海", "2026-11-20", True)
        st = main_mod.job_status(jid)
        self.assertEqual(st["status"], "done")
        self.assertIn("车站大屏 北京(BJP)", st["log"])
        self.assertIn("时刻表 D6454(5u000D645402)", st["log"])
        self.assertIn("余票 北京(BJP)→上海(SHH)", st["log"])

    def test_screen_cross_night_bridging_and_same_city_multi_stop(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("JNA", "甲北", "jiabei", "jb", "甲市"),
                    ("JNB", "甲南", "jianan", "jn", "甲市"),
                    ("MID", "中转站", "zhongzhuan", "zz", "中市"),
                    ("DST", "终点站", "zhongdian", "zd", "乙市"),
                ],
            )
            # 跨夜直达车 Z10：11-20 22:00 甲北始发 -> 11-21 06:00 到终点站；
            # 模拟“两端均只抓 11-20 当天大屏”，终点站抓到的是 11-19 始发班次的 11-20 06:00 终到记录
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode)
                   VALUES('JNA','甲北','2026-11-20','Z10','TN_Z10','2026-11-20','2026-11-20',1,'----','22:00',
                     '甲北','JNA','终点站','DST')"""
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode)
                   VALUES('DST','终点站','2026-11-20','Z10','TN_Z10','2026-11-20','2026-11-19',2,'06:00','06:00',
                     '甲北','JNA','终点站','DST')"""
            )
            # 同城双站停靠车 G50：同在 11-20 先停甲北(08:00) 再停甲南(08:30) 到中转站(10:00)
            # 在中转站接 G60(10:40->12:00) 到终点站，验证不会因遇到甲北后提前 break 而漏掉甲南上车方案
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,start_station_name,
                     start_station_telecode,end_station_name,end_station_telecode)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    ("JNA", "甲北", "2026-11-20", "G50", "TN_G50", "2026-11-20", "2026-11-20", 1, "----", "08:00", "甲北", "JNA", "中转站", "MID"),
                    ("JNB", "甲南", "2026-11-20", "G50", "TN_G50", "2026-11-20", "2026-11-20", 2, "08:25", "08:30", "甲北", "JNA", "中转站", "MID"),
                    ("MID", "中转站", "2026-11-20", "G50", "TN_G50", "2026-11-20", "2026-11-20", 3, "10:00", "10:00", "甲北", "JNA", "中转站", "MID"),
                    ("MID", "中转站", "2026-11-20", "G60", "TN_G60", "2026-11-20", "2026-11-20", 1, "----", "10:40", "中转站", "MID", "终点站", "DST"),
                    ("DST", "终点站", "2026-11-20", "G60", "TN_G60", "2026-11-20", "2026-11-20", 2, "12:00", "12:00", "中转站", "MID", "终点站", "DST"),
                ],
            )

        sr = transfer.search("甲市", "终点站", "2026-11-20", expand_city=True)
        # 校验跨夜直达已成功桥接，且标为推算方案
        z10 = [p for p in sr["direct"] if p["legs"][0]["train_no"] == "TN_Z10"]
        self.assertEqual(len(z10), 1)
        self.assertEqual(z10[0]["legs"][0]["depart"], "2026-11-20 22:00")
        self.assertEqual(z10[0]["legs"][0]["arrive"], "2026-11-21 06:00")
        self.assertTrue(z10[0]["date_assumed"])

        # 校验同城多停靠站均被枚举，且大屏换乘方案补齐 source_date
        g50_froms = {p["legs"][0]["from"] for p in sr["transfers"] if p["legs"][0]["train_no"] == "TN_G50"}
        self.assertEqual(g50_froms, {"甲北", "甲南"})
        for p in sr["transfers"]:
            self.assertTrue(p.get("source_date"))

    def test_fare_load_calibration_avoids_n_plus_one(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,station_train_date,station_no,distance) VALUES(?,?,?,?,?,?,?,?)",
                [
                    ("BJP", "北京", "2026-11-20", "G1", "TN1", "2026-11-20", 1, "0"),
                    ("SHH", "上海", "2026-11-20", "G1", "TN1", "2026-11-20", 2, "1000"),
                ],
            )
            conn.executemany(
                "INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,to_station_no,seat_type,seat_name,price) VALUES(?,?,?,?,?,?,?,?)",
                [
                    ("TN1", "", "2026-11-20", "01", "02", "ze", "二等座", 500.0),
                    ("TN1", "", "2026-11-20", "01", "02", "zy", "一等座", 800.0),
                ],
            )
        with mock.patch.object(db, "rows", wraps=db.rows) as spy_rows:
            cal = fare.load_calibration()
        # 无论 prices 有多少行，固定只发 2 条 SQL（station_trains + prices）
        self.assertEqual(spy_rows.call_count, 2)
        self.assertEqual(cal[("G", "ze")], [0.5])
        self.assertEqual(cal[("G", "zy")], [0.8])

    def test_crawler_reset_session_and_non_json_reinit(self):
        from app import crawler as crawler_mod

        c = crawler_mod.Crawler()
        old_sess = c.session
        c._inited = True
        c._left_ticket_url = "leftTicket/queryZ"
        c.reset_session()
        self.assertIsNot(c.session, old_sess)
        self.assertFalse(c._inited)
        self.assertIsNone(c._left_ticket_url)

        # 模拟第一次请求返回非 JSON 触发自动重置 _inited，第二次重初始化并按 c_url 重定向后成功
        bad_resp = types.SimpleNamespace(json=mock.Mock(side_effect=ValueError("html")))
        init_resp = types.SimpleNamespace(text="var CLeftTicketUrl = 'leftTicket/queryA';")
        c_url_resp = types.SimpleNamespace(
            json=mock.Mock(return_value={"status": False, "c_url": "leftTicket/queryB"})
        )
        ok_resp = types.SimpleNamespace(json=mock.Mock(return_value={"data": {"result": []}}))

        c._inited = True
        c._left_ticket_url = "leftTicket/queryOld"
        with mock.patch.object(c, "_request", side_effect=[bad_resp, init_resp, c_url_resp, ok_resp]):
            res = c.crawl_tickets("BJP", "SHH", "2026-11-20")
        self.assertEqual(res["saved"], 0)
        self.assertEqual(c._left_ticket_url, "leftTicket/queryB")
        self.assertTrue(c._inited)

    def test_raw_http_metadata_and_error_archive(self):
        from app import crawler as crawler_mod

        c = crawler_mod.Crawler()
        importer.ingest(
            '{"data":[]}', "station_screen", ctx={"station": "AAA", "date": "2026-11-20"},
            source="test", http_meta={"http_status": 200, "response_headers": {"x-test": "ok"}},
        )
        row = db.rows("SELECT http_status,response_headers,error FROM raw_payloads ORDER BY id DESC LIMIT 1")[0]
        self.assertEqual(row["http_status"], 200)
        self.assertEqual(json.loads(row["response_headers"]), {"x-test": "ok"})
        self.assertIsNone(row["error"])
        resp = types.SimpleNamespace(status_code=503, headers={"retry-after": "5"}, text="maintenance")
        c._archive_http_error("GET", "https://example.invalid", params={"a": 1},
                              error="HTTP 503", resp=resp)
        row = db.rows("SELECT api_type,params,payload,http_status,response_headers,error FROM raw_payloads ORDER BY id DESC LIMIT 1")[0]
        self.assertEqual(row["api_type"], "http_error")
        self.assertEqual(row["payload"], "maintenance")
        self.assertEqual(row["http_status"], 503)
        self.assertEqual(json.loads(row["params"])["url"], "https://example.invalid")
        self.assertIn("HTTP 503", row["error"])
        payload = {"status": False, "messages": ["系统维护"]}
        with mock.patch.object(c, "_json", return_value=payload):
            with self.assertRaises(crawler_mod.CrawlError):
                c.crawl_station_trains("AAA", "2026-11-20")
        row = db.rows("SELECT api_type,payload,error FROM raw_payloads ORDER BY id DESC LIMIT 1")[0]
        self.assertEqual(row["api_type"], "http_error")
        self.assertEqual(json.loads(row["payload"]), payload)
        self.assertIn("系统维护", row["error"])
        before = db.rows("SELECT COUNT(*) n FROM raw_payloads WHERE api_type='http_error'")[0]["n"]
        with mock.patch.object(c, "_json", side_effect=[{"data": {}}, {"status": False, "messages": ["备用接口维护"]}]):
            with self.assertRaises(ValueError):
                c.crawl_timetable("TN1", "2026-11-20", "AAA", "BBB")
        after = db.rows("SELECT COUNT(*) n FROM raw_payloads WHERE api_type='http_error'")[0]["n"]
        self.assertEqual(after - before, 2)

    def test_station_screen_no_data_message_is_authoritative_empty(self):
        from app import crawler as crawler_mod

        c = crawler_mod.Crawler()
        with mock.patch.object(c, "_json", return_value={"status": False, "errorMsg": "暂无数据"}):
            res = c.crawl_station_trains("AAA", "2026-11-20")
        self.assertEqual(res["parsed"], 0)
        self.assertEqual(db.rows(
            "SELECT status FROM station_screen_coverage WHERE station_telecode='AAA' AND service_date='2026-11-20'"
        )[0]["status"], "empty")

    def test_station_screen_batch_view_and_refresh_job(self):
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("AAA", "甲站", "jia", "j", "甲市"), ("BBB", "乙站", "yi", "y", "乙市")],
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                   station_train_date,start_train_date,station_no,arrive_time,start_time,running_fig)
                   VALUES('AAA','甲站','G1','TN1','2026-11-20','2026-11-20',1,'08:00','08:00','20261101#1#1#20261130')"""
            )
        out = main_mod.station_trains_batch("AAA,BBB", "2026-11-20")
        self.assertEqual([s["telecode"] for s in out["stations"]], ["AAA", "BBB"])
        self.assertEqual(len(out["stations"][0]["rows"]), 1)
        self.assertEqual(out["stations"][1]["rows"], [])
        jid, ev = main_mod._create_job({
            "status": "running", "done": 0, "total": 2, "phase": "station_screen",
            "current": "", "log": [], "errors": [], "result": {},
        })
        with mock.patch.object(main_mod.crawler, "crawl_station_trains",
                               side_effect=lambda tc, d: {"saved": 1}) as m_scr:
            main_mod._station_screen_batch_job(jid, ev, out["stations"], "2026-11-20")
        self.assertEqual([c.args for c in m_scr.call_args_list], [("AAA", "2026-11-20"), ("BBB", "2026-11-20")])
        self.assertEqual(main_mod.jobs[jid]["status"], "done")
        self.assertEqual(main_mod.jobs[jid]["result"]["saved"], 2)
        jid2, ev2 = main_mod._create_job({
            "status": "running", "done": 0, "total": 1, "phase": "station_screen",
            "current": "", "log": [], "errors": [], "result": {},
        })
        def cancel_on_return(tc, d):
            ev2.set()
            return {"saved": 1}
        with mock.patch.object(main_mod.crawler, "crawl_station_trains", side_effect=cancel_on_return):
            main_mod._station_screen_batch_job(jid2, ev2, out["stations"][:1], "2026-11-20")
        self.assertEqual(main_mod.jobs[jid2]["status"], "cancelled")

    def test_route_job_class_priority_truncation_date_validation_and_import_file(self):
        import asyncio
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("BJP", "北京", "bj", "bj", "北京"), ("SHH", "上海", "sh", "sh", "上海")],
            )
            # 插入 210 趟混编车次：含 S 市郊、纯数字普客、K/Z 普速、G/D/C 高铁动车
            rows = []
            for i in range(100):
                rows.append(("BJP", "北京", "2026-11-20", f"S{100+i}", f"TN_S_{i:03d}", "2026-11-20", "2026-11-20", 1, "BJP", "SHH"))
            for i in range(60):
                rows.append(("BJP", "北京", "2026-11-20", f"K{100+i}", f"TN_K_{i:03d}", "2026-11-20", "2026-11-20", 1, "BJP", "SHH"))
            for i in range(50):
                rows.append(("BJP", "北京", "2026-11-20", f"G{100+i}", f"TN_G_{i:03d}", "2026-11-20", "2026-11-20", 1, "BJP", "SHH"))
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,start_station_telecode,end_station_telecode)
                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                rows,
            )

        crawled = []
        jid, ev = main_mod._create_job({"status": "running", "done": 0, "total": 0, "phase": "init", "current": "", "truncated": 0, "log": [], "errors": [], "result": {}})
        with mock.patch.object(main_mod.crawler, "crawl_station_trains"), \
             mock.patch.object(main_mod.crawler, "crawl_timetable", side_effect=lambda tn, d, f, t: crawled.append(tn)), \
             mock.patch.object(main_mod.crawler, "crawl_tickets"):
            main_mod._route_job(jid, ev, "北京", "上海", "2026-11-20", True)

        st = main_mod.job_status(jid)
        self.assertEqual(st["status"], "done")
        self.assertEqual(len(crawled), 200)
        self.assertEqual(st["truncated"], 10)
        # 50 趟 G 与 60 趟 K 必须全部命中，S 字头只补齐剩余 90 趟，最后 10 趟 S 被截断跳过
        self.assertEqual(sum(1 for x in crawled if x.startswith("TN_G_")), 50)
        self.assertEqual(sum(1 for x in crawled if x.startswith("TN_K_")), 60)
        self.assertEqual(sum(1 for x in crawled if x.startswith("TN_S_")), 90)
        self.assertTrue(any("截断提示" in line and "10 趟" in line for line in st["log"]))

        # 日期非法格式拦截
        with self.assertRaises(main_mod.HTTPException) as ctx:
            main_mod.station_trains("北京", "2026-02-30")
        self.assertEqual(ctx.exception.status_code, 400)
        with self.assertRaises(main_mod.HTTPException) as ctx2:
            main_mod.station_trains("北京", "2026-11-2")
        self.assertEqual(ctx2.exception.status_code, 400)

        # 文件导入端点传递 station_train_code（区分 G/D 复用票价编码）
        sample_price = (SAMPLES / "queryTicketPrice_G531.json").read_bytes()

        class FakeUpload:
            async def read(self):
                return sample_price

        imp_res = asyncio.run(
            main_mod.do_import_file(
                file=FakeUpload(),
                api_type="price",
                train_no="2400000D170O",
                station_train_code="D17",
                date="2026-11-20",
            )
        )
        self.assertGreater(imp_res["saved"], 0)

    def test_search_progress_cancel_and_plan_tickets_partial_preserve(self):
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("BJP", "北京", "bj", "bj", "北京"),
                    ("SHH", "上海", "sh", "sh", "上海"),
                    ("TJP", "天津", "tj", "tj", "天津"),
                ],
            )
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("TN1", "G1", "2026-11-20", 1, "北京", "BJP", "----", "08:00"),
                    ("TN1", "G1", "2026-11-20", 2, "上海", "SHH", "12:00", "12:00"),
                    ("TN2", "G2", "2026-11-20", 1, "北京", "BJP", "----", "09:00"),
                    ("TN2", "G2", "2026-11-20", 2, "天津", "TJP", "09:35", "09:35"),
                ],
            )
            # 为第一段预先写入已有的余票与票价缓存，第二段不写，模拟“查完第1段后取消”
            conn.execute(
                "INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,from_station_no,to_station_no,seat_types,seats,can_web_buy) "
                "VALUES('TN1','G1','2099-02-01','BJP','SHH','01','02','O','{\"ze\":\"无\"}','Y')"
            )
            conn.execute(
                "INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,to_station_no,seat_type,seat_name,price) "
                "VALUES('TN1','G1','2099-02-01','01','02','ze','二等座',553.0)"
            )

        # 1) 验证 transfer.search 的 progress_cb 回调与 cancel_event 打断
        prog_steps = []
        sr = transfer.search(
            "北京", "上海", "2026-11-20",
            expand_city=False,
            progress_cb=lambda done, total, msg: prog_steps.append((done, total, msg)),
        )
        self.assertEqual(len(sr["direct"]), 1)
        self.assertGreaterEqual(len(prog_steps), 4)
        self.assertEqual(prog_steps[-1][0], prog_steps[-1][1])

        ev_stop = threading.Event()
        ev_stop.set()
        with self.assertRaises(transfer.SearchCancelled):
            transfer.search("北京", "上海", "2026-11-20", expand_city=False, cancel_event=ev_stop)

        # 2) 验证 _transfer_search_job 正常完成与取消状态流转
        req = main_mod.TransferSearchReq(from_station="北京", to_station="上海", date="2026-11-20", expand_city=False)
        jid_ok, ev_ok = main_mod._create_job({"status": "running", "phase": "search", "done": 0, "total": 6, "current": "", "errors": [], "result": {}})
        main_mod._transfer_search_job(jid_ok, ev_ok, req)
        st_ok = main_mod.job_status(jid_ok)
        self.assertEqual(st_ok["status"], "done")
        self.assertEqual(len(st_ok["result"]["direct"]), 1)

        jid_can, ev_can = main_mod._create_job({"status": "running", "phase": "search", "done": 0, "total": 6, "current": "", "errors": [], "result": {}})
        ev_can.set()
        main_mod._transfer_search_job(jid_can, ev_can, req)
        self.assertEqual(main_mod.job_status(jid_can)["status"], "cancelled")

        # 3) 验证 _plan_tickets_job 更新 current，并在第 2 段中途取消时保留第 1 段已查结果
        jid_pt, ev_pt = main_mod._create_job({"status": "running", "phase": "tickets", "done": 0, "total": 0, "current": "", "errors": [], "result": {}})
        seen_currents = []

        def fake_crawl_tickets(f, t, d):
            seen_currents.append(main_mod.job_status(jid_pt)["current"])
            if f == "BJP" and t == "TJP":
                ev_pt.set()
                raise main_mod.CrawlCancelled("用户取消")

        with mock.patch.object(main_mod.crawler, "crawl_tickets", side_effect=fake_crawl_tickets):
            main_mod._plan_tickets_job(
                jid_pt,
                ev_pt,
                [
                    {"key": "TN1|BJP|SHH|2099-02-01", "train_no": "TN1", "train": "G1", "from": "BJP", "to": "SHH", "date": "2099-02-01"},
                    {"key": "TN2|BJP|TJP|2099-02-01", "train_no": "TN2", "train": "G2", "from": "BJP", "to": "TJP", "date": "2099-02-01"},
                ],
            )

        st_pt = main_mod.job_status(jid_pt)
        self.assertEqual(st_pt["status"], "cancelled")
        self.assertEqual(st_pt["done"], 1)
        self.assertTrue(any("北京(BJP)→上海(SHH)" in c for c in seen_currents))
        # 第 1 段已入库的余票与票价必须保留，不能因第 2 段取消而清空
        self.assertIn("TN1|BJP|SHH|2099-02-01", st_pt["result"])
        self.assertEqual(st_pt["result"]["TN1|BJP|SHH|2099-02-01"]["seats"], {"ze": "无"})
        self.assertEqual(st_pt["result"]["TN1|BJP|SHH|2099-02-01"]["prices"][0]["price"], 553.0)
        self.assertNotIn("TN2|BJP|TJP|2099-02-01", st_pt["result"])

        # 4) 验证：已有当日 tickets + raw_payloads 时，search 会将原本来自时刻表的方案转为“实测日期”并附带 ticket_updated
        with db.tx() as conn:
            cur = conn.execute(
                "INSERT INTO raw_payloads(api_type,params,source,fetched_at,payload) VALUES('left_ticket','{}','crawl','2099-02-01T10:30:00','{}')"
            )
            rid = cur.lastrowid
            conn.execute(
                "UPDATE tickets SET raw_id=? WHERE train_no='TN1' AND train_date='2099-02-01'",
                (rid,),
            )
        sr_verified = transfer.search("北京", "上海", "2099-02-01", expand_city=False)
        self.assertEqual(len(sr_verified["direct"]), 1)
        self.assertFalse(sr_verified["direct"][0]["date_assumed"])
        self.assertEqual(sr_verified["direct"][0]["source_date"], "2099-02-01")
        self.assertEqual(sr_verified["direct"][0]["ticket_updated"], "2099-02-01 10:30")

        # 5) 验证 _plan_tickets_job 区分“余票请求失败”与“当日无此车次”并正确透传 ticket_updated
        jid_err, ev_err = main_mod._create_job({"status": "running", "phase": "tickets", "done": 0, "total": 0, "current": "", "errors": [], "result": {}})

        def fake_crawl_err(f, t, d):
            if f == "BJP" and t == "TJP":
                raise RuntimeError("网络超时")

        with mock.patch.object(main_mod.crawler, "crawl_tickets", side_effect=fake_crawl_err):
            main_mod._plan_tickets_job(
                jid_err,
                ev_err,
                [
                    {"key": "TN1|BJP|SHH|2099-02-01", "train_no": "TN1", "train": "G1", "from": "BJP", "to": "SHH", "date": "2099-02-01"},
                    {"key": "TN2|BJP|TJP|2099-02-01", "train_no": "TN2", "train": "G2", "from": "BJP", "to": "TJP", "date": "2099-02-01"},
                ],
            )
        st_err = main_mod.job_status(jid_err)
        self.assertEqual(st_err["status"], "done")
        self.assertEqual(st_err["result"]["TN1|BJP|SHH|2099-02-01"]["ticket_updated"], "2099-02-01 10:30")
        self.assertIn("余票请求失败：网络超时", st_err["result"]["TN2|BJP|TJP|2099-02-01"]["error"])

        # 6) 验证非法剪枝参数在接口层被拦截并返回 400
        with self.assertRaises(main_mod.HTTPException) as ctx_p:
            main_mod.transfers("北京", "上海", "2026-11-20", prune_level="bad_level")
        self.assertEqual(ctx_p.exception.status_code, 400)
        with self.assertRaises(main_mod.HTTPException) as ctx_t:
            main_mod.start_transfers(
                main_mod.TransferSearchReq(from_station="北京", to_station="上海", date="2026-11-20", max_total_min=10)
            )
        self.assertEqual(ctx_t.exception.status_code, 400)

    def test_search_sub_progress_and_large_timetable_index(self):
        import time
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("BJP", "北京", "bj", "bj", "北京"),
                    ("M01", "中一", "zy", "zy", "中一市"),
                    ("M02", "中二", "ze", "ze", "中二市"),
                    ("SHH", "上海", "sh", "sh", "上海"),
                    ("X01", "旁站甲", "pxa", "pxa", "旁甲市"),
                    ("X02", "旁站乙", "pxb", "pxb", "旁乙市"),
                ],
            )
            rows = [
                ("L1", "G101", "2026-11-20", 1, "北京", "BJP", "----", "08:00"),
                ("L1", "G101", "2026-11-20", 2, "中一", "M01", "09:00", "09:05"),
                ("L2", "G102", "2026-11-20", 1, "中一", "M01", "----", "09:40"),
                ("L2", "G102", "2026-11-20", 2, "中二", "M02", "10:40", "10:45"),
                ("L3", "G103", "2026-11-20", 1, "中二", "M02", "----", "11:20"),
                ("L3", "G103", "2026-11-20", 2, "上海", "SHH", "12:30", "12:30"),
            ]
            # 构造 1,500 趟不经过终点或旁路车次，检验倒排索引优化与子进度回调（避免全量下 O(N^2) 卡死）
            for i in range(1500):
                tn = f"NOISE_{i:04d}"
                cd = f"K{1000 + i}"
                if i < 60:
                    # 部分从北京始发但不到上海的列车，确保触发外层匹配并需走索引过滤
                    rows.append((tn, cd, "2026-11-20", 1, "北京", "BJP", "----", "07:00"))
                    rows.append((tn, cd, "2026-11-20", 2, "旁站甲", "X01", "08:00", "08:00"))
                else:
                    rows.append((tn, cd, "2026-11-20", 1, "旁站甲", "X01", "----", "08:00"))
                    rows.append((tn, cd, "2026-11-20", 2, "旁站乙", "X02", "09:30", "09:30"))
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                rows,
            )

        prog_steps, sub_steps = [], []
        t0 = time.monotonic()
        sr = transfer.search(
            "北京", "上海", "2026-11-20",
            min_wait=30, max_wait=120, max_legs=3, expand_city=False,
            progress_cb=lambda d, tot, m: prog_steps.append((d, tot, m)),
            sub_cb=lambda sd, st, m: sub_steps.append((sd, st, m)),
        )
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 5.0, f"全量索引搜索耗时过长: {elapsed:.2f}s")
        self.assertEqual(len(sr["transfers"]), 1)
        self.assertEqual([l["train"] for l in sr["transfers"][0]["legs"]], ["G101", "G102", "G103"])
        self.assertTrue(any("计算时刻表直达/换乘" in m for _, _, m in sub_steps))
        self.assertTrue(any("多程 BFS" in m or "构建多程路网" in m for _, _, m in sub_steps))
        for sd, st, _ in sub_steps:
            self.assertGreaterEqual(sd, 0)
            self.assertGreater(st, 0)
            self.assertLessEqual(sd, st)

        # 验证 _transfer_search_job 正确维护与重置 sub_done / sub_total
        req = main_mod.TransferSearchReq(from_station="北京", to_station="上海", date="2026-11-20", max_legs=3, expand_city=False)
        jid, ev = main_mod._create_job({"status": "running", "phase": "search", "done": 0, "total": 7, "sub_done": 0, "sub_total": 0, "current": "", "errors": [], "result": {}})
        main_mod._transfer_search_job(jid, ev, req)
        st_job = main_mod.job_status(jid)
        self.assertEqual(st_job["status"], "done")
        self.assertEqual(st_job["sub_done"], 0)
        self.assertEqual(st_job["sub_total"], 0)
        self.assertEqual(len(st_job["result"]["transfers"]), 1)


class TestStdlibHTTPServer(TempDBTestCase):
    def test_http_routes_multipart_and_nested_models(self):
        import json
        import threading
        import time
        import urllib.error
        import urllib.request
        from app import server as server_mod

        srv = server_mod.create_server("127.0.0.1", 0)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        base = f"http://127.0.0.1:{port}"

        def req(method, path, body=None, headers=None):
            h = dict(headers or {})
            data = body
            if isinstance(body, (dict, list)):
                data = json.dumps(body, ensure_ascii=False).encode("utf-8")
                h.setdefault("Content-Type", "application/json")
            r = urllib.request.Request(base + path, data=data, headers=h, method=method)
            try:
                with urllib.request.urlopen(r, timeout=5) as resp:
                    return resp.status, resp.read()
            except urllib.error.HTTPError as e:
                try:
                    return e.code, e.read()
                finally:
                    e.close()

        try:
            # 1) 首页与统计接口
            st, raw = req("GET", "/")
            self.assertEqual(st, 200)
            self.assertIn("中国铁路12306 · 智能中转", raw.decode("utf-8"))

            st, raw = req("GET", "/api/stats")
            self.assertEqual(st, 200)
            stats = json.loads(raw)
            self.assertIn("stations", stats)

            # 2) multipart/form-data 文件导入站点并校验入库
            boundary = "----TestBoundary123"
            stations_js = "var station_names ='@bjp|北京|BJP|beijing|bj|0|0357|北京|||@shh|上海|SHH|shanghai|sh|1|0712|上海|||';".encode("utf-8")
            mp_body = (
                f"--{boundary}\r\n"
                f"Content-Disposition: form-data; name=\"api_type\"\r\n\r\n"
                f"stations\r\n"
                f"--{boundary}\r\n"
                f"Content-Disposition: form-data; name=\"file\"; filename=\"station_name.js\"\r\n"
                f"Content-Type: application/javascript\r\n\r\n"
            ).encode("utf-8") + stations_js + f"\r\n--{boundary}--\r\n".encode("utf-8")
            st, raw = req("POST", "/api/import/file", body=mp_body, headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
            self.assertEqual(st, 200, raw.decode("utf-8", errors="replace"))
            self.assertGreaterEqual(json.loads(raw)["saved"], 2)

            # 3) 异步换乘搜索与参数校验（含 0 分钟参数不回退默认值 + 400 错误校验）
            st, raw = req("POST", "/api/transfers/start", {
                "from_station": "北京", "to_station": "上海", "date": "2026-11-20",
                "min_wait": 0, "cross_extra": 0,
                "max_legs": 2, "expand_city": False, "prune_level": "strict",
            })
            self.assertEqual(st, 200)
            jid = json.loads(raw)["job_id"]
            for _ in range(40):
                st_j, raw_j = req("GET", f"/api/jobs/{jid}")
                self.assertEqual(st_j, 200)
                jobj = json.loads(raw_j)
                if jobj.get("status") != "running":
                    break
                time.sleep(0.05)
            self.assertEqual(jobj["status"], "done")
            # 3b) HTTP 换乘默认带返回上限（两段枚举不设限会返回数十万条），且给出截断前命中数
            res = jobj["result"]
            self.assertIn("direct_total", res)
            self.assertIn("transfers_total", res)
            self.assertLessEqual(len(res["direct"]) + len(res["transfers"]), 1000)
            self.assertEqual(jobj["result"]["max_legs"], 2)

            st_bad, _ = req("POST", "/api/transfers/start", {
                "from_station": "北京", "to_station": "上海", "date": "2026-11-20", "prune_level": "invalid"
            })
            self.assertEqual(st_bad, 400)

            # 4) 嵌套 BaseModel (list[PlanLeg]) 校验
            with mock.patch("app.main.crawler.crawl_tickets"):
                st_p, raw_p = req("POST", "/api/plan_tickets", {
                    "legs": [{"train_no": "T1", "train": "G1", "date": "2099-01-01", "from_telecode": "BJP", "to_telecode": "SHH"}]
                })
                self.assertEqual(st_p, 200)
                self.assertEqual(json.loads(raw_p)["legs"], 1)

            # 5) DELETE 清理缓存路由
            st_d, raw_d = req("DELETE", "/api/cache?before_date=2099-01-01&include_raw=false")
            self.assertEqual(st_d, 200)
            self.assertIn("deleted", json.loads(raw_d))

            # 5b) 缺省 before_date 必须拒绝，否则 db.clear_cache(None) 会全表删光已爬数据
            st_all, _ = req("DELETE", "/api/cache")
            self.assertEqual(st_all, 400)
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=5)


class TestStrictPruningEnhancements(TempDBTestCase):
    def test_8h_detour_floor_price_safety_dominance_and_dual_frontier(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("XKS", "厦门北", "xmb", "xmb", "厦门"),
                    ("FZS", "福州", "fz", "fz", "福州"),
                    ("SHS", "三明北", "smb", "smb", "三明"),
                    ("YPS", "延平", "yp", "yp", "南平"),
                    ("NOS", "南平市", "nps", "nps", "南平"),
                ],
            )
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    # 最快高铁（福州中转）：G3756 07:18 -> 08:40 + G1698 08:44 -> 09:46（148分钟，仅4分钟极短换乘）
                    ("T_G3756", "G3756", "2026-11-21", 1, "厦门北", "XKS", "----", "07:18"),
                    ("T_G3756", "G3756", "2026-11-21", 2, "福州", "FZS", "08:40", "08:40"),
                    ("T_G1698", "G1698", "2026-11-21", 1, "福州", "FZS", "----", "08:44"),
                    ("T_G1698", "G1698", "2026-11-21", 2, "南平市", "NOS", "09:46", "09:46"),
                    # 同福州中转的稳妥方案：G3750 07:10 -> 08:30 + G1700 09:15 -> 10:20（会被更晚发车的 G3756+G1700 35分钟稳妥方案合法支配）
                    ("T_G3750", "G3750", "2026-11-21", 1, "厦门北", "XKS", "----", "07:10"),
                    ("T_G3750", "G3750", "2026-11-21", 2, "福州", "FZS", "08:30", "08:30"),
                    ("T_G1700", "G1700", "2026-11-21", 1, "福州", "FZS", "----", "09:15"),
                    ("T_G1700", "G1700", "2026-11-21", 2, "南平市", "NOS", "10:20", "10:20"),
                    # 同福州中转的低价动车方案（早发晚到但便宜一半，绝不能被 G3756+G1700 支配）
                    ("T_D375", "D375", "2026-11-21", 1, "厦门北", "XKS", "----", "07:12"),
                    ("T_D375", "D375", "2026-11-21", 2, "福州", "FZS", "08:32", "08:32"),
                    ("T_D170", "D170", "2026-11-21", 1, "福州", "FZS", "----", "09:15"),
                    ("T_D170", "D170", "2026-11-21", 2, "南平市", "NOS", "10:30", "10:30"),
                    # 同福州中转既更慢又更贵的冗余高铁：G3748 07:05 -> 08:30 + G1702 09:15 -> 10:35（应被 G3756+G1700 支配）
                    ("T_G3748", "G3748", "2026-11-21", 1, "厦门北", "XKS", "----", "07:05"),
                    ("T_G3748", "G3748", "2026-11-21", 2, "福州", "FZS", "08:30", "08:30"),
                    ("T_G1702", "G1702", "2026-11-21", 1, "福州", "FZS", "----", "09:15"),
                    ("T_G1702", "G1702", "2026-11-21", 2, "南平市", "NOS", "10:35", "10:35"),
                    # 3 程高价高速快线占满三明北早到达槽位（验证 frontier_k=2 时不会把 Z126 挤出）
                    ("T_GF1", "G101", "2026-11-21", 1, "厦门北", "XKS", "----", "07:30"),
                    ("T_GF1", "G101", "2026-11-21", 2, "三明北", "SHS", "09:00", "09:00"),
                    ("T_GF2", "G102", "2026-11-21", 1, "厦门北", "XKS", "----", "07:40"),
                    ("T_GF2", "G102", "2026-11-21", 2, "三明北", "SHS", "09:10", "09:10"),
                    ("T_GF3", "G103", "2026-11-21", 1, "厦门北", "XKS", "----", "07:50"),
                    ("T_GF3", "G103", "2026-11-21", 2, "三明北", "SHS", "09:20", "09:20"),
                    # 用户案例同款 3 程低价普速接动车（6小时56分=416分 <= 480分8小时保底，且到达三明北最晚但最便宜）：
                    ("T_Z126", "Z126", "2026-11-21", 1, "厦门北", "XKS", "----", "07:25"),
                    ("T_Z126", "Z126", "2026-11-21", 2, "三明北", "SHS", "10:08", "10:08"),
                    ("T_D6318", "D6318", "2026-11-21", 1, "三明北", "SHS", "----", "12:22"),
                    ("T_D6318", "D6318", "2026-11-21", 2, "延平", "YPS", "12:51", "12:51"),
                    ("T_D2352", "D2352", "2026-11-21", 1, "延平", "YPS", "----", "13:39"),
                    ("T_D2352", "D2352", "2026-11-21", 2, "南平市", "NOS", "14:21", "14:21"),
                    # 超出 8 小时保底上限（9小时30分=570分 > 480分）的超慢绕行，应记入 detour 剪枝
                    ("T_SLOW1", "K901", "2026-11-21", 1, "厦门北", "XKS", "----", "06:00"),
                    ("T_SLOW1", "K901", "2026-11-21", 2, "福州", "FZS", "11:00", "11:00"),
                    ("T_SLOW2", "K902", "2026-11-21", 1, "福州", "FZS", "----", "11:30"),
                    ("T_SLOW2", "K902", "2026-11-21", 2, "南平市", "NOS", "15:30", "15:30"),
                ],
            )
            conn.executemany(
                "INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,to_station_no,seat_type,seat_name,price) VALUES(?,?,?,?,?,?,?,?)",
                [
                    ("T_G3756", "G3756", "2026-11-21", "01", "02", "ze", "二等座", 140.0),
                    ("T_G1698", "G1698", "2026-11-21", "01", "02", "ze", "二等座", 110.0),
                    ("T_G3750", "G3750", "2026-11-21", "01", "02", "ze", "二等座", 140.0),
                    ("T_G1700", "G1700", "2026-11-21", "01", "02", "ze", "二等座", 110.0),
                    ("T_D375", "D375", "2026-11-21", "01", "02", "ze", "二等座", 70.0),
                    ("T_D170", "D170", "2026-11-21", "01", "02", "ze", "二等座", 55.0),
                    ("T_G3748", "G3748", "2026-11-21", "01", "02", "ze", "二等座", 150.0),
                    ("T_G1702", "G1702", "2026-11-21", "01", "02", "ze", "二等座", 120.0),
                    ("T_GF1", "G101", "2026-11-21", "01", "02", "ze", "二等座", 160.0),
                    ("T_GF2", "G102", "2026-11-21", "01", "02", "ze", "二等座", 160.0),
                    ("T_GF3", "G103", "2026-11-21", "01", "02", "ze", "二等座", 160.0),
                    ("T_Z126", "Z126", "2026-11-21", "01", "02", "yz", "硬座", 50.5),
                    ("T_D6318", "D6318", "2026-11-21", "01", "02", "ze", "二等座", 22.0),
                    ("T_D2352", "D2352", "2026-11-21", "01", "02", "ze", "二等座", 32.0),
                ],
            )

        res = transfer.search(
            "厦门北", "南平市", "2026-11-21",
            min_wait=0, max_wait=180, max_legs=3,
            frontier_k=2, prune_level="strict",
            max_total_min=1440, detour_ratio=2.0, prune_dominated=True,
        )
        chains = [tuple(l["train"] for l in p["legs"]) for p in res["transfers"]]
        # 1) 8小时保底生效（148*2=296 -> 保底 480 分）且 570分慢车被计入 detour 统计
        self.assertEqual(res["prune_config"]["detour_limit_min"], 480)
        self.assertGreater(res["prune_stats"]["detour"], 0)
        self.assertNotIn(("K901", "K902"), chains)
        # 2) 多程束宽=2 同时保留最便宜支线 Z126，416分的 Z126+D6318+D2352 在严格模式下成功保留
        self.assertIn(("Z126", "D6318", "D2352"), chains)
        # 3) 4分钟高风险换乘(G3756+G1698)不支配35分钟稳妥换乘(G3756+G1700)，高价快车也不支配同站低价动车(D375+D170)；
        #    而更贵且更慢的冗余同站方案(G3748+G1702)仍被支配剪除
        self.assertIn(("G3756", "G1698"), chains)
        self.assertIn(("G3756", "G1700"), chains)
        self.assertIn(("D375", "D170"), chains)
        self.assertNotIn(("G3748", "G1702"), chains)
        self.assertGreater(res["prune_stats"]["dominated"], 0)


class TestInMemoryCacheAndBatching(TempDBTestCase):
    def test_memory_cache_hit_and_invalidation(self):
        import sqlite3
        from concurrent.futures import ThreadPoolExecutor

        transfer.invalidate_cache()
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("XKS", "厦门北", "xiamenbei", "xmb", "厦门"),
                    ("FZS", "福州", "fuzhou", "fz", "福州"),
                    ("NOS", "南平市", "nanpingshi", "nps", "南平"),
                ],
            )
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("T1", "G1", "2026-11-21", 1, "厦门北", "XKS", "----", "08:00"),
                    ("T1", "G1", "2026-11-21", 2, "福州", "FZS", "09:20", "09:20"),
                    ("T2", "G2", "2026-11-21", 1, "福州", "FZS", "----", "10:00"),
                    ("T2", "G2", "2026-11-21", 2, "南平市", "NOS", "11:00", "11:00"),
                ],
            )
        # 刷出一次检查点后，确认单线程只读 close_conn() 后下一次搜索仍命中内存缓存
        db.close_conn()
        r0 = transfer.search("厦门北", "南平市", "2026-11-21", max_legs=2)
        self.assertFalse(r0["cache_hit"])
        db.close_conn()
        r0_hit = transfer.search("厦门北", "南平市", "2026-11-21", max_legs=2)
        self.assertTrue(r0_hit["cache_hit"])
        db.close_conn()
        transfer.invalidate_cache()

        # 1) 并发冷启动检索应安全完成
        def search_worker():
            try:
                return transfer.search("厦门北", "南平市", "2026-11-21", max_legs=2)
            finally:
                db.close_conn()

        with ThreadPoolExecutor(max_workers=3) as pool:
            futs = [pool.submit(search_worker) for _ in range(3)]
            results = [f.result() for f in futs]
        db.close_conn()
        for r in results:
            self.assertEqual([tuple(l["train"] for l in p["legs"]) for p in r["transfers"]], [("G1", "G2")])

        # 2) 新线程（新 SQLite 连接）热命中内存缓存（含 3 程复用 services_all）
        r_warm = transfer.search("厦门北", "南平市", "2026-11-21", max_legs=3)
        self.assertTrue(r_warm["cache_hit"])
        db.close_conn()
        r_warm2 = transfer.search("厦门北", "南平市", "2026-11-21", max_legs=2)
        self.assertTrue(r_warm2["cache_hit"])

        # 3) 进程内写入后缓存自动失效并立即可见新直达车次
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("T3", "G3", "2026-11-21", 1, "厦门北", "XKS", "----", "08:30"),
                    ("T3", "G3", "2026-11-21", 2, "南平市", "NOS", "10:10", "10:10"),
                ],
            )
        r_after_tx = transfer.search("厦门北", "南平市", "2026-11-21", max_legs=2)
        self.assertFalse(r_after_tx["cache_hit"])
        self.assertEqual([p["legs"][0]["train"] for p in r_after_tx["direct"]], ["G3"])

        r_warm3 = transfer.search("厦门北", "南平市", "2026-11-21", max_legs=2)
        self.assertTrue(r_warm3["cache_hit"])
        db.close_conn()

        # 4) 模拟外部独立进程（如 crawl_nationwide.py）直接写库，应能通过文件变更感知失效并刷新
        ext = sqlite3.connect(db.DB_PATH, timeout=30)
        try:
            ext.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("T4", "G4", "2026-11-21", 1, "厦门北", "XKS", "----", "09:00"),
                    ("T4", "G4", "2026-11-21", 2, "南平市", "NOS", "10:30", "10:30"),
                ],
            )
            ext.commit()
        finally:
            ext.close()
        r_after_ext = transfer.search("厦门北", "南平市", "2026-11-21", max_legs=2)
        self.assertFalse(r_after_ext["cache_hit"])
        self.assertEqual({p["legs"][0]["train"] for p in r_after_ext["direct"]}, {"G3", "G4"})


class TestAuditFixesAndIncludeModes(TempDBTestCase):
    def _seed_stations(self, items):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode, name, pinyin, short, city) VALUES(?,?,?,?,?)",
                items,
            )

    def test_cross_midnight_timetable_screen_and_terminal_quirk(self):
        self._seed_stations([
            ("AAA", "甲站", "jz", "jz", "甲市"),
            ("MID", "夜转站", "yzz", "yzz", "夜市"),
            ("BBB", "乙站", "yz", "yz", "乙市"),
        ])
        with db.tx() as conn:
            # 1) 时刻表在 夜转站 23:55 到达、00:05 发车：到达应在 Day0，发车应在 Day1
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("TT_MID", "K100", "2026-11-20", 1, "甲站", "AAA", "----", "20:00"),
                    ("TT_MID", "K100", "2026-11-20", 2, "夜转站", "MID", "23:55", "00:05"),
                    ("TT_MID", "K100", "2026-11-20", 3, "乙站", "BBB", "04:05", "04:05"),
                ],
            )
            # 2) 大屏缺 day_diff 时的 23:55/00:05 午夜跨天（应回退 arr） + 终到站 13:06/13:00 小幅倒挂（不应回退 1440）
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,arrive_day_diff,start_day_diff,
                     start_station_name,start_station_telecode,end_station_name,end_station_telecode)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    ("AAA", "甲站", "2026-11-20", "Z88", "SCR_M", "2026-11-20", "2026-11-20", 1, "----", "20:00", None, None, "甲站", "AAA", "乙站", "BBB"),
                    ("MID", "夜转站", "2026-11-21", "Z88", "SCR_M", "2026-11-21", "2026-11-20", 2, "23:55", "00:05", None, None, "甲站", "AAA", "乙站", "BBB"),
                    ("BBB", "乙站", "2026-11-21", "Z88", "SCR_M", "2026-11-21", "2026-11-20", 3, "13:06", "13:00", None, None, "甲站", "AAA", "乙站", "BBB"),
                ],
            )

        res = transfer.search("甲站", "乙站", "2026-11-20", max_legs=1, expand_city=False)
        by_tn = {p["legs"][0]["train_no"]: p for p in res["direct"]}
        self.assertEqual(by_tn["TT_MID"]["total_min"], 485)
        self.assertEqual(by_tn["TT_MID"]["legs"][0]["arrive"], "2026-11-21 04:05")
        # 终到站 13:06/13:00 不应被误减 1440 分钟；次日 13:06 - 前日 20:00 = 1026 分钟
        self.assertEqual(by_tn["SCR_M"]["total_min"], 1026)

        # 验证大屏夜转站观测 arr 早于 dep（11-20 23:55 vs 11-21 00:05）
        scr_loaded = transfer._load_screen()
        obs_mid = scr_loaded[("SCR_M", "2026-11-20")]["obs"]["MID"]
        self.assertEqual(obs_mid["dep"] - obs_mid["arr"], 10)

    def test_exact_station_filtering_no_spread_and_include_or_and(self):
        from app import main as main_mod

        self._seed_stations([
            ("ORG", "起点站", "qd", "qd", "起点市"),
            ("BJP", "北京", "bj", "bj", "北京"),
            ("VNP", "北京南", "bjn", "bjn", "北京"),
            ("FZS", "福州", "fz", "fz", "福州"),
            ("FYS", "福州南", "fzn", "fzn", "福州"),
            ("NCG", "南昌", "nc", "nc", "南昌"),
            ("YPS", "延平", "yp", "yp", "南平"),
            ("NOS", "南平市", "nps", "nps", "南平"),
            ("DST", "终点站", "zd", "zd", "终点市"),
        ])
        with db.tx() as conn:
            conn.execute("UPDATE stations SET lat=26.113, lon=119.320, coord_status='verified' WHERE telecode='FZS'")
            conn.execute("UPDATE stations SET lat=26.000, lon=119.390, coord_status='verified' WHERE telecode='FYS'")
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    # 经北京(BJP)换乘 vs 经北京南(VNP)换乘
                    ("T1", "G1", "2026-11-20", 1, "起点站", "ORG", "----", "08:00"),
                    ("T1", "G1", "2026-11-20", 2, "北京", "BJP", "09:00", "09:00"),
                    ("T2", "G2", "2026-11-20", 1, "北京", "BJP", "----", "09:40"),
                    ("T2", "G2", "2026-11-20", 2, "终点站", "DST", "11:00", "11:00"),
                    ("T3", "G3", "2026-11-20", 1, "起点站", "ORG", "----", "08:10"),
                    ("T3", "G3", "2026-11-20", 2, "北京南", "VNP", "09:10", "09:10"),
                    ("T4", "G4", "2026-11-20", 1, "北京南", "VNP", "----", "09:50"),
                    ("T4", "G4", "2026-11-20", 2, "终点站", "DST", "11:10", "11:10"),
                    # 延平(YPS, 所属城市“南平”) 与 南平市(NOS, 所属城市“南平”)
                    ("T5", "G5", "2026-11-20", 1, "起点站", "ORG", "----", "08:20"),
                    ("T5", "G5", "2026-11-20", 2, "延平", "YPS", "09:20", "09:20"),
                    ("T6", "G6", "2026-11-20", 1, "延平", "YPS", "----", "10:00"),
                    ("T6", "G6", "2026-11-20", 2, "终点站", "DST", "11:20", "11:20"),
                    # 3 程方案（异站 福州->福州南，再经 南昌 转 终点站），以及仅过南昌的 2 程方案
                    ("TA1", "D10", "2026-11-20", 1, "起点站", "ORG", "----", "07:00"),
                    ("TA1", "D10", "2026-11-20", 2, "福州", "FZS", "08:00", "08:00"),
                    ("TA2", "D11", "2026-11-20", 1, "福州南", "FYS", "----", "09:30"),
                    ("TA2", "D11", "2026-11-20", 2, "南昌", "NCG", "11:00", "11:00"),
                    ("TA3", "D12", "2026-11-20", 1, "南昌", "NCG", "----", "11:40"),
                    ("TA3", "D12", "2026-11-20", 2, "终点站", "DST", "13:00", "13:00"),
                    ("TB1", "D20", "2026-11-20", 1, "起点站", "ORG", "----", "07:30"),
                    ("TB1", "D20", "2026-11-20", 2, "南昌", "NCG", "09:00", "09:00"),
                ],
            )

        # 1) 排除“北京南”不得扩散到“北京”，排除“南平市”不得扩散到同城“延平”
        r_exc = transfer.search(
            "起点站", "终点站", "2026-11-20",
            min_wait=30, max_wait=180, max_legs=2, expand_city=False,
            prune_level="custom", exclude_stations="北京南,南平市",
        )
        tr_stations = {tr["station"] for p in r_exc["transfers"] for tr in p["transfers"]}
        self.assertIn("北京", tr_stations)
        self.assertIn("延平", tr_stations)
        self.assertNotIn("北京南", tr_stations)

        # 2) OR 模式与 AND 模式 + 引擎 D 异站下车站“福州南”命中 include_stations
        r_or = transfer.search(
            "起点站", "终点站", "2026-11-20",
            min_wait=30, max_wait=180, max_legs=3, expand_city=False,
            prune_level="custom", include_stations="福州南,南昌", include_stations_mode="or",
        )
        or_chains = {tuple(l["train"] for l in p["legs"]) for p in r_or["transfers"]}
        self.assertIn(("D20", "D12"), or_chains)
        self.assertIn(("D10", "D11", "D12"), or_chains)

        r_and = transfer.search(
            "起点站", "终点站", "2026-11-20",
            min_wait=30, max_wait=180, max_legs=3, expand_city=False,
            prune_level="custom", include_stations="福州南,南昌", include_stations_mode="and",
        )
        and_chains = {tuple(l["train"] for l in p["legs"]) for p in r_and["transfers"]}
        self.assertEqual(and_chains, {("D10", "D11", "D12")})
        self.assertEqual(r_and["prune_config"]["include_stations_mode"], "and")

        with self.assertRaises(main_mod.HTTPException) as ctx_mode:
            main_mod.transfers("起点站", "终点站", "2026-11-20", include_stations_mode="xor")
        self.assertEqual(ctx_mode.exception.status_code, 400)

    def test_multi_leg_dedup_mid_depth_dest_and_max_legs_1(self):
        self._seed_stations([
            ("A1", "甲北", "jb", "jb", "甲市"),
            ("A2", "甲南", "jn", "jn", "甲市"),
            ("M1", "中一", "zy", "zy", "中一市"),
            ("M2", "中二", "ze", "ze", "中二市"),
            ("B1", "乙南", "yn", "yn", "乙市"),
            ("B2", "乙北", "yb", "yb", "乙市"),
        ])
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    # G10：同城停 甲北(08:00) -> 甲南(08:15) -> 中一(09:10) -> 乙南(13:00 亦可直达)
                    ("T10", "G10", "2026-11-20", 1, "甲北", "A1", "----", "08:00"),
                    ("T10", "G10", "2026-11-20", 2, "甲南", "A2", "08:12", "08:15"),
                    ("T10", "G10", "2026-11-20", 3, "中一", "M1", "09:10", "09:15"),
                    # G20：中一(09:50) -> 中二(10:50)
                    ("T20", "G20", "2026-11-20", 1, "中一", "M1", "----", "09:50"),
                    ("T20", "G20", "2026-11-20", 2, "中二", "M2", "10:50", "10:50"),
                    # G30：中二(11:30) -> 同城双终到 乙南(12:20) -> 乙北(12:40)
                    ("T30", "G30", "2026-11-20", 1, "中二", "M2", "----", "11:30"),
                    ("T30", "G30", "2026-11-20", 2, "乙南", "B1", "12:15", "12:20"),
                    ("T30", "G30", "2026-11-20", 3, "乙北", "B2", "12:40", "12:40"),
                    # G31：中二(11:35) -> 乙南(12:25) -> 之后过头折返 中一(13:10)，在 max_legs=4 (not is_last) 下必须被 loopback 剔除
                    ("T31", "G31", "2026-11-20", 1, "中二", "M2", "----", "11:35"),
                    ("T31", "G31", "2026-11-20", 2, "乙南", "B1", "12:20", "12:25"),
                    ("T31", "G31", "2026-11-20", 3, "中一", "M1", "13:10", "13:10"),
                    # 直达对比用
                    ("TD", "G99", "2026-11-20", 1, "甲北", "A1", "----", "07:00"),
                    ("TD", "G99", "2026-11-20", 2, "乙北", "B2", "10:00", "10:00"),
                ],
            )

        # 1) max_legs=4 时 depth=3 (not is_last)：必须枚举出同车 乙南/乙北 双终到、保留 甲北/甲南 双始发去重分支，并剔除过头折返 G31
        res4 = transfer.search("甲市", "乙市", "2026-11-20", min_wait=30, max_wait=120, max_legs=4, expand_city=True)
        g30_od = {(p["legs"][0]["from"], p["legs"][-1]["to"])
                  for p in res4["transfers"]
                  if tuple(l["train"] for l in p["legs"]) == ("G10", "G20", "G30")}
        self.assertEqual(g30_od, {("甲北", "乙南"), ("甲北", "乙北"), ("甲南", "乙南"), ("甲南", "乙北")})
        self.assertFalse(any("G31" in [l["train"] for l in p["legs"]] for p in res4["transfers"]))

        # 2) max_legs=1 仅直达，不生成换乘方案
        res1 = transfer.search("甲市", "乙市", "2026-11-20", max_legs=1, expand_city=True)
        self.assertEqual(len(res1["direct"]), 1)
        self.assertEqual(res1["transfers"], [])

    def test_engine_c_long_duration_engine_a_city_loop_and_price_zfill(self):
        from app import main as main_mod

        self._seed_stations([
            ("A1", "甲东", "jd", "jd", "甲市"),
            ("A2", "甲西", "jx", "jx", "甲市"),
            ("B1", "乙站", "yz", "yz", "乙市"),
            ("C1", "丙站", "bz", "bz", "丙市"),
        ])
        with db.tx() as conn:
            # 1) 引擎 C 超 24 小时余票直达（duration='28:30' -> 1710 分钟）
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                     from_station_no,to_station_no,start_time,arrive_time,duration,seats,can_web_buy)
                   VALUES('TC_LONG','Z28','2026-11-20','A1','C1','1','5','08:00','12:30','28:30','{"yz":"有"}','Y')"""
            )
            # 2) 引擎 A 城际环绕剪枝：G1 甲东(08:00)->乙站(09:00)；G2 乙站(09:40)->经甲西(10:20)->丙站(11:30)
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,
                     start_station_name,start_station_telecode,end_station_name,end_station_telecode)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    ("A1", "甲东", "2026-11-20", "G1", "TA1", "2026-11-20", "2026-11-20", 1, "----", "08:00", "甲东", "A1", "乙站", "B1"),
                    ("B1", "乙站", "2026-11-20", "G1", "TA1", "2026-11-20", "2026-11-20", 2, "09:00", "09:00", "甲东", "A1", "乙站", "B1"),
                    ("B1", "乙站", "2026-11-20", "G2", "TA2", "2026-11-20", "2026-11-20", 1, "----", "09:40", "乙站", "B1", "丙站", "C1"),
                    ("A2", "甲西", "2026-11-20", "G2", "TA2", "2026-11-20", "2026-11-20", 2, "10:15", "10:20", "乙站", "B1", "丙站", "C1"),
                    ("C1", "丙站", "2026-11-20", "G2", "TA2", "2026-11-20", "2026-11-20", 3, "11:30", "11:30", "乙站", "B1", "丙站", "C1"),
                ],
            )

        res = transfer.search("甲东", "丙站", "2026-11-20", min_wait=30, max_wait=120, max_legs=2, expand_city=False)
        z28 = [p for p in res["direct"] if p["legs"][0]["train_no"] == "TC_LONG"]
        self.assertEqual(len(z28), 1)
        self.assertEqual(z28[0]["total_min"], 1710)
        self.assertEqual(res["transfers"], [])
        self.assertGreater(res["prune_stats"]["city_loop"], 0)

        # 3) importer 价格站序零填充（非空 "1"->"01"，空串保持 ""）+ _route_job zfill 查重跳过已缓存票价
        importer.ingest(
            json.dumps({"data": {"liveBeijing": False, "OT": [], "O": "300.0"}}),
            "price",
            ctx={"train_no": "TC_LONG", "station_train_code": "Z28", "date": "2026-11-20",
                 "from_station_no": "1", "to_station_no": "5"},
            source="test",
        )
        importer.ingest(
            json.dumps({"data": {"O": "100.0"}}),
            "price",
            ctx={"train_no": "TC_EMPTY", "date": "2026-11-20", "from_station_no": "", "to_station_no": ""},
            source="test",
        )
        p_rows = db.rows("SELECT from_station_no, to_station_no FROM prices WHERE train_no='TC_LONG'")
        self.assertEqual((p_rows[0]["from_station_no"], p_rows[0]["to_station_no"]), ("01", "05"))
        pe_rows = db.rows("SELECT from_station_no, to_station_no FROM prices WHERE train_no='TC_EMPTY'")
        self.assertEqual((pe_rows[0]["from_station_no"], pe_rows[0]["to_station_no"]), ("", ""))

        jid, ev = main_mod._create_job({"status": "running", "done": 0, "total": 0, "phase": "init",
                                       "current": "", "truncated": 0, "log": [], "errors": [], "result": {}})
        with mock.patch.object(main_mod.crawler, "crawl_station_trains"), \
             mock.patch.object(main_mod.crawler, "crawl_timetable"), \
             mock.patch.object(main_mod.crawler, "crawl_tickets"), \
             mock.patch.object(main_mod.crawler, "crawl_price") as m_cp:
            main_mod._route_job(jid, ev, "甲东", "丙站", "2026-11-20", True)
            m_cp.assert_not_called()

    def test_unbounded_hub_narrowing_engine_d_guards_and_post_filter(self):
        from app import main as main_mod

        self._seed_stations([
            ("ORG", "起点站", "qd", "qd", "起点市"),
            ("BJS", "北京", "bj", "bj", "北京"),
            ("VNP", "北京南", "bjn", "bjn", "北京"),
            ("TJP", "天津", "tj", "tj", "天津"),
            ("JNK", "济南", "jn", "jn", "济南"),
            ("NCG", "南昌", "nc", "nc", "南昌"),
            ("XHZ", "小站", "xz", "xz", "小市"),
            ("DST", "终点站", "zd", "zd", "终点市"),
        ])
        with db.tx() as conn:
            # 1) 测试城内中转同城空转跳过但不阻断后续出城（起点->北京 -> 北京南 -> 济南 -> 终点站）
            #    以及超过48h(50h)的多程车次验证 unbounded(0=不限) 不回退到 48h
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("L1", "G10", "2026-11-20", 1, "起点站", "ORG", "----", "08:00"),
                    ("L1", "G10", "2026-11-20", 2, "北京", "BJS", "09:00", "09:00"),
                    # L2 同城先停 北京 再停 北京南，之后出城到 济南：应跳过 北京南 换乘落点，但放行 济南
                    ("L2", "G20", "2026-11-20", 1, "北京", "BJS", "----", "09:40"),
                    ("L2", "G20", "2026-11-20", 2, "北京南", "VNP", "09:55", "10:00"),
                    ("L2", "G20", "2026-11-20", 3, "济南", "JNK", "11:30", "11:30"),
                    # 若误在 北京南 换乘可接 D21->终点站，应被 intra-city 规则剪除
                    ("L2_BAD", "D21", "2026-11-20", 1, "北京南", "VNP", "----", "10:35"),
                    ("L2_BAD", "D21", "2026-11-20", 2, "终点站", "DST", "12:00", "12:00"),
                    ("L3", "G30", "2026-11-20", 1, "济南", "JNK", "----", "12:10"),
                    ("L3", "G30", "2026-11-20", 2, "终点站", "DST", "13:30", "13:30"),
                    # L_DUR0: 零耗时脏数据（09:00 -> 09:00），在 3 程引擎应被 dur<=0 防护忽略
                    ("L_DUR0", "K99", "2026-11-20", 1, "济南", "JNK", "----", "12:15"),
                    ("L_DUR0", "K99", "2026-11-20", 2, "终点站", "DST", "12:15", "12:15"),
                    # 2) 超 48 小时慢车链（总历时约 51 小时 > 2880m，仅 unbounded 与 relaxed(96h) 保留，balanced(48h) 剪除）
                    #    注：走“小站 -> 南昌 -> 终点站”3 程
                    ("SL1", "K101", "2026-11-20", 1, "起点站", "ORG", "----", "06:00"),
                    ("SL1", "K101", "2026-11-20", 2, "小站", "XHZ", "18:00", "18:00"),
                    ("SL2", "K102", "2026-11-20", 1, "小站", "XHZ", "----", "19:00"),
                    ("SL2", "K102", "2026-11-20", 2, "起点前", "PRE", "23:00", "23:10"),
                    ("SL2", "K102", "2026-11-20", 3, "南昌", "NCG", "07:00", "07:00"),
                    ("SL3", "K103", "2026-11-20", 1, "南昌", "NCG", "----", "07:40"),
                    ("SL3", "K103", "2026-11-20", 2, "中继", "ZJB", "23:55", "00:05"),
                    ("SL3", "K103", "2026-11-20", 3, "终点站", "DST", "09:00", "09:00"),
                ],
            )
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("PRE", "起点前", "qdq", "qdq", "前市"), ("ZJB", "中继", "zj", "zj", "中市")],
            )
            # 大屏 A：起点站->小站(XHZ)->终点站 与 起点站->南昌(NCG)->终点站（验证引擎 A 的 hub_only 裁剪）
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,arrive_time,start_time,
                     start_station_name,start_station_telecode,end_station_name,end_station_telecode)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    ("ORG", "起点站", "2026-11-20", "D50", "SA1", "2026-11-20", "2026-11-20", 1, "----", "08:00", "起点站", "ORG", "小站", "XHZ"),
                    ("XHZ", "小站", "2026-11-20", "D50", "SA1", "2026-11-20", "2026-11-20", 2, "09:00", "09:00", "起点站", "ORG", "小站", "XHZ"),
                    ("XHZ", "小站", "2026-11-20", "D51", "SA2", "2026-11-20", "2026-11-20", 1, "----", "09:40", "小站", "XHZ", "终点站", "DST"),
                    ("DST", "终点站", "2026-11-20", "D51", "SA2", "2026-11-20", "2026-11-20", 2, "10:40", "10:40", "小站", "XHZ", "终点站", "DST"),
                    ("ORG", "起点站", "2026-11-20", "G60", "SA3", "2026-11-20", "2026-11-20", 1, "----", "08:10", "起点站", "ORG", "南昌", "NCG"),
                    ("NCG", "南昌", "2026-11-20", "G60", "SA3", "2026-11-20", "2026-11-20", 2, "09:10", "09:10", "起点站", "ORG", "南昌", "NCG"),
                    ("NCG", "南昌", "2026-11-20", "G61", "SA4", "2026-11-20", "2026-11-20", 1, "----", "09:50", "南昌", "NCG", "终点站", "DST"),
                    ("DST", "终点站", "2026-11-20", "G61", "SA4", "2026-11-20", "2026-11-20", 2, "10:50", "10:50", "南昌", "NCG", "终点站", "DST"),
                ],
            )

        # 1) balanced (48h=2880m) 会剪掉 51h 的 K101+K102+K103，同时放行 G10+G20+G30（跳过北京南、不留K99零耗时）
        r_bal = transfer.search("起点站", "终点站", "2026-11-20", min_wait=30, max_wait=120, max_legs=3, prune_level="balanced", expand_city=False)
        bal_chains = {tuple(l["train"] for l in p["legs"]) for p in r_bal["transfers"]}
        self.assertIn(("G10", "G20", "G30"), bal_chains)
        self.assertNotIn(("G10", "G20", "D21"), bal_chains)
        self.assertNotIn(("G10", "G20", "K99"), bal_chains)
        self.assertNotIn(("K101", "K102", "K103"), bal_chains)
        self.assertIn("station_cities", r_bal)
        self.assertIn("city_suffix_stations", r_bal)

        # 2) unbounded (frontier_k=0, max_total_min=0) 不触发 48h 剪枝，K101+K102+K103 保留
        r_unb = transfer.search("起点站", "终点站", "2026-11-20", min_wait=30, max_wait=120, max_legs=3, prune_level="unbounded", expand_city=False)
        unb_chains = {tuple(l["train"] for l in p["legs"]) for p in r_unb["transfers"]}
        self.assertIn(("K101", "K102", "K103"), unb_chains)
        self.assertEqual(r_unb["prune_config"]["frontier_k"], 0)
        self.assertEqual(r_unb["prune_config"]["max_total_min"], 0)

        # 3) hub_only=True 默认省会大枢纽：引擎 A 仅保留 南昌(G60+G61)，引擎 D 仅保留 北京+济南(G10+G20+G30)
        #    并跳过非枢纽“小站”相关的 2 程与 3 程换乘
        r_hub = transfer.search("起点站", "终点站", "2026-11-20", min_wait=30, max_wait=120, max_legs=3,
                                prune_level="unbounded", hub_only=True, expand_city=False)
        hub_chains = {tuple(l["train"] for l in p["legs"]) for p in r_hub["transfers"]}
        self.assertIn(("G60", "G61"), hub_chains)
        self.assertIn(("G10", "G20", "G30"), hub_chains)
        self.assertNotIn(("D50", "D51"), hub_chains)
        self.assertNotIn(("K101", "K102", "K103"), hub_chains)
        self.assertGreater(r_hub["prune_stats"]["hub_filter"], 0)

        # 自定义枢纽列表增删（只保留 北京,济南 且禁异站 -> 连 南昌 与 北京->北京南 也被排除，仅剩 G10+G20+G30）
        r_custom_hub = transfer.search("起点站", "终点站", "2026-11-20", min_wait=30, max_wait=120, max_legs=3,
                                       hub_only=True, hub_stations="北京,济南", allow_cross_station=False, expand_city=False)
        self.assertEqual({tuple(l["train"] for l in p["legs"]) for p in r_custom_hub["transfers"]},
                         {("G10", "G20", "G30")})

        # 4) 独立后置过滤 filter_plans()：无需重跑 search 即可按车型头和换乘站过滤
        post_g = transfer.filter_plans(r_unb["transfers"], allow_prefixes="G")
        self.assertEqual({tuple(l["train"] for l in p["legs"]) for p in post_g},
                         {("G60", "G61"), ("G10", "G20", "G30")})
        post_and = transfer.filter_plans(r_unb["transfers"], include_stations="北京,济南", include_stations_mode="and")
        self.assertEqual({tuple(l["train"] for l in p["legs"]) for p in post_and},
                         {("G10", "G20", "G30")})

        # 5) /api/hubs 与接口参数 unbounded(0) 支持
        hubs_res = main_mod.hubs()
        self.assertIn("北京", hubs_res["hubs"])
        self.assertIn("三明北", hubs_res["hubs"])
        api_res = main_mod.transfers("起点站", "终点站", "2026-11-20", max_legs=3,
                                     prune_level="unbounded", frontier_k=0, max_total_min=0,
                                     hub_only=True, hub_stations="南昌", expand_city=False)
        self.assertEqual([tuple(l["train"] for l in p["legs"]) for p in api_res["transfers"]],
                         [("G60", "G61")])


class TestNationwideTimetablesAndTicketsAPI(TempDBTestCase):
    def _make_import_source(self):
        import sqlite3

        path = Path(self._tmp.name) / "source.db"
        conn = sqlite3.connect(path)
        conn.executescript(db.SCHEMA)
        conn.execute(
            "INSERT INTO raw_payloads(id,api_type,params,source,fetched_at,payload) VALUES(10,'station_screen','{}','test','2026-11-20T10:00:00','{}')"
        )
        conn.execute(
            "INSERT INTO station_screen_coverage(station_telecode,service_date,status,fetched_at,raw_id) VALUES('AAA','2026-11-20','ok','2026-11-20T10:00:00',10)"
        )
        conn.executemany(
            "INSERT INTO stations(telecode,name,pinyin,short,city,lat,lon,coord_status) VALUES(?,?,?,?,?,?,?,?)",
            [("AAA", "导入甲", "drj", "drj", "甲市", 2.0, 2.0, "missing"),
             ("BBB", "导入乙", "dry", "dry", "乙市", 3.0, 3.0, "ok")],
        )
        conn.execute(
            "INSERT INTO rail_transit_stops(name,city,transit_zone_id,mode,lat,lon,grid_key,source) VALUES('地铁站','甲市','导入区','subway',1.0,1.0,'g','source')"
        )
        conn.execute(
            """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                 station_train_date,start_train_date,station_no,raw_id)
               VALUES('AAA','导入甲','G2','TN9','2026-11-20','2026-11-20',1,10)"""
        )
        conn.execute(
            """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled,raw_id)
               VALUES('TN9','G2','2026-11-20',1,'导入甲','AAA','----','08:00',1,10)"""
        )
        conn.execute(
            """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                 from_station_no,to_station_no,seats,can_web_buy,raw_id)
               VALUES('TN9','G2','2026-11-20','AAA','BBB','01','02','{"ze":"有"}','Y',10)"""
        )
        conn.execute(
            """INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,to_station_no,seat_type,seat_name,price,raw_id)
               VALUES('TN9','G2','2026-11-20','01','02','ze','二等座',100.0,10)"""
        )
        conn.commit()
        conn.close()
        return path

    def test_rail_db_replace_preserves_rules_and_manual_station_fields(self):
        from app import db_import

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city,lat,lon,coord_status,coord_source,transfer_facility_source) VALUES(?,?,?,?,?,?,?,?,?,?)",
                [("AAA", "本地甲", "bdj", "bdj", "甲市", 1.0, 1.0, "verified", "manual", "manual"),
                 ("CCC", "本地丙", "bdb", "bdb", "丙市", 4.0, 4.0, "ok", "", ""),
                 ("DDD", "本地丁", "bdc", "bdc", "丁市", 5.0, 5.0, "verified", "manual", "")],
            )
            conn.execute("INSERT INTO transfer_groups(name,note) VALUES('本地组','保留')")
        source = self._make_import_source()
        result = db_import.import_db(source, "replace")
        self.assertTrue(Path(result["backup"]).is_file())
        rows = {r["telecode"]: r for r in db.rows("SELECT * FROM stations")}
        self.assertEqual(set(rows), {"AAA", "BBB", "DDD"})
        self.assertEqual(rows["DDD"]["name"], "本地丁")
        self.assertEqual(rows["AAA"]["name"], "导入甲")
        self.assertEqual(rows["AAA"]["lat"], 1.0)
        self.assertEqual(rows["AAA"]["transfer_facility_source"], "manual")
        self.assertEqual(db.rows("SELECT name FROM transfer_groups")[0]["name"], "本地组")
        self.assertEqual(db.rows("SELECT id FROM raw_payloads")[0]["id"], 10)

    def test_rail_db_merge_replaces_snapshots_and_remaps_raw_ids(self):
        from app import db_import

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("AAA", "本地甲", "bdj", "bdj", "甲市"), ("CCC", "本地丙", "bdb", "bdb", "丙市")],
            )
            conn.execute("INSERT INTO transfer_groups(name,note) VALUES('本地组','保留')")
            conn.execute(
                "INSERT INTO rail_transit_stops(name,city,transit_zone_id,mode,lat,lon,grid_key,source) VALUES('地铁站','甲市','本地区','subway',1.0,1.0,'g','local')"
            )
            conn.execute(
                "INSERT INTO raw_payloads(id,api_type,params,source,fetched_at,payload) VALUES(1,'station_screen','{}','test','2026-11-19T10:00:00','{}')"
            )
            conn.execute(
                "INSERT INTO raw_payloads(id,api_type,params,source,fetched_at,payload) VALUES(10,'station_screen','{}','local','2026-11-19T11:00:00','{}')"
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                     station_train_date,start_train_date,station_no,raw_id)
                   VALUES('AAA','本地甲','G1','TN1','2026-11-20','2026-11-20',1,1)"""
            )
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                     from_station_no,to_station_no,seats,can_web_buy,raw_id)
                   VALUES('TN1','G1','2026-11-20','AAA','CCC','01','02','{\"ze\":\"无\"}','Y',1)"""
            )
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                     from_station_no,to_station_no,seats,can_web_buy,raw_id)
                   VALUES('TN10','G10','2026-11-20','AAA','CCC','01','02','{\"ze\":\"无\"}','Y',10)"""
            )
        source = self._make_import_source()
        result = db_import.import_db(source, "merge")
        self.assertEqual(result["mode"], "merge")
        self.assertEqual({r["telecode"] for r in db.rows("SELECT telecode FROM stations")}, {"AAA", "BBB", "CCC"})
        self.assertEqual(db.rows("SELECT name FROM stations WHERE telecode='AAA'")[0]["name"], "导入甲")
        self.assertEqual([r["station_train_code"] for r in db.rows("SELECT station_train_code FROM station_trains WHERE station_telecode='AAA'")], ["G2"])
        self.assertEqual({r["train_no"] for r in db.rows("SELECT train_no FROM tickets")}, {"TN1", "TN9", "TN10"})
        self.assertEqual(db.rows("SELECT raw_id FROM tickets WHERE train_no='TN10'")[0]["raw_id"], 10)
        self.assertEqual(db.rows("SELECT source FROM raw_payloads WHERE id=10")[0]["source"], "local")
        imported = db.rows("SELECT raw_id FROM tickets WHERE train_no='TN9'")[0]["raw_id"]
        self.assertNotEqual(imported, 10)
        self.assertIsNotNone(db.rows("SELECT id FROM raw_payloads WHERE id=?", (imported,))[0]["id"])
        self.assertEqual(db.rows("SELECT name FROM transfer_groups")[0]["name"], "本地组")
        transit = db.rows("SELECT transit_zone_id,source FROM rail_transit_stops")[0]
        self.assertEqual((transit["transit_zone_id"], transit["source"]), ("导入区", "source"))

    def test_rail_db_merge_empty_screen_removes_old_snapshot(self):
        import sqlite3
        from app import db_import

        with db.tx() as conn:
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                     station_train_date,start_train_date,station_no)
                   VALUES('AAA','本地甲','G1','TN1','2026-11-20','2026-11-20',1)"""
            )
        source = self._make_import_source()
        conn = sqlite3.connect(source)
        conn.execute("DELETE FROM station_trains")
        conn.execute("UPDATE station_screen_coverage SET status='empty'")
        conn.commit()
        conn.close()

        db_import.import_db(source, "merge")
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM station_trains WHERE station_telecode='AAA'")[0]["c"], 0)
        self.assertEqual(db.rows("SELECT status FROM station_screen_coverage WHERE station_telecode='AAA'")[0]["status"], "empty")

    def test_rail_db_merge_removes_cross_midnight_rows_of_same_snapshot_day(self):
        """快照单位是“站 + 查询日”：跨零点车的 station_train_date 是前一天，必须一起被替换掉。"""
        from app import db_import

        with db.tx() as conn:
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                     query_date,station_train_date,start_train_date,station_no)
                   VALUES('AAA','本地甲','G9','TN90','2026-11-20','2026-11-19','2026-11-18',1)"""
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                     query_date,station_train_date,start_train_date,station_no)
                   VALUES('AAA','本地甲','G8','TN80','2026-11-21','2026-11-21','2026-11-21',1)"""
            )
        db_import.import_db(self._make_import_source(), "merge")
        left = db.rows("SELECT station_train_code,query_date FROM station_trains "
                       "WHERE station_telecode='AAA' ORDER BY station_train_code")
        self.assertEqual([r["station_train_code"] for r in left], ["G2", "G8"],
                         "同一查询日的跨零点旧行必须被替换，别的查询日不得被误删")

    def test_rail_db_merge_hub_flag_does_not_freeze_geo_fields(self):
        from app import db_import

        with db.tx() as conn:
            conn.execute(
                "INSERT INTO stations(telecode,name,pinyin,short,city,lat,lon,is_major_hub) VALUES('AAA','本地甲','bdj','bdj','甲市',1.0,1.0,1)"
            )
        db_import.import_db(self._make_import_source(), "merge")
        row = db.rows("SELECT lat,lon,is_major_hub FROM stations WHERE telecode='AAA'")[0]
        self.assertEqual((row["lat"], row["lon"], row["is_major_hub"]), (2.0, 2.0, 1))

    def test_rail_db_source_requires_screen_coverage(self):
        import sqlite3
        from app import db_import

        source = self._make_import_source()
        conn = sqlite3.connect(source)
        conn.execute("DROP TABLE station_screen_coverage")
        conn.commit()
        conn.close()
        with self.assertRaisesRegex(ValueError, "station_screen_coverage"):
            db_import.validate_source(source)

    def test_rail_db_upload_endpoint_uses_selected_mode(self):
        import asyncio
        from app import main as main_mod

        source = self._make_import_source()
        upload = main_mod.UploadFile("source.db", source.read_bytes())
        with mock.patch.object(main_mod.paths, "data_dir", return_value=Path(self._tmp.name)):
            result = asyncio.run(main_mod.do_import_rail_db(upload, "merge"))
        self.assertEqual(result["mode"], "merge")
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM stations")[0]["c"], 2)

    def test_tickets_api_enriches_prices_with_zfill2_and_date_isolation(self):
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("BJP", "北京", "bj", "bj", "北京"), ("SHH", "上海", "sh", "sh", "上海")],
            )
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                     from_station_no,to_station_no,start_time,arrive_time,duration,seats,can_web_buy)
                   VALUES('T_G1','G1','2026-11-21','BJP','SHH','1','5','08:00','12:30','04:30','{"ze":"有"}','Y')"""
            )
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                     from_station_no,to_station_no,start_time,arrive_time,duration,seats,can_web_buy)
                   VALUES('T_G2','G2','2026-11-21','BJP','SHH','01','06','09:00','13:30','04:30','{"ze":"5"}','Y')"""
            )
            conn.executemany(
                """INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,to_station_no,seat_type,seat_name,price)
                   VALUES(?,?,?,?,?,?,?,?)""",
                [
                    ("T_G1", "G1", "2026-11-20", "01", "05", "ze", "二等座", 530.0),
                    ("T_G1", "G1", "2026-11-21", "01", "05", "ze", "二等座", 553.0),
                    ("T_G2", "G2", "2026-11-19", "01", "06", "ze", "二等座", 510.0),
                ],
            )

        res = main_mod.tickets("北京", "上海", "2026-11-21")
        self.assertEqual(len(res), 2)
        by_no = {r["train_no"]: r for r in res}
        # T_G1 站序 '1'->'01'/'5'->'05' 对齐且只取当日 2026-11-21 实测价
        self.assertEqual(by_no["T_G1"]["from_name"], "北京")
        self.assertEqual(by_no["T_G1"]["to_name"], "上海")
        self.assertEqual(len(by_no["T_G1"]["prices"]), 1)
        self.assertEqual(by_no["T_G1"]["prices"][0]["price"], 553.0)
        self.assertFalse(by_no["T_G1"]["price_stale"])
        # T_G2 无当日价时回退最近快照并标记 price_stale=True
        self.assertEqual(by_no["T_G2"]["prices"][0]["price"], 510.0)
        self.assertTrue(by_no["T_G2"]["price_stale"])

    def test_crawl_all_timetables_script_workflow_resume_and_ui_defaults(self):
        from datetime import timedelta
        import crawl_all_timetables as cat

        expected_tomorrow = (db.cn_today() + timedelta(days=1)).isoformat()
        self.assertEqual(cat.default_tomorrow(), expected_tomorrow)

        state_file = Path(self._tmp.name) / "cat_state.json"
        log_file = Path(self._tmp.name) / "cat.log"

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("BJP", "北京", "bj", "bj", "北京"),
                    ("SHH", "上海", "sh", "sh", "上海"),
                    ("XHZ", "小站", "xz", "xz", "小市"),
                ],
            )
            # T_EXIST 已有完整时刻表（至少两站、站序连续），非 force 模式应自动跳过
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) "
                "VALUES('T_EXIST','G999',?,?,'北京','BJP','----','07:00',1)",
                [(expected_tomorrow, 1), (expected_tomorrow, 2)],
            )

        fail_once = {"SHH": True}
        seen_screens, seen_tts = [], []

        def fake_crawl_stations():
            return {"parsed": 3, "saved": 0}

        def fake_crawl_screen(tc, d):
            seen_screens.append((tc, d))
            if tc == "SHH" and fail_once.pop("SHH", False):
                raise RuntimeError("临时超时")
            if tc == "XHZ":
                # 权威空站（当日无图定停靠）在真实爬虫里由 parsers 判定后正常入库 parsed==0，
                # 并写入 coverage=empty 作为“该站该日确实无车”的证据，不再以异常表达。
                with db.tx() as conn:
                    conn.execute(
                        "INSERT OR REPLACE INTO station_screen_coverage"
                        "(station_telecode,service_date,status,fetched_at,raw_id) VALUES(?,?,'empty','',NULL)",
                        (tc, d),
                    )
                return {"parsed": 0, "saved": 0}
            with db.tx() as conn:
                conn.executemany(
                    """INSERT OR REPLACE INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                         station_train_date,start_train_date,station_no,start_station_telecode,end_station_telecode)
                       VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    [
                        (tc, tc, d, "G101", "T_G101", d, d, 1, "BJP", "SHH"),
                        (tc, tc, d, "G999", "T_EXIST", d, d, 1, "BJP", "SHH"),
                    ],
                )
            return {"saved": 2}

        def fake_crawl_tt(tn, d, f, t):
            seen_tts.append((tn, d, f, t))
            with db.tx() as conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) "
                    "VALUES(?,?,?,?,'北京','BJP','----','08:00',1)",
                    [(tn, "G101", d, 1), (tn, "G101", d, 2)],
                )
            return {"saved": 2}

        with mock.patch.object(cat.crawler, "crawl_stations", side_effect=fake_crawl_stations), \
             mock.patch.object(cat.crawler, "crawl_station_trains", side_effect=fake_crawl_screen), \
             mock.patch.object(cat.crawler, "crawl_timetable", side_effect=fake_crawl_tt), \
             mock.patch.object(cat.crawler, "set_rate"):
            # 第1次运行：SHH 报临时超时进入 failed_stations；XHZ 暂无数据记为 done；T_EXIST 跳过；T_G101 抓取
            s1 = cat.run_crawl(
                ignore_maintenance=True,
                report_sec=999,
                state_path=state_file,
                log_path=log_file,
            )
            self.assertEqual(s1["date"], expected_tomorrow)
            self.assertEqual(s1["screens_crawled"], 2)
            self.assertEqual(s1["screens_failed"], 1)
            self.assertEqual(s1["timetables_crawled"], 1)
            self.assertEqual([x[0] for x in seen_tts], ["T_G101"])

            # 第2次运行（--retry-errors）：仅重抓上次失败的 SHH，其余已完成车站与已有时刻表均跳过
            seen_screens.clear()
            seen_tts.clear()
            s2 = cat.run_crawl(
                retry_errors=True,
                ignore_maintenance=True,
                report_sec=999,
                state_path=state_file,
                log_path=log_file,
            )
            self.assertEqual([x[0] for x in seen_screens], ["SHH"])
            self.assertEqual(s2["screens_crawled"], 1)
            self.assertEqual(s2["screens_failed"], 0)
            self.assertEqual(seen_tts, [])

        # 校验前端页面包含默认明天(+1天)与国铁 12306 席别网格及展开方法
        html_text = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn("const tomorrow=new Date(Date.now()+8*3600e3+86400e3).toISOString().slice(0,10)", html_text)
        self.assertIn("SEAT_COLS", html_text)
        self.assertIn("priceDrawerHtml", html_text)
        self.assertIn("toggleTT", html_text)
        self.assertIn('id="tab-display"', html_text)
        self.assertIn("KNOWN_COEXIST_PAIRS", html_text)
        self.assertIn("'swz|tz'", html_text)
        self.assertIn("computeEffectiveColumns", html_text)
        self.assertIn("renderMobileLegHtml", html_text)
        self.assertIn("tt-track", html_text)
        self.assertIn("actualDurTxt", html_text)

    def test_scope_resolution_five_modes_and_checkpoint_isolation(self):
        from app import crawl_scope
        import crawl_all_timetables as cat

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("XMS", "厦门", "xiamen", "xm", "厦门"),
                    ("XKS", "厦门北", "xiamenbei", "xmb", "厦门"),
                    ("XBS", "厦门高崎", "xiamengaoqi", "xmgq", "厦门"),
                    ("FZ", "福州", "fuzhou", "fz", "福州"),
                    ("JJ", "晋江", "jinjiang", "jj", "泉州"),
                ],
            )
        province = crawl_scope.resolve_scope_stations(scope="province", province="福建", station_mode="all")
        self.assertEqual({s["telecode"] for s in province}, {"XMS", "XKS", "XBS", "FZ", "JJ"})
        city = crawl_scope.resolve_scope_stations(scope="city", city="厦门", station_mode="all")
        self.assertEqual({s["telecode"] for s in city}, {"XMS", "XKS", "XBS"})
        name = crawl_scope.resolve_scope_stations(scope="city", city="厦门", station_mode="name", query="厦门")
        self.assertEqual({s["telecode"] for s in name}, {"XMS", "XKS", "XBS"})
        string = crawl_scope.resolve_scope_stations(scope="city", city="厦门", station_mode="string", query="厦门:北")
        self.assertEqual([s["telecode"] for s in string], ["XKS"])
        mixed = crawl_scope.resolve_scope_stations(scope="custom", station_mode="mixed", query="厦门,福州")
        self.assertEqual({s["telecode"] for s in mixed}, {"XMS", "FZ"})
        self.assertEqual(crawl_scope.resolve_scope_stations(scope="custom"), [])
        self.assertNotEqual(
            crawl_scope.scope_fingerprint(scope="city", city="厦门"),
            crawl_scope.scope_fingerprint(scope="city", city="福州"),
        )
        state_file = Path(self._tmp.name) / "scope_state.json"
        cat.save_state(state_file, {"date": "2026-11-20", "scope_key": "a", "done_stations": ["XMS"]})
        self.assertEqual(cat.load_state(state_file, "2026-11-20", scope_key="a")["done_stations"], ["XMS"])
        self.assertEqual(cat.load_state(state_file, "2026-11-20", scope_key="b")["done_stations"], [])
        cat.save_state(state_file, {"date": "2026-11-20", "done_stations": ["XMS"]})
        self.assertEqual(cat.load_state(state_file, "2026-11-20", scope_key="nationwide")["done_stations"], ["XMS"])
        self.assertEqual(cat.load_state(state_file, "2026-11-20", scope_key="province")["done_stations"], [])

    def test_scope_preview_and_job_use_shared_resolver(self):
        from app import main as main_mod, crawl_scope
        import crawl_all_timetables as cat

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("XMS", "厦门", "xm", "xm", "厦门"), ("XKS", "厦门北", "xmb", "xmb", "厦门")],
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                   station_train_date,start_train_date,station_no) VALUES('XMS','厦门','G1','TN1','2026-11-20','2026-11-20',1)"""
            )
        body = main_mod.CrawlScopeReq(scope="city", city="厦门", date="2026-11-20", phase="all")
        preview = main_mod.crawl_scope_preview(body)
        self.assertEqual(preview["stations_total"], 2)
        self.assertEqual(preview["estimated_screen_requests"], 2)
        self.assertEqual(preview["estimated_timetable_requests"], 1)
        jid, ev = main_mod._create_job({
            "status": "running", "done": 0, "total": 2, "phase": "init",
            "current": "", "log": [], "errors": [], "result": {},
        })
        summary = {"interrupted": False, "scope_key": preview["scope_key"], "stations_total": 2}
        with mock.patch.object(cat, "run_crawl", return_value=summary) as m_run:
            main_mod._scope_crawl_job(jid, ev, body)
        self.assertEqual(m_run.call_args.kwargs["scope"], "city")
        self.assertEqual(m_run.call_args.kwargs["city"], "厦门")
        self.assertEqual(main_mod.jobs[jid]["status"], "done")
        args = cat.build_parser().parse_args([
            "--scope", "province", "--province", "福建", "--city", "厦门",
            "--station-mode", "all", "--date", "2026-11-20",
        ])
        self.assertEqual((args.scope, args.province, args.city, args.station_mode), ("province", "福建", "厦门", "all"))
        import crawl_nationwide
        with mock.patch.object(crawl_nationwide, "crawl_main", return_value=0) as m_compat:
            crawl_nationwide.main(["2026-11-30", "--scope", "city", "--city", "厦门"])
        self.assertEqual(m_compat.call_args.args[0][:2], ["--date", "2026-11-30"])
        with mock.patch.object(cat.crawler, "crawl_station_trains") as m_screen:
            with self.assertRaises(ValueError):
                cat.run_crawl(
                    date="2026-11-20", phase="screens", scope="city", city="厦门",
                    refresh_stations=False, max_stations=1, ignore_maintenance=True,
                    state_path=Path(self._tmp.name) / "limit_state.json",
                    log_path=Path(self._tmp.name) / "limit.log",
                )
        m_screen.assert_not_called()
        with mock.patch.object(crawl_scope, "resolve_scope_stations", return_value=[{"telecode": "XMS"}] * 1001):
            self.assertEqual(len(main_mod._scope_stations_or_400(
                main_mod.CrawlScopeReq(scope="nationwide", phase="stations")
            )), 1001)

    def test_job_status_stage_local_eta_and_frozen_elapsed(self):
        from app import main as main_mod

        fake_now = [1000.0]
        with mock.patch.object(main_mod.time, "time", side_effect=lambda: fake_now[0]):
            # 1) 搜索任务：前 4 步仅用 0.1s，第 5 步 BFS 进入重循环后不得用前 4 步外推全局 eta_sec
            jid, _ = main_mod._create_job({
                "status": "running", "phase": "search", "done": 0, "total": 7,
                "sub_done": 0, "sub_total": 0, "current": "", "errors": [], "result": {},
            })
            fake_now[0] = 1000.1
            main_mod._job_update(jid, done=5, total=7, sub_done=0, sub_total=2000, current="BFS 2/3")
            st0 = main_mod.job_status(jid)
            self.assertEqual(st0["elapsed_sec"], 0.1)
            self.assertNotIn("eta_sec", st0)
            self.assertNotIn("sub_eta_sec", st0)

            # 第 5 步跑了 10s 完成 500/2000 -> 阶段局部 sub_eta_sec 应约为 30.0s
            fake_now[0] = 1010.1
            main_mod._job_update(jid, sub_done=500, sub_total=2000)
            st1 = main_mod.job_status(jid)
            self.assertEqual(st1["elapsed_sec"], 10.1)
            self.assertAlmostEqual(st1["sub_eta_sec"], 30.0, places=1)
            self.assertNotIn("eta_sec", st1)

            # 完成后 elapsed_sec 冻结在 finish 时刻，不再随后续时间推进变化
            fake_now[0] = 1015.5
            main_mod._job_update(jid, status="done", phase="done", done=7, total=7, sub_done=0, sub_total=0)
            fake_now[0] = 1099.0
            st_done = main_mod.job_status(jid)
            self.assertEqual(st_done["status"], "done")
            self.assertEqual(st_done["elapsed_sec"], 15.5)

            # 2) 多阶段抓包任务：切换 phase 后重置阶段测速基准，不被前序轻量阶段污染
            fake_now[0] = 2000.0
            jid2, _ = main_mod._create_job({
                "status": "running", "phase": "screen", "done": 0, "total": 2,
                "current": "", "errors": [], "result": {},
            })
            fake_now[0] = 2000.2
            main_mod._job_update(jid2, done=2)
            # 切入慢速 price 阶段（2 条已完成耗时 4.0s，还剩 6 条 -> 约 12.0s）
            main_mod._job_update(jid2, phase="price", total=10)
            fake_now[0] = 2004.2
            main_mod._job_update(jid2, done=4)
            st_p = main_mod.job_status(jid2)
            self.assertAlmostEqual(st_p["eta_sec"], 12.0, places=1)
            fake_now[0] = 2006.0
            main_mod.cancel_job(jid2)
            fake_now[0] = 2050.0
            st_can = main_mod.job_status(jid2)
            self.assertEqual(st_can["status"], "cancelled")
            self.assertAlmostEqual(st_can["elapsed_sec"], 6.0, places=1)

    def test_station_selection_modes_autocomplete_and_online_route_mode(self):
        from app import main as main_mod

        text = (SAMPLES / "station_name.js").read_text(encoding="utf-8")
        importer.ingest(text, "stations", source="test")

        # 1) 空串不误匹配 city=''，single 不拆分逗号、不扩城市、不换站
        self.assertEqual(db.resolve_stations("", city_mode="name"), [])
        self.assertEqual(db.resolve_stations("", city_mode="all"), [])
        self.assertEqual([s["name"] for s in db.resolve_stations("武汉", city_mode="single")], ["武汉"])
        self.assertEqual(db.resolve_stations("南平", city_mode="single"), [])
        self.assertEqual(db.resolve_stations("厦门，厦门北", city_mode="single"), [])

        # 2) name 档修复同名县级站碰撞（建德/上杭/兴安）与常规城市前缀展开
        self.assertEqual([s["name"] for s in db.resolve_stations("南平", city_mode="name")], ["南平市"])
        jd_names = [s["name"] for s in db.resolve_stations("建德", city_mode="name")]
        self.assertEqual(jd_names[0], "建德")
        self.assertIn("建德南", jd_names)
        self.assertEqual([s["name"] for s in db.resolve_stations("上杭", city_mode="name")], ["上杭"])
        self.assertEqual([s["name"] for s in db.resolve_stations("兴安", city_mode="name")], ["兴安"])

        # 3) string 档：有冒号未命中不得回退单站；空城市不得匹配空 city
        self.assertEqual(
            [s["name"] for s in db.resolve_stations("南平:延平", city_mode="string")],
            ["延平", "延平东", "延平西"],
        )
        self.assertEqual(db.resolve_stations("北京:不存在", city_mode="string"), [])
        self.assertEqual(db.resolve_stations(":延平", city_mode="string"), [])
        with self.assertRaises(ValueError) as ctx_str:
            transfer.search("北京:不存在", "上海", "2026-11-21", city_mode="string")
        self.assertIn("未找到站名含“不存在”", str(ctx_str.exception))

        # 4) mixed 档：无冒号 token 仅精确单站取并集，显式冒号支持混合城市/字样（如 name:上海、南平:延平）；任一未知 token 整体失败
        self.assertEqual(
            [s["name"] for s in db.resolve_stations("厦门，延平", city_mode="mixed")],
            ["厦门", "延平"],
        )
        mix_combo = [s["name"] for s in db.resolve_stations("延平，name:厦门", city_mode="mixed")]
        self.assertEqual(mix_combo[:2], ["延平", "厦门"])
        self.assertIn("厦门北", mix_combo)
        self.assertEqual(db.resolve_stations("南平，厦门", city_mode="mixed"), [])
        with self.assertRaises(ValueError) as ctx_mix:
            transfer.search("南平，厦门", "上海", "2026-11-21", city_mode="mixed")
        self.assertIn("南平", str(ctx_mix.exception))

        # 5) all 档：全市含郊县站
        qz_all = {s["name"] for s in db.resolve_stations("泉州", city_mode="all")}
        for expected in ("泉州", "泉州东", "晋江", "惠安", "德化"):
            self.assertIn(expected, qz_all)

        # 6) /api/stations：简拼排序优先、only_cities=1 与城市排序（sh→上海优先、xm→厦门、bj→北京）
        st_bj = main_mod.stations(q="bj", limit=8, include_cities=False)
        self.assertIn(st_bj[0]["name"], ("北京", "宝鸡"))
        st_sh_only = main_mod.stations(q="sh", limit=8, only_cities=True)
        self.assertEqual(st_sh_only[0]["name"], "上海")
        self.assertEqual(st_sh_only[0]["kind"], "city")
        st_xm_cities = main_mod.stations(q="xm", limit=10, include_cities=True)
        self.assertTrue(any(x.get("kind") == "city" and x["name"] == "厦门" for x in st_xm_cities))
        st_np_cities = main_mod.stations(q="np", limit=10, include_cities=True)
        self.assertTrue(any(x.get("kind") == "city" and x["name"] == "南平" for x in st_np_cities))

        # 7) /api/stations/resolve 实时预览接口
        pv_ok = main_mod.resolve_stations_preview(q="南平:延平", city_mode="string")
        self.assertTrue(pv_ok["ok"])
        self.assertEqual([s["name"] for s in pv_ok["stations"]], ["延平", "延平东", "延平西"])
        pv_err = main_mod.resolve_stations_preview(q="南平", city_mode="single")
        self.assertFalse(pv_err["ok"])
        self.assertIn("仅该站", pv_err["error"])
        pv_blank = main_mod.resolve_stations_preview(q="", city_mode="name")
        self.assertFalse(pv_blank["ok"])
        self.assertFalse(pv_blank["empty_db"])

        # 8) 两端独立口径（from_city_mode != to_city_mode）透传到 search / /api/transfers / /api/transfers/start / /api/import/route
        sr_asym = transfer.search("延平", "厦门", "2026-11-21", from_city_mode="single", to_city_mode="name")
        self.assertEqual(sr_asym["from_stations"], ["延平"])
        self.assertEqual(set(sr_asym["to_stations"]), {"厦门", "厦门北", "厦门高崎"})
        api_asym = main_mod.transfers("南平:延平", "泉州", "2026-11-21", from_city_mode="string", to_city_mode="all")
        self.assertEqual(set(api_asym["from_stations"]), {"延平", "延平东", "延平西"})
        self.assertIn("晋江", api_asym["to_stations"])

        with mock.patch("threading.Thread") as m_thr:
            m_thr.return_value.start = lambda: None
            st_job = main_mod.start_transfers(main_mod.TransferSearchReq(
                from_station="延平", to_station="厦门", date="2026-11-21",
                from_city_mode="single", to_city_mode="name",
            ))
            self.assertIn("job_id", st_job)

        # 9) 在线导入 /api/import/route 与 _route_job 支持独立 from_city_mode / to_city_mode
        with self.assertRaises(main_mod.HTTPException) as ctx_bad:
            main_mod.import_route(main_mod.RouteImportReq(
                from_city="厦门", to_city="上海", date="2026-11-21", deep=False, city_mode="bad",
            ))
        self.assertEqual(ctx_bad.exception.status_code, 400)

        seen_screens, seen_tickets = [], []
        with mock.patch.object(main_mod.crawler, "crawl_station_trains",
                               side_effect=lambda tc, d: seen_screens.append(tc) or {"parsed": 1}), \
             mock.patch.object(main_mod.crawler, "crawl_tickets",
                               side_effect=lambda f, t, d: seen_tickets.append((f, t)) or {"saved": 0}), \
             mock.patch("threading.Thread") as m_thr:
            m_thr.return_value.start = lambda: None
            res = main_mod.import_route(main_mod.RouteImportReq(
                from_city="南平:延平", to_city="厦门", date="2026-11-21", deep=False,
                from_city_mode="string", to_city_mode="name",
            ))
            self.assertEqual(set(res["from_stations"]), {"延平", "延平东", "延平西"})
            self.assertEqual(set(res["to_stations"]), {"厦门", "厦门北", "厦门高崎"})
            jid = res["job_id"]
            ev = main_mod._job_cancels[jid]
            main_mod._route_job(jid, ev, "南平:延平", "厦门", "2026-11-21", False, None, "string", "name")
        self.assertEqual(set(seen_screens), {"ADS", "YPS", "YWS", "XMS", "XKS", "XBS"})
        self.assertEqual(len(seen_tickets), 9)

        # 10) 前端静态校验：两端独立选择器、芯片多选、实时预览、无旧 #s-city 与 station-ac 冲突
        html_text = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="s-from-mode"', html_text)
        self.assertIn('id="s-to-mode"', html_text)
        self.assertNotIn('id="s-city"', html_text)
        self.assertNotIn('id="s-from" class="station-ac"', html_text)
        self.assertIn("initSidePicker", html_text)
        self.assertIn("addMixedStations", html_text)
        self.assertIn("/api/stations/resolve", html_text)
        self.assertIn("only_cities=1", html_text)
        self.assertIn("from_city_mode:fcm,to_city_mode:tcm", html_text)


class TestSchemeCv2(TempDBTestCase):
    def _seed_station(self, tc: str, name: str, city: str, *, lat=None, lon=None,
                      status: str = "missing", zone: str = "", rdist=None,
                      rmode: str | None = None, hub: int = 0, src: str = "manual"):
        with db.tx() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO stations(telecode,name,city,pinyin,short) VALUES(?,?,?,?,?)",
                (tc, name, city, tc.lower(), tc.lower()),
            )
        if lat is not None and lon is not None:
            db.update_station_coords(
                tc, lat, lon, source=src, status=status, confidence=0.95,
                transit_zone_id=zone if zone else None,
                nearest_rail_stop_distance_m=rdist if rdist is not None else -1,
                rail_access_mode=rmode,
                is_major_hub=bool(hub),
            )

    def _add_service(self, train_no: str, code: str, stops: list[tuple[str, str, str, str]]):
        """stops: [(telecode, name, arr, dep), ...]"""
        with db.tx() as conn:
            for idx, (tc, nm, arr, dep) in enumerate(stops, 1):
                conn.execute(
                    """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,
                                               station_name,telecode,arrive_time,start_time,enabled)
                       VALUES(?,?,?,?,?,?,?,?,1)""",
                    (train_no, code, "2026-11-21", idx, nm, tc, arr, dep),
                )

    def test_five_locked_benchmark_pairs(self):
        from app import geo

        # 1) 上海虹桥 — 上海南 (~10.5km, SH_KS, 双端 walk, 虹桥枢纽 +5)
        self._seed_station("AOH", "上海虹桥", "上海", lat=31.1942, lon=121.3189, status="verified", zone="SH_KS", rdist=180, hub=1)
        self._seed_station("SNH", "上海南", "上海", lat=31.1544, lon=121.4293, status="verified", zone="SH_KS", rdist=150, hub=1)
        # 2) 深圳北 — 深圳 (~11.9km, 深圳, 双端 walk)
        self._seed_station("IOQ", "深圳北", "深圳", lat=22.6097, lon=114.0294, status="verified", zone="深圳", rdist=120, hub=1)
        self._seed_station("SZQ", "深圳", "深圳", lat=22.5326, lon=114.1173, status="verified", zone="深圳", rdist=160, hub=1)
        # 3) 昆山南 — 安亭北 (~19.8km, 同属 SH_KS 圈群，但双端距11号线>1500m，不触发减时)
        self._seed_station("KNH", "昆山南", "苏州", lat=31.3529, lon=120.9539, status="verified", zone="SH_KS", rdist=3400, hub=0)
        self._seed_station("ASH", "安亭北", "上海", lat=31.3064, lon=121.1544, status="verified", zone="SH_KS", rdist=2400, hub=0)
        # 4) 廊坊 — 北京南 (~50km, 京津排除跨市城轨减时 + 廊坊无重轨邻近)
        self._seed_station("LJP", "廊坊", "廊坊", lat=39.5094, lon=116.7042, status="verified", zone="廊坊", rdist=None, hub=0)
        self._seed_station("VNP", "北京南", "北京", lat=39.8651, lon=116.3789, status="verified", zone="北京", rdist=140, hub=1)
        # 5) 万州北 — 重庆北 (~245km, 同写重庆市但物理相距遥远)
        self._seed_station("WZB", "万州北", "重庆", lat=30.8586, lon=108.3992, status="verified", zone="万州", rdist=None, hub=0)
        self._seed_station("CUW", "重庆北", "重庆", lat=29.6095, lon=106.5495, status="verified", zone="重庆", rdist=150, hub=1)

        st_rows = db.rows("SELECT * FROM stations")
        idx = geo.StationGeoIndex(st_rows, [], [], geo.load_transit_cities())
        cfg20 = geo.resolve_cross_cfg(cross_radius_km=20.0, fallback_ungeocoded=False, geo_index=idx)

        # Case 1: 上海虹桥 — 上海南
        e1 = geo.eval_cross_pair("AOH", "SNH", idx, cfg20)
        self.assertIsNotNone(e1)
        self.assertEqual(e1["source_rule"], "radius")
        self.assertEqual(e1["rail_access_mode"], "walk")
        self.assertEqual(e1["hub_extra"], 5)
        self.assertEqual(e1["transit_discount"], 15)
        self.assertEqual(e1["base_extra"] + e1["hub_extra"] - e1["transit_discount"], e1["effective_extra"])
        self.assertGreaterEqual(e1["effective_extra"], 20)
        self.assertIn("估算", e1["transit_reason"])

        # Case 2: 深圳北 — 深圳
        e2 = geo.eval_cross_pair("IOQ", "SZQ", idx, cfg20)
        self.assertIsNotNone(e2)
        self.assertEqual(e2["source_rule"], "radius")
        self.assertEqual(e2["rail_access_mode"], "walk")
        self.assertEqual(e2["transit_discount"], 15)
        self.assertGreaterEqual(e2["effective_extra"], 20)

        # Case 3: 昆山南 — 安亭北（反向邻近度拒绝测试）
        e3 = geo.eval_cross_pair("KNH", "ASH", idx, cfg20)
        self.assertIsNotNone(e3)
        self.assertEqual(e3["source_rule"], "radius")
        self.assertEqual(e3["rail_access_mode"], "long_bus_or_taxi")
        self.assertEqual(e3["transit_discount"], 0)
        self.assertEqual(e3["effective_extra"], e3["base_extra"])
        self.assertIn("邻近度不满足", e3["transit_reason"])

        # Case 4: 廊坊 — 北京南（R=60km 下连通，但京津不享跨市城轨减时）
        cfg60 = geo.resolve_cross_cfg(cross_radius_km=60.0, fallback_ungeocoded=False, geo_index=idx)
        e4 = geo.eval_cross_pair("LJP", "VNP", idx, cfg60)
        self.assertIsNotNone(e4)
        self.assertEqual(e4["source_rule"], "radius")
        self.assertEqual(e4["transit_discount"], 0)
        self.assertEqual(e4["effective_extra"], e4["base_extra"] + e4["hub_extra"])

        # Case 5: 万州北 — 重庆北（默认 fallback=False 且 R=100km 下绝不误连）
        cfg100 = geo.resolve_cross_cfg(cross_radius_km=100.0, fallback_ungeocoded=False, geo_index=idx)
        self.assertIsNone(geo.eval_cross_pair("WZB", "CUW", idx, cfg100))

        # 并验证万州北→重庆北仍可通过万州北→达州→重庆北（同站铁路换乘）联通而不产生 fallback 边
        self._seed_station("DZW", "达州", "达州", lat=31.2100, lon=107.4700, status="verified")
        self._add_service("T_WD", "G101", [("WZB", "万州北", "08:00", "08:00"), ("DZW", "达州", "08:40", "08:45")])
        self._add_service("T_DC", "G102", [("DZW", "达州", "09:30", "09:30"), ("CUW", "重庆北", "10:40", "10:40")])
        res = transfer.search("万州北", "重庆北", "2026-11-21", cross_radius_km=20.0, fallback_ungeocoded=False)
        self.assertTrue(any(p["transfers"][0]["same"] for p in res["transfers"]))
        self.assertFalse(any(tr.get("is_fallback") for p in res["transfers"] for tr in p["transfers"]))

    def test_monotonicity_and_arithmetic_identity(self):
        from app import geo

        for hub in (0, 5):
            prev = -1
            for step in range(1, 2001):
                d = step * 0.05  # 0.05..100.0 km
                c = geo.compute_smart_extra(d, hub_extra=hub, raw_discount_cap=15)
                self.assertGreaterEqual(c["effective_extra"], prev, f"非单调 d={d}, hub={hub}")
                self.assertGreaterEqual(c["effective_extra"], geo.MIN_SAFE_CROSS_EXTRA)
                self.assertEqual(
                    c["base_extra"] + c["hub_extra"] - c["transit_discount"],
                    c["effective_extra"],
                    f"账本等式破坏 d={d}: {c}",
                )
                prev = c["effective_extra"]

        # 验证半开分档边界连续且无倒挂 (2.9km vs 3.1km with discount cap 15)
        v29 = geo.compute_smart_extra(2.9, hub_extra=0, raw_discount_cap=15)
        v31 = geo.compute_smart_extra(3.1, hub_extra=0, raw_discount_cap=15)
        self.assertGreaterEqual(v31["effective_extra"], v29["effective_extra"])

    def test_five_tier_precedence_groups_and_validation(self):
        from app import geo, main as main_mod

        # 两站相距 ~8km，均步行直连地铁且同城（radius 本应给减时）
        self._seed_station("STA", "甲站", "测试市", lat=31.200, lon=121.400, status="verified", zone="测试市", rdist=100)
        self._seed_station("STB", "乙站", "测试市", lat=31.270, lon=121.400, status="verified", zone="测试市", rdist=100)
        self._seed_station("STC", "丙站", "测试市", lat=31.250, lon=121.460, status="verified", zone="测试市", rdist=100)
        self._seed_station("STD", "丁站", "测试市", lat=None, lon=None, status="missing")

        # 组约束检验：>30 失败；full_mesh < 5 失败；hub_star 无组内枢纽失败
        too_many = [f"X{i:02d}" for i in range(31)]
        for tc in too_many:
            self._seed_station(tc, f"站{tc}", "测城")
        with self.assertRaises(ValueError):
            db.save_transfer_group("超大组", too_many, default_extra_min=30, connect_mode="full_mesh")
        with self.assertRaises(ValueError):
            db.save_transfer_group("太短组", ["STA", "STB"], default_extra_min=4, connect_mode="full_mesh")
        with self.assertRaises(ValueError):
            db.save_transfer_group("缺枢纽", ["STA", "STB", "STC"], default_extra_min=20, connect_mode="hub_star", hub_telecode="STD")

        # 有效 hub_star 组：核心 STA 连通 STB/STC，但 STB-STC 不直接组连接
        grp = db.save_transfer_group("星型组", ["STA", "STB", "STC"], default_extra_min=38, connect_mode="hub_star", hub_telecode="STA")
        gid = grp["id"]

        # 未加 pair override 时，STA-STB 命中 group(38)，不叠加城轨减时
        idx = geo.StationGeoIndex(db.rows("SELECT * FROM stations"), db.list_transfer_groups(), db.list_transfer_pair_overrides(), geo.load_transit_cities())
        cfg = geo.resolve_cross_cfg(cross_radius_km=20.0, active_group_ids=[gid], fallback_ungeocoded=True, geo_index=idx)
        eg = geo.eval_cross_pair("STA", "STB", idx, cfg)
        self.assertEqual(eg["source_rule"], "group")
        self.assertEqual(eg["effective_extra"], 38)
        self.assertEqual(eg["transit_discount"], 0)
        # STB-STC 在 R=0 下因 hub_star 不互相连通
        cfg_r0 = geo.resolve_cross_cfg(cross_radius_km=0.0, active_group_ids=[gid], fallback_ungeocoded=False, geo_index=idx)
        self.assertIsNone(geo.eval_cross_pair("STB", "STC", idx, cfg_r0))

        # Allow override (0m) 压过 group，不叠加减时
        p_allow = db.save_transfer_pair_override("STA", "STB", "allow", custom_extra_min=0, note="地下同厅极速")
        idx2 = geo.StationGeoIndex(db.rows("SELECT * FROM stations"), db.list_transfer_groups(), db.list_transfer_pair_overrides(), geo.load_transit_cities())
        eo = geo.eval_cross_pair("STA", "STB", idx2, cfg)
        self.assertEqual(eo["source_rule"], "override")
        self.assertEqual(eo["effective_extra"], 0)
        self.assertEqual(eo["transit_discount"], 0)
        self.assertTrue(idx2.has_zero_override)

        # Block override 压过一切（含 allow/group/radius/fallback）
        db.save_transfer_pair_override("STA", "STB", "block", note="施工禁换")
        idx3 = geo.StationGeoIndex(db.rows("SELECT * FROM stations"), db.list_transfer_groups(), db.list_transfer_pair_overrides(), geo.load_transit_cities())
        self.assertIsNone(geo.eval_cross_pair("STA", "STB", idx3, cfg))
        db.delete_transfer_pair_override(p_allow["id"])

        # Fallback tier (90m) 仅在缺失坐标且同城且 fallback_ungeocoded=True 时生效
        ef = geo.eval_cross_pair("STA", "STD", idx, cfg)
        self.assertEqual(ef["source_rule"], "fallback")
        self.assertEqual(ef["effective_extra"], 90)
        self.assertTrue(ef["is_fallback"])
        cfg_nofb = geo.resolve_cross_cfg(cross_radius_km=20.0, active_group_ids=[], fallback_ungeocoded=False, geo_index=idx)
        self.assertIsNone(geo.eval_cross_pair("STA", "STD", idx, cfg_nofb))

        # HTTP 校验：R=0 且 fallback_ungeocoded=True 返回 400
        with self.assertRaises(main_mod.HTTPException) as ctx1:
            main_mod.transfers("STA", "STB", "2026-11-21", cross_radius_km=0.0, fallback_ungeocoded=True)
        self.assertEqual(ctx1.exception.status_code, 400)
        with self.assertRaises(main_mod.HTTPException) as ctx2:
            main_mod.start_transfers(main_mod.TransferSearchReq(
                from_station="STA", to_station="STB", date="2026-11-21", cross_radius_km=0.0, fallback_ungeocoded=True
            ))
        self.assertEqual(ctx2.exception.status_code, 400)

    def test_custom_cross_station_closed_set_single_and_cross_city(self):
        from app import geo

        self._seed_station("STA", "甲站", "甲市", lat=31.200, lon=121.400, status="verified")
        self._seed_station("STB", "乙站", "乙市", lat=39.900, lon=116.400, status="verified")
        self._seed_station("STC", "丙站", "甲市", lat=31.210, lon=121.410, status="verified")
        idx = geo.StationGeoIndex(db.rows("SELECT * FROM stations"), [], [], geo.load_transit_cities())
        cfg = geo.resolve_cross_cfg(
            cross_radius_km=100.0, fallback_ungeocoded=True, active_group_ids=[],
            cross_time_mode="fixed", cross_extra=60, geo_index=idx,
            cross_mode="custom", cross_stations=["STA", "STB"],
        )
        self.assertEqual(cfg["active_group_ids"], set())
        self.assertFalse(cfg["fallback_ungeocoded"])
        cities = (
            {"STA": "甲市", "STB": "乙市", "STC": "甲市"},
            {"甲市": {"STA", "STC"}, "乙市": {"STB"}},
            {"STA": "STA", "STB": "STB", "STC": "STC"},
        )
        available = {"STA", "STB", "STC"}
        cand = geo.cross_candidates("STA", "甲站", available, cities, idx, cfg)
        self.assertEqual({dk for dk, _ in cand}, {"STA", "STB"})
        self.assertEqual(geo.eval_cross_pair("STA", "STB", idx, cfg)["source_rule"], "custom")
        self.assertEqual(geo.eval_cross_pair("STA", "STB", idx, cfg)["effective_extra"], 60)
        self.assertIsNone(geo.eval_cross_pair("STA", "STC", idx, cfg))

        single = geo.resolve_cross_cfg(
            cross_time_mode="fixed", cross_extra=60, geo_index=idx,
            cross_mode="custom", cross_stations=["STA"],
        )
        single_cand = geo.cross_candidates("STA", "甲站", available, cities, idx, single)
        self.assertEqual([dk for dk, _ in single_cand], ["STA"])
        self.assertTrue(single_cand[0][1]["same"])
        self.assertEqual(geo.cross_candidates("STC", "丙站", available, cities, idx, single), [])

        db.save_transfer_pair_override("STA", "STB", "block", note="自定义也须遵守禁止规则")
        blocked_idx = geo.StationGeoIndex(
            db.rows("SELECT * FROM stations"), db.list_transfer_groups(),
            db.list_transfer_pair_overrides(), geo.load_transit_cities(),
        )
        self.assertIsNone(geo.eval_cross_pair("STA", "STB", blocked_idx, cfg))

    def test_custom_cross_api_resolves_query_and_rejects_empty(self):
        from app import main as main_mod

        self._seed_station("STA", "甲站", "甲市", lat=31.200, lon=121.400, status="verified")
        self._seed_station("STB", "乙站", "乙市", lat=39.900, lon=116.400, status="verified")
        with mock.patch.object(main_mod, "_start_job_thread") as start_job:
            result = main_mod.start_transfers(main_mod.TransferSearchReq(
                from_station="STA", to_station="STB", date="2026-11-21",
                cross_mode="custom", cross_station_query="甲站，乙站", cross_station_mode="mixed",
            ))
            self.assertIn("job_id", result)
            body = start_job.call_args.kwargs["args"][2]
            self.assertEqual(body.cross_stations, ["STA", "STB"])
        with self.assertRaises(main_mod.HTTPException) as empty:
            main_mod.start_transfers(main_mod.TransferSearchReq(
                from_station="STA", to_station="STB", date="2026-11-21", cross_mode="custom",
            ))
        self.assertEqual(empty.exception.status_code, 400)
        with mock.patch.object(main_mod.transfer, "search", return_value={}) as search:
            main_mod.transfers(
                "STA", "STB", "2026-11-21", cross_mode="custom", cross_stations="STA,STB",
            )
            self.assertEqual(search.call_args.kwargs["cross_stations"], ["STA", "STB"])

    def test_custom_cross_survives_geo_gate_on_both_entry_points(self):
        """闸门关闭时只归零依赖坐标的参数；自定义异站站集必须仍然生效（GET 与后台任务同口径）。"""
        import inspect as _inspect
        from app import main as main_mod

        self._seed_station("STA", "甲站", "甲市", lat=31.2, lon=121.4, status="verified")
        self._seed_station("STB", "乙站", "乙市", lat=39.9, lon=116.4, status="verified")
        self.assertFalse(db.geo_experimental(), "该用例验证的就是默认关闭态")
        real_sig = _inspect.signature(transfer.search)
        captured = {}

        def fake_search(*a, **k):
            captured["bound"] = real_sig.bind(*a, **k).arguments
            return {"transfers": [], "direct": []}

        # ① GET：custom + 已选站 → 异站仍开启，半径/换乘组/枢纽折价照旧归零
        with mock.patch.object(transfer, "search", fake_search):
            res = main_mod.transfers("STA", "STB", "2026-11-21", cross_mode="custom",
                                     cross_stations="STA,STB", cross_radius_km=20.0,
                                     transit_discount_on=True)
        self.assertFalse(res["geo_experimental"])
        self.assertIs(captured["bound"]["allow_cross_station"], True)
        self.assertEqual(captured["bound"]["cross_stations"], ["STA", "STB"])
        self.assertEqual(captured["bound"]["cross_radius_km"], 0.0)
        self.assertIs(captured["bound"]["transit_discount_on"], False)
        self.assertFalse(captured["bound"]["active_group_ids"])

        # ② 半径模式不受影响：闸门关闭时依旧只搜同站
        with mock.patch.object(transfer, "search", fake_search):
            main_mod.transfers("STA", "STB", "2026-11-21", cross_mode="radius",
                               cross_radius_km=20.0)
        self.assertIs(captured["bound"]["allow_cross_station"], False)

        # ③ 用户显式只要同站时，custom 也不得擅自放开异站
        with mock.patch.object(transfer, "search", fake_search):
            main_mod.transfers("STA", "STB", "2026-11-21", allow_cross_station=False,
                               cross_mode="custom", cross_stations="STA,STB")
        self.assertIs(captured["bound"]["allow_cross_station"], False)

        # ④ 后台任务入口（/api/transfers/start 的工作线程）同一口径
        job_body = main_mod.TransferSearchReq(
            from_station="STA", to_station="STB", date="2026-11-21",
            cross_mode="custom", cross_stations=["STA", "STB"], cross_radius_km=20.0,
        )
        with mock.patch.object(transfer, "search", fake_search):
            main_mod._transfer_search_job("no-such-job", threading.Event(), job_body)
        self.assertIs(captured["bound"]["allow_cross_station"], True)
        self.assertEqual(captured["bound"]["cross_radius_km"], 0.0)

        radius_body = main_mod.TransferSearchReq(
            from_station="STA", to_station="STB", date="2026-11-21",
            cross_mode="radius", cross_radius_km=20.0,
        )
        with mock.patch.object(transfer, "search", fake_search):
            main_mod._transfer_search_job("no-such-job-2", threading.Event(), radius_body)
        self.assertIs(captured["bound"]["allow_cross_station"], False)

    def test_custom_cross_search_single_and_cross_city_pairs(self):
        self._seed_station("ORG", "起点", "起点市", lat=30.0, lon=120.0, status="verified")
        self._seed_station("STA", "甲站", "甲市", lat=31.200, lon=121.400, status="verified")
        self._seed_station("STB", "乙站", "乙市", lat=39.900, lon=116.400, status="verified")
        self._seed_station("MID", "中间站", "中间市", lat=30.2, lon=120.2, status="verified")
        self._seed_station("DST", "终点", "终点市", lat=30.1, lon=120.1, status="verified")
        self._add_service("T_OA", "G101", [("ORG", "起点", "07:00", "07:00"), ("STA", "甲站", "08:00", "08:00")])
        self._add_service("T_AD", "G102", [("STA", "甲站", "10:00", "10:00"), ("DST", "终点", "11:00", "11:00")])
        self._add_service("T_OB", "G103", [("ORG", "起点", "07:00", "07:00"), ("STB", "乙站", "08:00", "08:00")])
        self._add_service("T_BD", "G104", [("STB", "乙站", "10:00", "10:00"), ("DST", "终点", "11:00", "11:00")])
        self._add_service("T_AM", "G105", [("STA", "甲站", "10:00", "10:00"), ("MID", "中间站", "11:00", "11:00")])
        self._add_service("T_MD", "G106", [("MID", "中间站", "12:00", "12:00"), ("DST", "终点", "13:00", "13:00")])

        def signatures(stations):
            res = transfer.search(
                "ORG", "DST", "2026-11-21", min_wait=5, max_wait=180, max_legs=2,
                expand_city=False, prune_level="unbounded", limit=0,
                cross_mode="custom", cross_stations=stations,
                cross_time_mode="fixed", cross_extra=60,
            )
            return {(p["legs"][0]["to_telecode"], p["legs"][1]["from_telecode"], p["transfers"][0]["same"])
                    for p in res["transfers"]}

        self.assertEqual(signatures(["STA"]), {("STA", "STA", True)})
        self.assertEqual(signatures(["STB"]), {("STB", "STB", True)})
        both = signatures(["STA", "STB"])
        self.assertIn(("STA", "STA", True), both)
        self.assertIn(("STB", "STB", True), both)
        self.assertIn(("STA", "STB", False), both)

        def three_leg(stations):
            return transfer.search(
                "ORG", "DST", "2026-11-21", min_wait=5, max_wait=180, max_legs=3,
                expand_city=False, prune_level="unbounded", limit=0,
                cross_mode="custom", cross_stations=stations,
                cross_time_mode="fixed", cross_extra=60,
            )["transfers"]

        without_mid = three_leg(["STA", "STB"])
        self.assertFalse(any(len(p["legs"]) >= 3 for p in without_mid))
        with_mid = three_leg(["STA", "MID"])
        self.assertTrue(any(len(p["legs"]) >= 3 for p in with_mid))

    def test_high_low_latitude_grid_accuracy_and_top25_truncation(self):
        from app import geo

        # 高纬度 (50°N) 与低纬度 (20°N) 集群，检验格网邻域绝不漏查边界点
        anchors = [("HI0", 50.1, 127.5, "黑河"), ("LO0", 20.02, 110.35, "海口")]
        for tc, lat, lon, ct in anchors:
            self._seed_station(tc, f"中心{tc}", ct, lat=lat, lon=lon, status="verified")
        pts = [
            # 50°N 周向不同方位 8km..98km 点
            ("HI1", 50.1, 127.62, "黑河"),
            ("HI2", 50.1, 128.85, "黑河"),  # ~96km
            ("HI3", 50.95, 127.5, "黑河"),  # ~94.5km
            ("HI4", 50.70, 128.60, "黑河"),
            # 20°N
            ("LO1", 20.02, 110.50, "海口"),
            ("LO2", 20.85, 110.35, "海口"),  # ~92km
            ("LO3", 20.60, 111.05, "海口"),  # ~97km
        ]
        for tc, lat, lon, ct in pts:
            self._seed_station(tc, f"站{tc}", ct, lat=lat, lon=lon, status="verified")

        st_rows = db.rows("SELECT * FROM stations")
        idx = geo.StationGeoIndex(st_rows, [], [], geo.load_transit_cities())
        for R in (10.0, 20.0, 50.0, 100.0):
            for center_tc, c_lat, c_lon, _ in anchors:
                expected = sorted(
                    r["telecode"]
                    for r in st_rows
                    if r["telecode"] != center_tc and geo.haversine_km(c_lat, c_lon, r["lat"], r["lon"]) <= R
                )
                got = sorted(nb for nb, d in idx.max_neighbors.get(center_tc, ()) if d <= R)
                self.assertEqual(got, expected, f"纬度格网漏检 center={center_tc}, R={R}")

        # 单站物理邻域 > 25 时触发 Top-25 截断与 radius_truncated 标志
        for i in range(28):
            tc = f"N{i:02d}"
            self._seed_station(tc, f"密集{i}", "密城", lat=31.20 + i * 0.004, lon=121.40 + (i % 3) * 0.003, status="verified")
        idx_dense = geo.StationGeoIndex(db.rows("SELECT * FROM stations"), [], [], geo.load_transit_cities())
        avail = {r["telecode"] for r in db.rows("SELECT telecode FROM stations")}
        cities = ({}, {}, {r["telecode"]: r["telecode"] for r in db.rows("SELECT telecode FROM stations")})
        cfg = geo.resolve_cross_cfg(cross_radius_km=25.0, geo_index=idx_dense)
        trunc = [False]
        cands = geo.cross_candidates("N00", "密集0", avail, cities, idx_dense, cfg, truncation_out=trunc)
        self.assertTrue(trunc[0])
        # same(1) + Top-25 radius = 26
        self.assertEqual(len(cands), 26)

    def test_random_cyclic_graph_multi_leg_parity_and_city_loop(self):
        from app import geo

        # 1) 真实跨市接驳与绕城检测：昆山南→安亭北→上海、廊坊→北京南→上海、咸阳→西安→北京
        self._seed_station("KNH", "昆山南", "苏州", lat=31.3529, lon=120.9539, status="verified", zone="SH_KS", rdist=3400)
        self._seed_station("ASH", "安亭北", "上海", lat=31.3064, lon=121.1544, status="verified", zone="SH_KS", rdist=2400)
        self._seed_station("SNQ", "上海西", "上海", lat=31.263, lon=121.401, status="verified")
        self._seed_station("SHH", "上海", "上海", lat=31.249, lon=121.455, status="verified")
        self._seed_station("LJP", "廊坊", "廊坊", lat=39.5094, lon=116.7042, status="verified")
        self._seed_station("VNP", "北京南", "北京", lat=39.8651, lon=116.3789, status="verified", rdist=140)
        self._seed_station("BXP", "北京西", "北京", lat=39.8949, lon=116.3212, status="verified")
        self._seed_station("SZP", "苏州", "苏州", lat=31.33, lon=120.61, status="verified")
        self._seed_station("XAY", "咸阳", "咸阳", lat=34.33, lon=108.70, status="verified", zone="XA_XY", rdist=300)
        self._seed_station("XAYN", "西安", "西安", lat=34.277, lon=108.963, status="verified", zone="XA_XY", rdist=250)
        self._seed_station("BJP", "北京", "北京", lat=39.902, lon=116.427, status="verified")
        self._seed_station("CDW", "成都", "成都", lat=30.69, lon=104.07, status="verified")

        # 合法跨市：昆山南 -> (安亭北跨站) -> 上海西 -> 上海
        self._add_service("TK1", "G701", [("SZP", "苏州", "08:00", "08:00"), ("KNH", "昆山南", "08:15", "08:17")])
        self._add_service("TK2", "G702", [("ASH", "安亭北", "09:55", "09:55"), ("SNQ", "上海西", "10:12", "10:14"), ("SHH", "上海", "10:25", "10:25")])
        r_ka = transfer.search("苏州", "上海", "2026-11-21", from_city_mode="single", to_city_mode="single", cross_radius_km=20.0)
        self.assertTrue(any(p["legs"][0]["to"] == "昆山南" and p["legs"][1]["from"] == "安亭北" for p in r_ka["transfers"]))

        # 廊坊 -> 北京南 -> 上海
        self._add_service("TL1", "G801", [("LJP", "廊坊", "07:00", "07:00"), ("BXP", "北京西", "07:25", "07:25")])
        self._add_service("TL2", "G802", [("VNP", "北京南", "09:30", "09:30"), ("SHH", "上海", "14:00", "14:00")])
        r_lb = transfer.search("廊坊", "上海", "2026-11-21", from_city_mode="single", to_city_mode="single", cross_radius_km=20.0)
        self.assertTrue(any(p["legs"][0]["to"] == "北京西" and p["legs"][1]["from"] == "北京南" for p in r_lb["transfers"]))

        # 咸阳 -> 西安 -> 北京
        self._add_service("TX1", "C901", [("XAY", "咸阳", "08:00", "08:00"), ("CDW", "成都", "12:00", "12:00")])
        self._add_service("TX2", "G902", [("XAYN", "西安", "09:30", "09:30"), ("BJP", "北京", "14:30", "14:30")])
        # 咸阳 -> 成都 车次不该连上，造 咸阳 -> 西安南(同城) 或 咸阳(上)直接西安跨站：建 宝鸡->咸阳 & 西安->北京
        self._seed_station("BJY", "宝鸡", "宝鸡", lat=34.36, lon=107.14, status="verified")
        self._add_service("TX0", "K900", [("BJY", "宝鸡", "06:30", "06:30"), ("XAY", "咸阳", "07:50", "07:50")])
        r_xx = transfer.search("宝鸡", "北京", "2026-11-21", from_city_mode="single", to_city_mode="single", cross_radius_km=30.0)
        self.assertTrue(any(p["legs"][0]["to"] == "咸阳" and p["legs"][1]["from"] == "西安" for p in r_xx["transfers"]))

        # 2) 随机有环小图暴力 DFS vs 3-4程无界 BFS 一致性校验（含 0m 覆盖、换乘组与跨市边，严防误剪枝漏解）
        nodes = [
            ("G_S", "起点站", "城1", 31.00, 121.00),
            ("G_A", "中转A", "城2", 31.05, 121.00),
            ("G_B", "中转B", "城3", 31.08, 121.02),
            ("G_C", "中转C", "城2", 31.12, 121.05),
            ("G_D", "中转D", "城4", 31.18, 121.10),
            ("G_T", "终点站", "城5", 31.40, 121.40),
        ]
        for tc, nm, ct, lt, ln in nodes:
            self._seed_station(tc, nm, ct, lat=lt, lon=ln, status="verified")
        # 注入 0 分钟 override 与换乘组，检验 min_lb 不高估
        db.save_transfer_pair_override("G_A", "G_B", "allow", custom_extra_min=0)
        grp = db.save_transfer_group("小图组", ["G_B", "G_C"], default_extra_min=15, connect_mode="full_mesh")
        # 构建有环服务（时刻单调、允许跨日）
        services = [
            ("MV1", "M1", [("G_S", "起点站", "08:00", "08:00"), ("G_A", "中转A", "08:30", "08:35"), ("G_C", "中转C", "08:50", "08:50")]),
            ("MV2", "M2", [("G_B", "中转B", "09:05", "09:05"), ("G_C", "中转C", "09:20", "09:25"), ("G_D", "中转D", "09:50", "09:50")]),
            ("MV3", "M3", [("G_C", "中转C", "10:15", "10:15"), ("G_D", "中转D", "10:40", "10:45"), ("G_T", "终点站", "11:30", "11:30")]),
            ("MV4", "M4", [("G_D", "中转D", "11:20", "11:20"), ("G_T", "终点站", "12:00", "12:00")]),
            ("MV5", "M5", [("G_C", "中转C", "11:10", "11:10"), ("G_A", "中转A", "11:30", "11:30")]),  # 反向制造环
        ]
        for tn, code, stps in services:
            self._add_service(tn, code, stps)

        # 用 transfer.search (unbounded, max_legs=4, max_total_min=2000) 搜索
        bfs_res = transfer.search(
            "起点站", "终点站", "2026-11-21",
            from_city_mode="single", to_city_mode="single",
            max_legs=4, min_wait=30, max_wait=180,
            cross_radius_km=12.0, active_group_ids=[grp["id"]],
            prune_level="unbounded", max_total_min=240,
        )
        # 紧 max_total_min=240 恰好测试 0m override 下 min_lb 不可误杀 3/4程紧致方案 (08:00 -> 11:30 = 210m, 08:00 -> 12:00 = 240m)
        self.assertTrue(bfs_res["zero_override_active"])
        combos = {tuple(l["train_no"] for l in p["legs"]) for p in bfs_res["transfers"]}
        # G_S --(MV1)--> G_A --(0m override, wait=35m>=30)--> G_B --(MV2)--> G_D --(MV4)--> G_T = 240m!
        self.assertIn(("MV1", "MV2", "MV4"), combos)
        # G_S --(MV1)--> G_A --(0m override)--> G_B --(MV2)--> G_C --(MV3)--> G_T = 210m!
        self.assertIn(("MV1", "MV2", "MV3"), combos)

    def test_scale_latency_crawler_audit_endpoints_and_ui(self):
        import time
        from app import geo, main as main_mod

        # 1) 3,400 站合成空间索引构造与单站 R=20/50/100 检索耗时验证
        st_synth = [
            {
                "telecode": f"S{i:04d}",
                "name": f"测试站{i}",
                "city": f"市{i // 10}",
                "lat": 20.0 + (i % 60) * 0.5,
                "lon": 100.0 + (i // 60) * 0.5,
                "coord_status": "ok",
                "coord_confidence": 0.9,
                "transit_zone_id": "",
                "nearest_rail_stop_distance_m": None,
                "rail_access_mode": "none",
                "is_major_hub": 0,
            }
            for i in range(3400)
        ]
        t0 = time.monotonic()
        idx_big = geo.StationGeoIndex(st_synth, [], [], geo.load_transit_cities())
        build_s = time.monotonic() - t0
        self.assertLess(build_s, 10.0)
        avail = {s["telecode"] for s in st_synth}
        cities = ({}, {}, {})
        t1 = time.monotonic()
        for rkm in (20.0, 50.0, 100.0):
            geo.cross_candidates("S0500", "测试站500", avail, cities, idx_big, geo.resolve_cross_cfg(cross_radius_km=rkm, geo_index=idx_big))
        self.assertLess(time.monotonic() - t1, 0.5)

        # 2) 合规抓取管道试跑(trial_tiles=3)、断点续跑(不重复抓取)及 Nominatim 手工 1.5s 限频
        self._seed_station("VNP", "北京南", "北京")
        self._seed_station("SHH", "上海", "上海")
        self._seed_station("BAD", "飞站", "北京")
        state_file = Path(self._tmp.name) / "geo_state.json"

        overpass_calls = []
        wikidata_calls = []

        def fake_http(url, *, params=None, data=None, headers=None, timeout=60):
            if "overpass" in url:
                overpass_calls.append(url)
                payload = {
                    "elements": [
                        {"type": "node", "lat": 39.865, "lon": 116.379, "tags": {"railway": "station", "ref:railway:telecode": "VNP", "name": "北京南站"}},
                        {"type": "node", "lat": 39.864, "lon": 116.378, "tags": {"railway": "station", "station": "subway", "name": "北京南站地铁", "addr:city": "北京"}},
                        # 有轨电车严格剔除
                        {"type": "node", "lat": 39.900, "lon": 116.400, "tags": {"railway": "tram_stop", "station": "tram", "name": "前门有轨"}},
                    ]
                }
                return json.dumps(payload).encode("utf-8")
            if "wikidata" in url:
                wikidata_calls.append(url)
                wd = {
                    "results": {
                        "bindings": [
                            {"stationLabel": {"value": "上海站"}, "coord": {"value": "Point(121.455 31.249)"}},
                        ]
                    }
                }
                return json.dumps(wd).encode("utf-8")
            if "nominatim" in url:
                return json.dumps([{"class": "railway", "type": "station", "lat": "39.865", "lon": "116.379", "display_name": "北京南站"}]).encode("utf-8")
            return b"{}"

        logs = []
        cr = geo.GeoCoordCrawler(state_path=state_file, http_fn=fake_http)
        trial_res = cr.run(trial_tiles=3, overpass_delay=0.0, log_cb=logs.append)
        self.assertEqual(trial_res["trial_tiles"], 3)
        self.assertEqual(trial_res["trial_requests"], 3)
        self.assertEqual(len(overpass_calls), 3)
        self.assertEqual(len(wikidata_calls), 0)
        self.assertTrue(any("试跑配额估算" in line for line in logs))
        # 验证有轨电车未被入库
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM rail_transit_stops WHERE name='前门有轨'")[0]["c"], 0)
        self.assertGreaterEqual(db.rows("SELECT COUNT(*) c FROM rail_transit_stops WHERE name='北京南站地铁'")[0]["c"], 1)

        # 断点续跑全量：已完成的前 3 片不再重复请求 Overpass
        full_res = cr.run(trial_tiles=None, overpass_delay=0.0)
        self.assertEqual(len(overpass_calls), len(geo.CHINA_OVERPASS_TILES))
        self.assertEqual(len(wikidata_calls), 1)
        self.assertGreaterEqual(full_res["matched_wikidata"], 1)

        # 手工 Nominatim 冷却检查
        with mock.patch.object(geo, "_last_nom_ts", 0.0):
            nom_ok = geo.manual_nominatim_lookup("VNP", http_fn=fake_http)
            self.assertEqual(nom_ok["source"], "nominatim_manual")
            with self.assertRaises(ValueError) as nom_err:
                geo.manual_nominatim_lookup("SHH", http_fn=fake_http)
            self.assertIn("礼貌间隔", str(nom_err.exception))

        # 3) >420km/h 异常时速飞站检测 & China bbox / 同城离群隔离
        self._seed_station("A_ST", "起点A", "某市", lat=31.20, lon=121.40, status="ok", src="overpass")
        self._seed_station("B_ST", "正常B", "某市", lat=31.80, lon=121.40, status="ok", src="overpass")
        # 飞到 1500km 外的错误坐标且仅用 10 分钟到达 -> >9000km/h
        self._seed_station("BAD", "飞站", "北京", lat=23.10, lon=113.20, status="ok", src="overpass")
        self._add_service("SPD1", "G555", [("A_ST", "起点A", "08:00", "08:00"), ("B_ST", "正常B", "08:30", "08:35"), ("BAD", "飞站", "08:45", "08:45")])
        aud = geo.audit_station_coords()
        self.assertGreaterEqual(aud["suspect"], 1)
        bad_row = db.rows("SELECT coord_status, coord_issue FROM stations WHERE telecode='BAD'")[0]
        self.assertEqual(bad_row["coord_status"], "suspect")
        self.assertIn("speed_anomaly", bad_row["coord_issue"])
        # suspect 站禁止进入 radius 索引
        idx_aud = geo.StationGeoIndex(db.rows("SELECT * FROM stations"), [], [], geo.load_transit_cities())
        self.assertNotIn("BAD", idx_aud.coords)

        # 4) Fallback 量化统计 & auto_disable_recommended
        imp = geo.fallback_impact_stats(idx_aud)
        self.assertIn("fallback_removed_pairs", imp)
        self.assertIn("auto_disable_recommended", imp)

        # 5) 后端端点联调
        st_api = main_mod.geo_status()
        self.assertEqual(st_api["max_radius_km"], 100.0)
        st_list = main_mod.geo_stations(status="suspect")
        self.assertTrue(any(s["telecode"] == "BAD" for s in st_list["stations"]))
        upd = main_mod.geo_update_station("BAD", main_mod.GeoStationReq(lat=39.90, lon=116.40, coord_status="verified"))
        self.assertEqual(upd["station"]["coord_status"], "verified")
        aud_api = main_mod.geo_audit()
        self.assertIn("audit", aud_api)

        g_api = main_mod.save_transfer_group_api(main_mod.TransferGroupReq(
            name="HTTP测试组", members=["VNP", "SHH"], default_extra_min=45, connect_mode="full_mesh",
        ))
        self.assertEqual(g_api["group"]["name"], "HTTP测试组")
        p_api = main_mod.save_transfer_pair_api(main_mod.TransferPairReq(
            a_telecode="VNP", b_telecode="SHH", mode="allow", custom_extra_min=50, note="联调",
        ))
        self.assertEqual(p_api["pair"]["mode"], "allow")
        pv_api = main_mod.preview_transfer_pair(a="VNP", b="SHH", cross_radius_km=20.0)
        self.assertTrue(pv_api["connected"])
        self.assertEqual(pv_api["eval"]["source_rule"], "override")
        main_mod.delete_transfer_pair_api(p_api["pair"]["id"])
        main_mod.delete_transfer_group_api(g_api["group"]["id"])

        tc_res = main_mod.save_transit_city_api(main_mod.TransitCityReq(city="烟台", label="测试轻轨", enabled=True))
        self.assertTrue(any(c["city"] == "烟台" for c in tc_res["cities"]))
        tc_rst = main_mod.reset_transit_cities_api()
        self.assertFalse(any(c["city"] == "烟台" for c in tc_rst["cities"]))

        # 6) 旧库升级回归：模拟无 Scheme C 新增列的旧版 stations 表调用 init_db() 不崩溃
        import sqlite3 as _sqlite3
        leg_db = Path(self._tmp.name) / "legacy.db"
        c_leg = _sqlite3.connect(leg_db)
        c_leg.execute("CREATE TABLE stations(telecode TEXT PRIMARY KEY, name TEXT NOT NULL, pinyin TEXT, short TEXT, city TEXT)")
        c_leg.execute("INSERT INTO stations VALUES('BJP','北京','beijing','bj','北京')")
        c_leg.commit()
        c_leg.close()
        orig_p = db.DB_PATH
        try:
            db.close_conn()
            db.DB_PATH = leg_db
            db.init_db()
            migrated_cols = {r["name"] for r in db.rows("PRAGMA table_info(stations)")}
            for col in ("lat", "lon", "coord_status", "coord_grid", "transit_zone_id", "is_major_hub"):
                self.assertIn(col, migrated_cols)
        finally:
            db.close_conn()
            db.DB_PATH = orig_p

        # 7) 前端静态接线完整性校验
        html_text = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for marker in (
            'id="s-radius"', 'id="s-cross-mode"', 'id="s-transit-on"',
            'id="s-fallback"', 'id="s-groups-box"', 'id="s-hide-fallback"',
            'id="s-hide-suspect"', 'id="geo-card"', 'id="groups-card"',
            'id="pairs-card"', 'id="transit-card"', 'transferLedgerHtml',
            'id="s-cross-preview"',
            'id="tab-geo"', 'data-tab="geo"', 'id="s-summary-bar"',
            'id="s-mode-readout"', 'id="s-param-chips"', 'id="s-stale-banner"',
            'id="s-scope-seg"', 'id="scope-sheet"', 'id="pr-pv-radius"',
            'id="grp-member-add"', 'deriveSearchConfig', 'validateSearchConfig',
            'transferSearch:v2', 'transferRulesVersion:v1',
        ):
            self.assertIn(marker, html_text, f"前端缺失控件: {marker}")
        for removed in (
            'id="s-allow-cross"', 'id="s-same"', 'id="s-prune-toggle"',
            'scheduleCondResearch',
        ):
            self.assertNotIn(removed, html_text, f"前端残留已移除控件: {removed}")

    def test_audit_preserves_verified_manual_coords(self):
        from app import geo

        # 人工确认/录入的坐标即使在 bbox 之外也不得被自动质检降级为 suspect
        self._seed_station("BJP", "北京", "北京", lat=39.90, lon=116.40, status="verified", src="manual")
        self._seed_station("OVS", "口岸站", "边境", lat=10.0, lon=150.0, status="verified", src="manual")
        self._seed_station("BAD", "飞站", "北京", lat=10.0, lon=150.0, status="ok", src="overpass")
        geo.audit_station_coords()
        rows = {r["telecode"]: r for r in db.rows("SELECT telecode,coord_status FROM stations")}
        self.assertEqual(rows["BJP"]["coord_status"], "verified")
        self.assertEqual(rows["OVS"]["coord_status"], "verified")
        self.assertEqual(rows["BAD"]["coord_status"], "suspect")


class TestMemoryAndInteractiveTreePrune(TempDBTestCase):
    def _seed_multi_corridor(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("ORI", "起点站", "qdz", "qdz", "起市"),
                    ("MA1", "中甲站", "zjz", "zjz", "中甲市"),
                    ("MA2", "次甲站", "cjz", "cjz", "次甲市"),
                    ("MB1", "中乙站", "zyz", "zyz", "中乙市"),
                    ("MB2", "次乙站", "cyz", "cyz", "次乙市"),
                    ("DST", "终点站", "zdz", "zdz", "终市"),
                ],
            )
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    # 路线 A (更快，经 中甲市 -> 中乙市): G101 -> G102 -> G103
                    ("TA1", "G101", "2026-11-21", 1, "起点站", "ORI", "----", "08:00"),
                    ("TA1", "G101", "2026-11-21", 2, "中甲站", "MA1", "09:00", "09:00"),
                    ("TA2", "G102", "2026-11-21", 1, "中甲站", "MA1", "----", "09:35"),
                    ("TA2", "G102", "2026-11-21", 2, "中乙站", "MB1", "10:35", "10:35"),
                    ("TA3", "G103", "2026-11-21", 1, "中乙站", "MB1", "----", "11:10"),
                    ("TA3", "G103", "2026-11-21", 2, "终点站", "DST", "12:00", "12:00"),
                    # 路线 B (稍慢，经 次甲市 -> 次乙市): G201 -> G202 -> G203
                    ("TB1", "G201", "2026-11-21", 1, "起点站", "ORI", "----", "08:10"),
                    ("TB1", "G201", "2026-11-21", 2, "次甲站", "MA2", "09:20", "09:20"),
                    ("TB2", "G202", "2026-11-21", 1, "次甲站", "MA2", "----", "10:00"),
                    ("TB2", "G202", "2026-11-21", 2, "次乙站", "MB2", "11:10", "11:10"),
                    ("TB3", "G203", "2026-11-21", 1, "次乙站", "MB2", "----", "11:50"),
                    ("TB3", "G203", "2026-11-21", 2, "终点站", "DST", "13:00", "13:00"),
                ],
            )
            conn.executemany(
                "INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,from_station_no,to_station_no,seat_types,seats,can_web_buy) VALUES(?,?,?,?,?,?,?,?,?,?)",
                [
                    ("TD_DIR", "D999", "2026-11-21", "ORI", "DST", "01", "02", "O", '{"ze":"有"}', "Y"),
                ],
            )
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("TD_DIR", "D999", "2026-11-21", 1, "起点站", "ORI", "----", "07:00"),
                    ("TD_DIR", "D999", "2026-11-21", 2, "终点站", "DST", "11:30", "11:30"),
                ],
            )

    def test_stations_memory_cache_and_topk_enrichment(self):
        self._seed_multi_corridor()
        # 首次调用预热站点内存缓存
        res1 = db.resolve_stations("起点站", True, "name")
        self.assertEqual([r["telecode"] for r in res1], ["ORI"])
        # 再次解析应 0 次 SQLite 查询
        with mock.patch.object(db, "rows", wraps=db.rows) as spy:
            res2 = db.resolve_stations("中甲市", True, "all")
            self.assertEqual([r["telecode"] for r in res2], ["MA1"])
            self.assertEqual(spy.call_count, 0)

        # 验证 Top-K 延迟丰富化：limit=2 时直达占 1 席 + 换乘占 1 席，且 transfers_total 仍准确记录 2 条
        sr_lim = transfer.search("起点站", "终点站", "2026-11-21", min_wait=30, max_wait=120, max_legs=3, limit=2, allow_cross_station=False)
        self.assertEqual([p["legs"][0]["train"] for p in sr_lim["direct"]], ["D999"])
        self.assertEqual(len(sr_lim["transfers"]), 1)
        self.assertEqual(sr_lim["transfers_total"], 2)
        self.assertEqual([l["train"] for l in sr_lim["transfers"][0]["legs"]], ["G101", "G102", "G103"])

    def test_totals_use_same_scope_as_returned_plans(self):
        """总数必须与“去重+筛选后”的结果集同口径，不能把引擎内部先行截断的命中数加进去。"""
        self._seed_multi_corridor()
        sr = transfer.search("起点站", "终点站", "2026-11-21", min_wait=30, max_wait=120,
                             max_legs=3, limit=5, allow_cross_station=False)
        self.assertEqual(sr["direct_total"], len(sr["direct"]))
        self.assertEqual(sr["transfers_total"], len(sr["transfers"]))
        self.assertIn("transfers_capped_by_engine", sr)

    def test_step_and_live_tree_prune_and_result_eviction(self):
        import time
        from app import main as main_mod

        self._seed_multi_corridor()
        main_mod.jobs.clear()
        main_mod._job_cancels.clear()
        main_mod._job_trees.clear()

        # 1) 逐程暂停(step)模式：第1程结束暂停 -> 人工砍掉"中甲市" -> 内存前沿立即减少并唤醒完成
        req = main_mod.TransferSearchReq(
            from_station="起点站", to_station="终点站", date="2026-11-21",
            min_wait=30, max_wait=120, max_legs=3, allow_cross_station=False,
            tree_prune_mode="step",
        )
        start = main_mod.start_transfers(req)
        jid = start["job_id"]
        st = None
        for _ in range(80):
            st = main_mod.job_status(jid)
            if st.get("tree_paused"):
                break
            time.sleep(0.05)
        self.assertTrue(st and st.get("tree_paused"), f"未触发逐程暂停: {st}")
        self.assertEqual(st.get("tree_paused_depth"), 1)
        snap = st.get("tree_snapshot") or {}
        top_cities = {n["city"] for n in snap.get("nodes", [])}
        self.assertIn("中甲市", top_cities)
        self.assertIn("次甲市", top_cities)

        pr_res = main_mod.prune_job_tree(jid, main_mod.TreePruneReq(prune_cities=["中甲市"], action="prune"))
        self.assertGreaterEqual(pr_res["dropped_now"], 1)
        self.assertGreaterEqual(pr_res["tree_pruned_count"], 1)
        self.assertNotIn("中甲市", {n["city"] for n in pr_res["tree_snapshot"]["nodes"]})

        main_mod.prune_job_tree(jid, main_mod.TreePruneReq(action="continue_all"))
        for _ in range(80):
            st = main_mod.job_status(jid)
            if st["status"] != "running":
                break
            time.sleep(0.05)
        self.assertEqual(st["status"], "done")
        self.assertFalse(st.get("tree_paused"))
        self.assertIsNotNone(st.get("tree_snapshot"))
        self.assertGreaterEqual(st.get("tree_pruned_count", 0), 1)
        chains = [tuple(l["train"] for l in p["legs"]) for p in st["result"]["transfers"]]
        self.assertNotIn(("G101", "G102", "G103"), chains)
        self.assertIn(("G201", "G202", "G203"), chains)
        self.assertGreaterEqual(st["result"]["prune_stats"].get("user_tree", 0), 1)

        # 1b) 实时热砍(live)模式：运行中即时快照剔除 + 中途切换 pause -> step 审阅 -> continue_all
        ctrl_live = transfer.TreePruneController(pause_after_layer=False)
        snap_mock = {
            "depth": 1, "max_legs": 3, "phase": "running", "total_states": 2, "more_top": 0,
            "nodes": [
                {"kind": "city", "label": "中甲市", "city": "中甲市", "path": ["中甲市"], "count": 1, "min_elapsed_min": 60, "samples": ["G101"], "children": []},
                {"kind": "city", "label": "次甲市", "city": "次甲市", "path": ["次甲市"], "count": 1, "min_elapsed_min": 80, "samples": ["G201"], "children": []},
            ],
        }
        with ctrl_live.lock:
            ctrl_live.snapshot = snap_mock
        live_pr = ctrl_live.apply_command(prune_cities=["中甲市"], action="prune")
        self.assertFalse(live_pr["tree_paused"])
        self.assertEqual([n["city"] for n in live_pr["tree_snapshot"]["nodes"]], ["次甲市"])
        self.assertEqual(live_pr["tree_snapshot"]["total_states"], 1)
        sw = ctrl_live.apply_command(action="pause")
        self.assertTrue(sw["tree_pause_after_layer"])
        sw2 = ctrl_live.apply_command(action="continue_all")
        self.assertFalse(sw2["tree_pause_after_layer"])
        req_live = main_mod.TransferSearchReq(
            from_station="起点站", to_station="终点站", date="2026-11-21",
            min_wait=30, max_wait=120, max_legs=3, allow_cross_station=False,
            tree_prune_mode="live",
        )
        jid_live = main_mod.start_transfers(req_live)["job_id"]
        st_live = None
        for _ in range(80):
            st_live = main_mod.job_status(jid_live)
            if st_live["status"] != "running":
                break
            time.sleep(0.05)
        self.assertEqual(st_live["status"], "done")
        self.assertFalse(st_live.get("tree_paused"))
        self.assertIsNotNone(st_live.get("tree_snapshot"))

        # 2) 暂停状态下 cancel_job 能立即唤醒并取消
        start_c = main_mod.start_transfers(req)
        jid_c = start_c["job_id"]
        for _ in range(80):
            if main_mod.job_status(jid_c).get("tree_paused"):
                break
            time.sleep(0.05)
        main_mod.cancel_job(jid_c)
        for _ in range(40):
            if main_mod.job_status(jid_c)["status"] == "cancelled":
                break
            time.sleep(0.05)
        self.assertEqual(main_mod.job_status(jid_c)["status"], "cancelled")

        # 3) 搜索结果超 MAX_SEARCH_RESULTS_KEPT 时淘汰旧 result 与旧 tree_snapshot，保留任务元数据与 MAX_JOBS 上限
        created_jids = []
        for idx in range(main_mod.MAX_SEARCH_RESULTS_KEPT + 3):
            j_ev, _ = main_mod._create_job({"status": "running", "phase": "search", "done": 0, "total": 1, "result": {}})
            main_mod._job_update(j_ev, status="done", result={"direct": [], "transfers": [{"idx": idx}]}, tree_snapshot={"depth": 1, "nodes": []})
            created_jids.append(j_ev)
        with main_mod._jobs_lock:
            self.assertTrue(main_mod.jobs[created_jids[0]]["result"].get("evicted"))
            self.assertNotIn("tree_snapshot", main_mod.jobs[created_jids[0]])
            self.assertIn("tree_snapshot", main_mod.jobs[created_jids[-1]])
            self.assertEqual(main_mod.jobs[created_jids[-1]]["result"]["transfers"], [{"idx": main_mod.MAX_SEARCH_RESULTS_KEPT + 2}])

        # 4) 前端分支树面板控件校验
        html_text = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for marker in (
            'id="s-tree-mode"', 'id="s-tree-panel"', 'prune_tree', 'renderTreePanel',
            'initTreePanelEvents', 'id="s-tree-exp-all"', 'id="s-tree-col-all"', 'toggle-body',
        ):
            self.assertIn(marker, html_text, f"缺失分支树 UI 标记: {marker}")


class TestProvinceFilterAndTreeGrouping(TempDBTestCase):
    def _seed_corridor_provinces(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [
                    ("XMN", "厦门", "xm", "xm", "厦门"),
                    ("JYB", "建阳", "jy", "jy", "南平"),
                    ("GZS", "中山", "zs", "zs", "中山"),
                    ("HZC", "杭州东", "hzd", "hzd", "杭州"),
                    ("JND", "济南西", "jnx", "jnx", "济南"),
                    ("WHI", "威海", "wh", "wh", "威海"),
                    ("UNK", "神秘小站", "smxz", "smxz", "神秘城"),
                ],
            )
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    # 2程绕广东方案: 厦门 -> 中山(广东) -> 威海(山东)
                    ("P2_GD1", "G8001", "2026-11-25", 1, "厦门", "XMN", "----", "07:00"),
                    ("P2_GD1", "G8001", "2026-11-25", 2, "中山", "GZS", "09:00", "09:00"),
                    ("P2_GD2", "G8002", "2026-11-25", 1, "中山", "GZS", "----", "09:40"),
                    ("P2_GD2", "G8002", "2026-11-25", 2, "威海", "WHI", "15:00", "15:00"),
                    # 2程走廊内方案: 厦门 -> 杭州东(浙江) -> 威海(山东)
                    ("P2_ZJ1", "G8003", "2026-11-25", 1, "厦门", "XMN", "----", "07:10"),
                    ("P2_ZJ1", "G8003", "2026-11-25", 2, "杭州东", "HZC", "10:10", "10:10"),
                    ("P2_ZJ2", "G8004", "2026-11-25", 1, "杭州东", "HZC", "----", "10:50"),
                    ("P2_ZJ2", "G8004", "2026-11-25", 2, "威海", "WHI", "16:00", "16:00"),
                    # 2程未知省小站方案: 厦门 -> 神秘小站(未知) -> 威海(山东)
                    ("P2_UK1", "G8005", "2026-11-25", 1, "厦门", "XMN", "----", "07:20"),
                    ("P2_UK1", "G8005", "2026-11-25", 2, "神秘小站", "UNK", "09:20", "09:20"),
                    ("P2_UK2", "G8006", "2026-11-25", 1, "神秘小站", "UNK", "----", "10:00"),
                    ("P2_UK2", "G8006", "2026-11-25", 2, "威海", "WHI", "16:20", "16:20"),
                    # 3程绕广东方案: 厦门 -> 中山(广东) -> 济南西(山东) -> 威海(山东)
                    ("P3_GD2", "G8012", "2026-11-25", 1, "中山", "GZS", "----", "09:45"),
                    ("P3_GD2", "G8012", "2026-11-25", 2, "济南西", "JND", "13:00", "13:00"),
                    # 3程走廊内方案: 厦门 -> 杭州东(浙江) -> 济南西(山东) -> 威海(山东)
                    ("P3_ZJ2", "G8013", "2026-11-25", 1, "杭州东", "HZC", "----", "10:55"),
                    ("P3_ZJ2", "G8013", "2026-11-25", 2, "济南西", "JND", "13:30", "13:30"),
                    ("P3_SD3", "G8014", "2026-11-25", 1, "济南西", "JND", "----", "14:10"),
                    ("P3_SD3", "G8014", "2026-11-25", 2, "威海", "WHI", "16:40", "16:40"),
                    # 直达车次必须免疫任何省份黑/白名单过滤（即使白名单不含起点福建或终点山东）
                    ("P1_DIR", "G9000", "2026-11-25", 1, "厦门", "XMN", "----", "06:30"),
                    ("P1_DIR", "G9000", "2026-11-25", 2, "威海", "WHI", "17:00", "17:00"),
                ],
            )

    def test_china_geo_mapping_and_corridor_recommend(self):
        from app import china_geo

        self.assertEqual(len(china_geo.ALL_PROVINCES), 35)
        self.assertIn("老挝", china_geo.ALL_PROVINCES)
        self.assertEqual(china_geo.infer_station_province("厦门北", "厦门"), "福建")
        self.assertEqual(china_geo.infer_station_province("建阳", "南平"), "福建")
        self.assertEqual(china_geo.infer_station_province("武夷山北", ""), "福建")
        self.assertEqual(china_geo.infer_station_province("威海北", "威海"), "山东")
        self.assertEqual(china_geo.infer_station_province("荣成", ""), "山东")
        self.assertEqual(china_geo.infer_station_province("青海海南", "海南州"), "青海")
        self.assertEqual(china_geo.infer_station_province("神秘小站", "神秘城"), "")
        # 无城市名时利用经纬度兜底识别（济南坐标 -> 山东）
        self.assertEqual(china_geo.infer_station_province("不知名郊县站", "", lat=36.65, lon=117.0), "山东")

        # 中老铁路 6 站 + 香港西九龙正确归省，且境内边境站不被老挝质心误吸
        for sname, scity in [
            ("万象", "万象"), ("磨丁", "磨丁"), ("琅勃拉邦", "琅勃拉邦"),
            ("孟赛", "孟赛"), ("纳堆", "纳堆"), ("万荣", "老挝万荣"),
        ]:
            self.assertEqual(china_geo.infer_station_province(sname, scity), "老挝")
        self.assertEqual(china_geo.infer_station_province("香港西九龙", "香港"), "香港")
        self.assertEqual(china_geo.infer_station_province("磨憨", "磨憨"), "云南")
        # 即使给定近云南坐标，未知站不得通过 220km 兜底落入老挝
        self.assertNotEqual(china_geo.infer_station_province("云南边境不知名站", "", lat=21.2, lon=101.6), "老挝")

        # 厦门 -> 威海 走廊不得包含广东、台湾、辽宁、老挝
        rec_std = china_geo.recommend_corridor_provinces("厦门", "威海", widen="standard")
        self.assertIn("福建", rec_std["provinces"])
        self.assertIn("浙江", rec_std["provinces"])
        self.assertIn("山东", rec_std["provinces"])
        self.assertNotIn("广东", rec_std["provinces"])
        self.assertNotIn("台湾", rec_std["provinces"])
        self.assertNotIn("辽宁", rec_std["provinces"])
        self.assertNotIn("老挝", rec_std["provinces"])

        # 国内走廊不含老挝，涉老挝端点时才纳入
        rec_dom = china_geo.recommend_corridor_provinces("昆明", "西双版纳", widen="standard")
        self.assertNotIn("老挝", rec_dom["provinces"])
        rec_laos = china_geo.recommend_corridor_provinces("昆明", "万象", widen="standard")
        self.assertIn("老挝", rec_laos["provinces"])

        rec_wide = china_geo.recommend_corridor_provinces("建阳", "威海", widen="wide")
        self.assertTrue(len(rec_wide["provinces"]) >= len(rec_std["provinces"]))
        self.assertIn("福建", rec_wide["provinces"])
        self.assertIn("山东", rec_wide["provinces"])

    def test_province_filter_2leg_and_3leg_and_endpoints(self):
        from app import main as main_mod

        self._seed_corridor_provinces()

        # 1) 黑名单屏蔽广东：2程 G8001/G8002 与 3程 G8001/G8012/G8014 被彻底屏蔽，直达 G9000 与浙江/未知中转放行
        r_exc = transfer.search(
            "厦门", "威海", "2026-11-25",
            min_wait=30, max_wait=120, max_legs=3, expand_city=False, allow_cross_station=False,
            province_mode="exclude", exclude_provinces="广东",
        )
        self.assertFalse(r_exc["prune_config"]["auto_relaxed"])
        self.assertEqual(len(r_exc["direct"]), 1)
        chains_exc = {tuple(l["train"] for l in p["legs"]) for p in r_exc["transfers"]}
        self.assertNotIn(("G8001", "G8002"), chains_exc)
        self.assertNotIn(("G8001", "G8012", "G8014"), chains_exc)
        self.assertIn(("G8003", "G8004"), chains_exc)
        self.assertIn(("G8003", "G8013", "G8014"), chains_exc)
        self.assertIn(("G8005", "G8006"), chains_exc)
        self.assertGreaterEqual(r_exc["prune_stats"].get("province_filter", 0), 1)

        # 2) 白名单仅限 浙江,山东：未知小站默认放行(block_unknown_prov=False)，开启 block_unknown_prov=True 后被拦截
        r_allow_open = transfer.search(
            "厦门", "威海", "2026-11-25",
            min_wait=30, max_wait=120, max_legs=3, expand_city=False, allow_cross_station=False,
            province_mode="allow", allow_provinces="浙江,山东", block_unknown_prov=False,
        )
        chains_open = {tuple(l["train"] for l in p["legs"]) for p in r_allow_open["transfers"]}
        self.assertIn(("G8003", "G8004"), chains_open)
        self.assertIn(("G8005", "G8006"), chains_open)
        self.assertNotIn(("G8001", "G8002"), chains_open)
        self.assertEqual(len(r_allow_open["direct"]), 1)

        r_allow_strict = transfer.search(
            "厦门", "威海", "2026-11-25",
            min_wait=30, max_wait=120, max_legs=3, expand_city=False, allow_cross_station=False,
            province_mode="allow", allow_provinces="浙江,山东", block_unknown_prov=True,
        )
        chains_strict = {tuple(l["train"] for l in p["legs"]) for p in r_allow_strict["transfers"]}
        self.assertIn(("G8003", "G8004"), chains_strict)
        self.assertNotIn(("G8005", "G8006"), chains_strict)

        # 3) API 端点 /api/provinces/meta 与 /api/provinces/recommend 验证 + 400 校验
        meta = main_mod.provinces_meta()
        self.assertEqual(len(meta["provinces"]), 35)
        self.assertEqual(len(meta["regions"]), 9)
        rec_api = main_mod.recommend_provinces(from_station="厦门", to_station="威海", widen="standard")
        self.assertIn("浙江", rec_api["provinces"])
        self.assertNotIn("广东", rec_api["provinces"])

        with self.assertRaises(main_mod.HTTPException) as ctx_bad_pm:
            main_mod.transfers("厦门", "威海", "2026-11-25", province_mode="invalid")
        self.assertEqual(ctx_bad_pm.exception.status_code, 400)

    def test_tree_province_grouping_and_live_province_prune(self):
        import time
        from app import main as main_mod

        self._seed_corridor_provinces()
        main_mod.jobs.clear()
        main_mod._job_cancels.clear()
        main_mod._job_trees.clear()

        req = main_mod.TransferSearchReq(
            from_station="厦门", to_station="威海", date="2026-11-25",
            min_wait=30, max_wait=120, max_legs=3, expand_city=False, allow_cross_station=False,
            tree_prune_mode="step",
        )
        jid = main_mod.start_transfers(req)["job_id"]
        st = None
        for _ in range(80):
            st = main_mod.job_status(jid)
            if st.get("tree_paused"):
                break
            time.sleep(0.05)
        self.assertTrue(st and st.get("tree_paused"))
        snap = st["tree_snapshot"]
        # 按省分层树应包含 广东 -> 中山 -> 中山，浙江 -> 杭州 -> 杭州东，以及活跃省份汇总栏
        prov_labels = [n["label"] for n in snap.get("provinces", [])]
        self.assertIn("广东", prov_labels)
        self.assertIn("浙江", prov_labels)
        sum_provs = [x["province"] for x in snap.get("province_summary", [])]
        self.assertIn("广东", sum_provs)

        # 一键整省屏蔽 广东 并继续完成
        pr = main_mod.prune_job_tree(jid, main_mod.TreePruneReq(prune_provinces=["广东"], action="prune"))
        self.assertIn("广东", pr["tree_pruned_rules"]["provinces"])
        self.assertNotIn("广东", [n["label"] for n in pr["tree_snapshot"].get("provinces", [])])
        self.assertNotIn("中山", [n["city"] for n in pr["tree_snapshot"].get("nodes", [])])

        main_mod.prune_job_tree(jid, main_mod.TreePruneReq(action="continue_all"))
        for _ in range(80):
            st = main_mod.job_status(jid)
            if st["status"] != "running":
                break
            time.sleep(0.05)
        self.assertEqual(st["status"], "done")
        chains = {tuple(l["train"] for l in p["legs"]) for p in st["result"]["transfers"]}
        self.assertNotIn(("G8001", "G8012", "G8014"), chains)
        self.assertIn(("G8003", "G8013", "G8014"), chains)

        # 前端省份抽屉与双视图分支树控件检查
        html_text = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for marker in (
            'id="s-drawer-prov-btn"', 'id="s-prov-drawer"', 'id="s-prov-mode-seg"',
            'id="s-prov-rec-btn"', 'id="s-prov-rec-exc-btn"', 'id="s-prov-widen"',
            'id="s-prov-block-unknown"', 'id="s-tree-view-seg"', 'id="s-tree-prov-bar"',
            'id="s-tree-cut-prov"', 'data-cut-province=', '/api/provinces/recommend',
        ):
            self.assertIn(marker, html_text, f"缺失省份过滤 UI 标记: {marker}")

    def test_all_real_stations_province_coverage(self):
        from app import china_geo, parsers

        js_path = ROOT / "samples" / "station_name.js"
        stations = parsers.parse_stations(js_path.read_text(encoding="utf-8"))
        laos_cities = {"万象", "老挝万荣", "琅勃拉邦", "磨丁", "孟赛", "纳堆"}
        for s in stations:
            ct = (s.get("city") or "").strip()
            if ct in laos_cities:
                continue
            pw = china_geo.infer_station_province(s["name"], ct)
            pn = china_geo.infer_station_province(s["name"], "")
            self.assertTrue(pw, f"station_name.js 归省失败(含city): {s['name']}/{ct}")
            self.assertEqual(pw, pn, f"station_name.js 无city归省不一致: {s['name']} ({ct}->{pw} vs {pn})")

        # 重点抽检曾落入 未识别省份 或前缀歧义的站点
        for nm, ct, exp in (
            ("武穴北", "武穴", "湖北"),
            ("蕲春南", "蕲春", "湖北"),
            ("浠水南", "浠水", "湖北"),
            ("汉川北", "汉川", "湖北"),
            ("仪征", "仪征", "江苏"),
            ("芦溪", "芦溪", "江西"),
            ("资溪", "资溪", "江西"),
            ("来舟", "来舟", "福建"),
            ("乌兰浩特", "兴安", "内蒙古"),
            ("兴安", "桂林", "广西"),
            ("海北", "绥化", "黑龙江"),
            ("平湖", "深圳", "广东"),
            ("汉口", "", "湖北"),
            ("桃村", "", "山东"),
        ):
            self.assertEqual(china_geo.infer_station_province(nm, ct), exp)

    def test_unknown_province_sorts_last_and_prunable(self):
        import time
        from app import main as main_mod

        self._seed_corridor_provinces()
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("P3_UK1F", "G8015", "2026-11-25", 1, "厦门", "XMN", "----", "07:30"),
                    ("P3_UK1F", "G8015", "2026-11-25", 2, "神秘小站", "UNK", "08:30", "08:30"),
                    ("P3_UK2", "G8016", "2026-11-25", 1, "神秘小站", "UNK", "----", "09:10"),
                    ("P3_UK2", "G8016", "2026-11-25", 2, "济南西", "JND", "13:10", "13:10"),
                ],
            )
        main_mod.jobs.clear()
        main_mod._job_cancels.clear()
        main_mod._job_trees.clear()

        req = main_mod.TransferSearchReq(
            from_station="厦门", to_station="威海", date="2026-11-25",
            min_wait=30, max_wait=120, max_legs=3, expand_city=False, allow_cross_station=False,
            tree_prune_mode="step",
        )
        jid = main_mod.start_transfers(req)["job_id"]
        st = None
        for _ in range(80):
            st = main_mod.job_status(jid)
            if st.get("tree_paused"):
                break
            time.sleep(0.05)
        self.assertTrue(st and st.get("tree_paused"))
        snap = st["tree_snapshot"]
        prov_labels = [n["label"] for n in snap.get("provinces", [])]
        self.assertIn("未识别省份", prov_labels)
        self.assertEqual(prov_labels[-1], "未识别省份")
        sum_provs = [x["province"] for x in snap.get("province_summary", [])]
        self.assertEqual(sum_provs[-1], "未识别省份")

        pr = main_mod.prune_job_tree(jid, main_mod.TreePruneReq(prune_provinces=["未识别省份"], action="prune"))
        self.assertNotIn("未识别省份", [n["label"] for n in pr["tree_snapshot"].get("provinces", [])])
        main_mod.prune_job_tree(jid, main_mod.TreePruneReq(action="continue_all"))
        for _ in range(80):
            st = main_mod.job_status(jid)
            if st["status"] != "running":
                break
            time.sleep(0.05)
        self.assertEqual(st["status"], "done")
        chains = {tuple(l["train"] for l in p["legs"]) for p in st["result"]["transfers"]}
        self.assertNotIn(("G8015", "G8016", "G8014"), chains)
        self.assertIn(("G8003", "G8013", "G8014"), chains)


class TestZnvZtkCompat(TempDBTestCase):
    def test_parsers_znv_ztk_conversion_and_emu_guard(self):
        # 普速 T↔N, K/纯数字↔V, Z↔Z 及复合斜杠车次
        self.assertEqual(parsers.convert_train_code("K8278/K8275", "znv"), "V8278/V8275")
        self.assertEqual(parsers.convert_train_code("V8278/V8275", "ztk"), "K8278/K8275")
        self.assertEqual(parsers.convert_train_code("T181", "znv"), "N181")
        self.assertEqual(parsers.convert_train_code("N181", "ztk"), "T181")
        self.assertEqual(parsers.convert_train_code("Z104", "znv"), "Z104")
        self.assertEqual(parsers.convert_train_code("6061", "znv"), "V6061")
        self.assertEqual(parsers.convert_train_code("6061", "ztk"), "6061")

        # 未来高速动车组 T/K（CR400/CRH/ZL 车底）不与普速 N/V 互通
        self.assertTrue(parsers.is_emu_style("CR400BF-Z_重联"))
        self.assertFalse(parsers.is_emu_style("25G"))
        self.assertEqual(parsers.convert_train_code("T10", "znv", is_emu=True), "T10")
        self.assertEqual(parsers.train_code_variants("T10", is_emu=True), frozenset({"T10"}))
        self.assertEqual(parsers.train_code_variants("K411", is_emu=False), frozenset({"K411", "V411"}))

        # 大类分族防 K10 串车 G10
        self.assertEqual(parsers.train_class_family("K10"), "KV")
        self.assertEqual(parsers.train_class_family("V10"), "KV")
        self.assertEqual(parsers.train_class_family("6061"), "KV")
        self.assertEqual(parsers.train_class_family("G10"), "G")
        self.assertEqual(parsers.train_class_family("T10", is_emu=True), "T")
        self.assertEqual(parsers.train_class_family("N10"), "TN")

        # 12 位 train_no 提取主车次（折角车 K884/V881 同根）
        self.assertEqual(parsers.train_no_root_code("270000V88400"), "V884")
        self.assertEqual(parsers.train_no_root_code("47000K827850"), "K8278")
        self.assertEqual(parsers.train_no_root_code("2400000D170O"), "D17")

    def test_fare_estimate_and_calibration_across_nv_and_emu(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,station_train_date,station_no,distance) VALUES(?,?,?,?,?,?,?)",
                [
                    ("JNK", "济南", "K411", "K411_TN", "2026-11-24", 1, 0),
                    ("QDK", "青岛", "K411", "K411_TN", "2026-11-24", 2, 300),
                    ("JNK", "济南", "T100", "T100_TN", "2026-11-24", 1, 0),
                    ("QDK", "青岛", "T100", "T100_TN", "2026-11-24", 2, 300),
                ],
            )
            conn.executemany(
                "INSERT INTO prices(train_no,train_date,from_station_no,to_station_no,seat_type,seat_name,price) VALUES(?,?,?,?,?,?,?)",
                [
                    ("K411_TN", "2026-11-24", "01", "02", "yz", "硬座", 80.0),
                    ("T100_TN", "2026-11-24", "01", "02", "yz", "硬座", 90.0),
                ],
            )
        self.assertEqual(fare.class_of("V411"), "K")
        self.assertEqual(fare.class_of("N100"), "T")
        self.assertEqual(fare.class_of("T10", style="CR400BF-Z"), "G")
        self.assertEqual(fare.class_of("K20", style="CRH380A"), "D")

        cal = fare.load_calibration()
        self.assertIn(("K", "yz"), cal)
        self.assertIn(("T", "yz"), cal)
        est_v = fare.estimate("V411", km=300, cal=cal)
        est_k = fare.estimate("K411", km=300, cal=cal)
        self.assertIsNotNone(est_v)
        self.assertIn("已用实际票价校准", est_v["basis"])
        self.assertEqual(est_v["seats"]["yz"]["min"], est_k["seats"]["yz"]["min"])

        est_n = fare.estimate("N100", duration_min=240, cal=cal)
        self.assertIn("yz", est_n["seats"])
        self.assertIn("已用实际票价校准", est_n["basis"])

        # 动车组底 T/K 按 G/D 估算席别，而非硬座
        est_emu_t = fare.estimate("T10", duration_min=120, cal=cal, style="CR400BF-Z")
        self.assertIn("ze", est_emu_t["seats"])
        self.assertNotIn("yz", est_emu_t["seats"])

    def _seed_k8278_to_v4278_scenario(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT OR REPLACE INTO stations(telecode,name,city,pinyin,short) VALUES(?,?,?,?,?)",
                [
                    ("XKS", "厦门北", "厦门", "xiamenbei", "xmb"),
                    ("UCK", "聊城", "聊城", "liaocheng", "lc"),
                    ("JAK", "大明湖", "济南", "daminghu", "dmh"),
                    ("WFK", "潍坊", "潍坊", "weifang", "wf"),
                    ("QHK", "青岛北", "青岛", "qingdaobei", "qdb"),
                    ("WKK", "威海", "威海", "weihai", "wh"),
                ],
            )
            # 改号前本地图谱时刻表：Z104 -> K8278(47000K827850) -> K411(240000K41102) 及 K884(270000K8842F)
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("5n0000Z1040F", "Z104", "2026-11-24", 1, "厦门北", "XKS", "----", "06:45"),
                    ("5n0000Z1040F", "Z104", "2026-11-24", 8, "聊城", "UCK", "23:36", "23:42"),
                    ("47000K827850", "K8278", "2026-11-24", 2, "聊城", "UCK", "23:58", "00:06"),
                    ("47000K827850", "K8278", "2026-11-24", 3, "大明湖", "JAK", "01:53", "02:01"),
                    ("240000K41102", "K411", "2026-11-24", 5, "大明湖", "JAK", "06:06", "06:14"),
                    ("240000K41102", "K411", "2026-11-24", 11, "威海", "WKK", "14:25", "----"),
                    ("270000K8842F", "K884", "2026-11-24", 7, "潍坊", "WFK", "06:10", "06:16"),
                    ("270000K8842F", "K884", "2026-11-24", 8, "青岛北", "QHK", "07:41", "07:50"),
                ],
            )
            # 改号后 12306 实时余票（V4278 47000V427810; V411 240000V41100; 折角车 V881 270000V88400 即使微调 1 分钟也同根命中）
            conn.executemany(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                                       from_station_no,to_station_no,start_time,arrive_time,duration,can_web_buy,seats,seat_types)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?, ?,?)""",
                [
                    ("5n0000Z1040F", "Z104", "2026-11-26", "XKS", "UCK", "01", "08", "06:45", "23:36", "16:51", "Y",
                     json.dumps({"yz": "候补", "rw": "有", "yw": "有", "wz": "有"}), "134"),
                    ("47000V427810", "V4278", "2026-11-27", "UCK", "JAK", "02", "03", "00:06", "01:53", "01:47", "Y",
                     json.dumps({"yz": "有", "yw": "有", "rw": "5", "wz": "有"}), "134"),
                    ("240000V41100", "V411", "2026-11-27", "JAK", "WKK", "04", "10", "06:14", "14:25", "08:11", "Y",
                     json.dumps({"yz": "有", "rw": "6", "yw": "有", "wz": "候补"}), "134"),
                    ("270000V88400", "V881", "2026-11-27", "WFK", "QHK", "07", "08", "06:16", "07:42", "01:26", "Y",
                     json.dumps({"yz": "有", "rw": "15", "yw": "有", "wz": "有"}), "134"),
                    # 同区间干扰动车 G4278（同数字不同大类）不应被 K8278 匹配
                    ("24000G427800", "G4278", "2026-11-27", "UCK", "JAK", "02", "03", "00:06", "01:53", "01:47", "Y",
                     json.dumps({"ze": "有"}), "OM"),
                ],
            )
            conn.executemany(
                "INSERT INTO prices(train_no,train_date,from_station_no,to_station_no,seat_type,seat_name,price) VALUES(?,?,?,?,?,?,?)",
                [
                    ("5n0000Z1040F", "2026-11-26", "01", "08", "yz", "硬座", 206.0),
                    ("47000V427810", "2026-11-27", "02", "03", "yz", "硬座", 19.5),
                    ("240000V41100", "2026-11-27", "04", "10", "yz", "硬座", 81.0),
                    ("270000V88400", "2026-11-27", "07", "08", "yz", "硬座", 24.5),
                ],
            )

    def test_transfer_search_and_plan_tickets_resolve_k8278_to_v4278(self):
        from app import main as main_mod

        self._seed_k8278_to_v4278_scenario()
        transfer.invalidate_cache()
        res = transfer.search(
            "厦门北", "威海", "2026-11-26",
            min_wait=20, max_wait=360, max_legs=3,
            expand_city=False, allow_cross_station=False,
        )
        chains = {tuple(l["train"] for l in p["legs"]): p for p in res["transfers"]}
        self.assertIn(("Z104", "K8278", "K411"), chains)
        plan = chains[("Z104", "K8278", "K411")]
        self.assertFalse(plan.get("date_assumed"))
        leg2, leg3 = plan["legs"][1], plan["legs"][2]
        self.assertEqual(leg2.get("live_train"), "V4278")
        self.assertEqual(leg2.get("live_train_no"), "47000V427810")
        self.assertEqual(leg2["seats"]["yz"], "有")
        self.assertEqual(leg2["prices"][0]["price"], 19.5)
        self.assertEqual(leg3.get("live_train"), "V411")
        self.assertEqual(leg3.get("live_train_no"), "240000V41100")
        self.assertEqual(leg3["prices"][0]["price"], 81.0)

        # 前缀过滤跨新旧号生效：筛选 V 或 K 都能保留 Z/K/V 组合，而剔除 V 不会误杀动车组 T/K
        kept_v = transfer.filter_plans([plan], allow_prefixes="Z,V")
        self.assertEqual(len(kept_v), 1)
        kept_k = transfer.filter_plans([plan], allow_prefixes="Z,K")
        self.assertEqual(len(kept_k), 1)
        emu_plan = {"legs": [{"train": "T10", "train_style": "CR400BF-Z"}], "transfers": []}
        self.assertEqual(len(transfer.filter_plans([emu_plan], exclude_prefixes="N")), 1)
        self.assertEqual(len(transfer.filter_plans([emu_plan], allow_prefixes="N")), 0)

        with self.assertRaises(main_mod.HTTPException):
            main_mod.plan_tickets(main_mod.PlanTicketsReq(legs=[main_mod.PlanLeg(
                train_no="TN_STOP", train="G1", date="2026-11-27",
                from_telecode="BJP", to_telecode="SHH", service_check="not_running",
            )]))
        # _plan_tickets_job: K8278->V4278, K411->V411, 以及折角车 K884(270000K8842F)->V881(270000V88400) 均能命中实时余票与新票价
        main_mod.jobs.clear()
        main_mod._job_cancels.clear()
        req = main_mod.PlanTicketsReq(legs=[
            main_mod.PlanLeg(train_no="47000K827850", train="K8278", date="2026-11-27",
                             from_telecode="UCK", to_telecode="JAK", from_name="聊城", to_name="大明湖",
                             depart="2026-11-27 00:06", arrive="2026-11-27 01:53",
                             from_station_no="02", to_station_no="03"),
            main_mod.PlanLeg(train_no="240000K41102", train="K411", date="2026-11-27",
                             from_telecode="JAK", to_telecode="WKK", from_name="大明湖", to_name="威海",
                             depart="2026-11-27 06:14", arrive="2026-11-27 14:25",
                             from_station_no="05", to_station_no="11"),
            main_mod.PlanLeg(train_no="270000K8842F", train="K884", date="2026-11-27",
                             from_telecode="WFK", to_telecode="QHK", from_name="潍坊", to_name="青岛北",
                             depart="2026-11-27 06:16", arrive="2026-11-27 07:41",
                             from_station_no="07", to_station_no="08"),
        ])
        import datetime as _dt
        with mock.patch("app.db.cn_today", return_value=_dt.date(2026, 11, 27)), \
             mock.patch("app.main.crawler.crawl_tickets") as m_ct, \
             mock.patch("app.main.crawler.crawl_price") as m_cp:
            jid = main_mod.plan_tickets(req)["job_id"]
            import time
            st = None
            for _ in range(80):
                st = main_mod.job_status(jid)
                if st["status"] != "running":
                    break
                time.sleep(0.05)
        self.assertEqual(st["status"], "done")
        r_map = st["result"]
        k2 = "47000K827850|UCK|JAK|2026-11-27"
        k3 = "240000K41102|JAK|WKK|2026-11-27"
        k4 = "270000K8842F|WFK|QHK|2026-11-27"
        self.assertEqual(r_map[k2]["live_train"], "V4278")
        self.assertEqual(r_map[k2]["live_train_no"], "47000V427810")
        self.assertEqual(r_map[k2]["seats"]["yz"], "有")
        self.assertEqual(r_map[k2]["prices"][0]["price"], 19.5)
        self.assertEqual(r_map[k3]["live_train"], "V411")
        self.assertEqual(r_map[k3]["prices"][0]["price"], 81.0)
        self.assertEqual(r_map[k4]["live_train"], "V881")
        self.assertEqual(r_map[k4]["live_train_no"], "270000V88400")
        self.assertEqual(r_map[k4]["seats"]["rw"], "15")
        self.assertEqual(r_map[k4]["prices"][0]["price"], 24.5)
        self.assertEqual(m_ct.call_count, 3)
        m_cp.assert_not_called()

    def test_trains_search_timetable_compat_and_ui_mode_markers(self):
        from app import main as main_mod

        self._seed_k8278_to_v4278_scenario()
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("47000V427810", "V4278", "2026-11-27", 2, "聊城", "UCK", "23:58", "00:06"),
                    ("47000V427810", "V4278", "2026-11-27", 3, "大明湖", "JAK", "01:53", "02:01"),
                    ("240000V41100", "V411", "2026-11-27", 4, "大明湖", "JAK", "06:06", "06:14"),
                    ("240000V41100", "V411", "2026-11-27", 10, "威海", "WKK", "14:25", "----"),
                ],
            )
            conn.execute(
                "INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,station_train_date,start_station_telecode,end_station_telecode,start_train_date,station_no,arrive_time,start_time) VALUES('UCK','聊城','K8278','47000K827850','2026-11-24','LCK','QDK','2026-11-24',2,'23:58','00:06')"
            )

        # /api/trains 搜旧车次 K411 应同时命中共存的 V411；搜单字母 V 也能命中 K 系列
        hit_k = {r["station_train_code"] for r in main_mod.trains(q="K411")}
        self.assertEqual(hit_k, {"K411", "V411"})
        hit_v = {r["station_train_code"] for r in main_mod.trains(q="V")}
        self.assertIn("K411", hit_v)

        # /api/timetable 优先回落 live_train_no
        tt = main_mod.timetable(train_no="99999K827800", live_train_no="47000V427810")
        self.assertEqual(tt["train_no"], "47000V427810")
        self.assertEqual(tt["station_train_code"], "V4278")

        # _crawl_timetable_compat：live_train_no 先试失败时，旧号 >=2026-11-25 返空会回退到 2026-11-24
        calls = []
        def fake_crawl_tt(tn, d, f, t):
            calls.append((tn, d, f, t))
            if tn == "47000V427810":
                raise main_mod.CrawlError("接口返回停站为空")
            if tn == "47000K827850" and d >= "2026-11-25":
                raise main_mod.CrawlError("接口返回停站为空")
            return {"parsed": 2}

        with mock.patch("app.main.crawler.crawl_timetable", side_effect=fake_crawl_tt):
            res_tt = main_mod._crawl_timetable_compat(
                "47000K827850", live_train_no="47000V427810",
                date="2026-11-27", from_telecode="UCK", to_telecode="JAK",
            )
        self.assertEqual(res_tt, {"parsed": 2})
        self.assertEqual(
            calls,
            [
                ("47000V427810", "2026-11-27", "UCK", "JAK"),
                ("47000K827850", "2026-11-27", "UCK", "JAK"),
                ("47000K827850", "2026-11-24", "UCK", "JAK"),
            ],
        )

        # 前端 ZNV / ZTK 切换按钮与函数标记检查
        html_text = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for marker in (
            "setTrainCodeMode('znv')", "setTrainCodeMode('ztk')", 'id="d-code-mode"',
            'setTrainCodeMode', 'displayTrainCode', 'legAliasNote', 'convertTrainCode',
        ):
            self.assertIn(marker, html_text, f"缺失 ZNV/ZTK 前端标记: {marker}")


class TestAuditFixesRegression(TempDBTestCase):
    def test_geo_state_concurrent_saves_use_unique_temp_files(self):
        from concurrent.futures import ThreadPoolExecutor
        from app import geo

        state_path = Path(self._tmp.name) / "geo_state.json"

        def save_one(i):
            geo.save_geo_state({"completed_tiles": [str(i)]}, state_path)

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(save_one, range(32)))
        saved = json.loads(state_path.read_text(encoding="utf-8"))
        self.assertEqual(len(saved["completed_tiles"]), 1)
        self.assertEqual(list(Path(self._tmp.name).glob("*.tmp")), [])

    def test_nominatim_fallback_query_respects_cooldown(self):
        from app import geo

        with db.tx() as conn:
            conn.execute("INSERT INTO stations(telecode,name,city) VALUES('YNP','延平','南平')")
        calls = []

        def fake_http(url, **kwargs):
            calls.append(url)
            if len(calls) == 1:
                return b"[]"
            return json.dumps([{
                "class": "railway", "type": "station", "lat": "31.2", "lon": "118.1",
                "display_name": "延平站",
            }]).encode("utf-8")

        with mock.patch.object(geo, "_last_nom_ts", 0.0), \
             mock.patch.object(geo.time, "monotonic", return_value=100.0), \
             mock.patch.object(geo.time, "sleep") as sleeper:
            result = geo.manual_nominatim_lookup("YNP", http_fn=fake_http)
        self.assertEqual(result["source"], "nominatim_manual")
        self.assertEqual(len(calls), 2)
        self.assertEqual(sleeper.call_count, 1)
        self.assertAlmostEqual(sleeper.call_args.args[0], geo.NOMINATIM_COOLDOWN_SEC)

    def test_zero_price_ignored_and_emu_tier_not_aliased(self):
        # 实测与估算中的 0 / 非正票价不应参与最低价排序
        leg_zero = {
            "train_no": "5n0000Z1040F",
            "train": "Z104",
            "prices": [{"seat_type": "yz", "price": 0.0}, {"seat_type": "rw", "price": 353.0}],
            "price_est": {"seats": {"yz": {"min": 0}, "yw": {"min": 200.0}}},
        }
        self.assertEqual(transfer._leg_min_price(leg_zero), 353.0)
        leg_only_est = {
            "train_no": "47000K827850",
            "train": "K8278",
            "prices": [{"seat_type": "yz", "price": 0.0}],
            "price_est": {"seats": {"yz": {"min": 0}, "yw": {"min": 180.0}}},
        }
        self.assertEqual(transfer._leg_min_price(leg_only_est), 180.0)
        prices = {("47000K827850", "02", "03"): {"items": [{"seat_type": "yz", "price": 0.0}, {"seat_type": "yw", "price": 95.0}]}}
        self.assertEqual(transfer._raw_leg_cost("47000K827850", "K8278", "2", "3", "UCK", "JAK", 90, prices, {}, {}), 95.0)

        # 动车组 T10（CR400BF-Z）即使按普速/动车分级也不应触发 N/V 别名误匹配
        with db.tx() as conn:
            conn.execute(
                "INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,station_train_date,train_style) VALUES('BJP','北京','T10','240000T1001','2026-11-26','CR400BF-Z')"
            )
        transfer.invalidate_cache()
        self.assertEqual(transfer._train_tier([{"train_no": "240000T1001", "train": "T10"}]), 0)
        # filter_plans 结合 style_map 区分动车组 T10 与普速 N10
        kept = transfer.filter_plans(
            [{"legs": [{"train_no": "240000T1001", "train": "T10"}], "transfers": []}],
            exclude_prefixes="N",
        )
        self.assertEqual(len(kept), 1)

    def test_build_prov_map_uses_geo_coords_fallback(self):
        from app import geo

        cities = ({"ZZX": "未知小城"}, {}, {"神秘小站": "ZZX"})
        fake_idx = geo.StationGeoIndex(
            stations=[{
                "telecode": "ZZX",
                "name": "神秘小站",
                "city": "未知小城",
                "lat": 24.5,
                "lon": 118.1,
                "geo_status": "verified",
            }],
            groups=[],
            pair_overrides=[],
            transit_cities={},
        )
        pmap = transfer._build_prov_map(cities, geo_index=fake_idx)
        self.assertEqual(pmap.get("ZZX"), "福建")
        self.assertEqual(pmap.get("神秘小站"), "福建")

    def test_province_block_unknown_independent_and_tree_prune_live_recalc(self):
        # _prov_allowed 与 filter_plans 支持独立 block_unknown_prov；而 search 在 province_mode="off" 时禁用 block_unknown_prov
        self.assertFalse(transfer._prov_allowed("", set(), set(), block_unknown=True))
        self.assertTrue(transfer._prov_allowed("湖北", set(), set(), block_unknown=True))

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [("AAA", "甲站", "甲市"), ("UUU", "未知站", ""), ("WHN", "武汉", "武汉"), ("BBB", "乙站", "乙市")],
            )
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                [
                    ("T1", "G1", "2026-11-26", 1, "甲站", "AAA", "----", "08:00"),
                    ("T1", "G1", "2026-11-26", 2, "未知站", "UUU", "09:00", "09:05"),
                    ("T2", "G2", "2026-11-26", 1, "未知站", "UUU", "----", "10:00"),
                    ("T2", "G2", "2026-11-26", 2, "乙站", "BBB", "11:00", "----"),
                ],
            )
        plan_unk = {"legs": [{"train": "G1"}, {"train": "G2"}], "transfers": [{"telecode": "UUU", "station": "未知站"}]}
        plan_hb = {"legs": [{"train": "G3"}, {"train": "G4"}], "transfers": [{"telecode": "WHN", "station": "武汉"}]}
        self.assertEqual(len(transfer.filter_plans([plan_unk, plan_hb], block_unknown_prov=True)), 1)
        self.assertEqual(len(transfer.filter_plans([plan_unk, plan_hb], block_unknown_prov=False)), 2)

        transfer.invalidate_cache()
        res_off = transfer.search("甲站", "乙站", "2026-11-26", max_legs=2, province_mode="off", block_unknown_prov=True, expand_city=False)
        self.assertEqual(len(res_off["transfers"]), 1)
        self.assertFalse(res_off["prune_config"]["block_unknown_prov"])
        res_exc = transfer.search("甲站", "乙站", "2026-11-26", max_legs=2, province_mode="exclude", block_unknown_prov=True, expand_city=False)
        self.assertEqual(len(res_exc["transfers"]), 0)
        self.assertTrue(res_exc["prune_config"]["block_unknown_prov"])

        # TreePruneController live 模式裁剪全部叶子后应移除空城市节点并归零 total_states，且支持 市/站 对称撤销
        ctrl = transfer.TreePruneController(pause_after_layer=False)
        ctrl.snapshot = {
            "status": "running",
            "total_states": 5,
            "more_top": False,
            "nodes": [
                {
                    "kind": "city", "label": "九江", "city": "九江", "province": "江西",
                    "count": 5, "min_elapsed_min": 400, "min_cost": 80.0,
                    "children": [
                        {"kind": "station", "label": "九江", "station_key": "JJG", "city": "九江", "province": "江西",
                         "path": ["JJG"], "count": 5, "min_elapsed_min": 400, "min_cost": 80.0}
                    ],
                }
            ],
            "provinces": [
                {
                    "kind": "province", "label": "江西", "province": "江西",
                    "count": 5, "min_elapsed_min": 400, "min_cost": 80.0,
                    "children": [
                        {"kind": "city", "label": "九江", "city": "九江", "province": "江西",
                         "count": 5, "min_elapsed_min": 400, "min_cost": 80.0,
                         "children": [
                             {"kind": "station", "label": "九江", "station_key": "JJG", "city": "九江", "province": "江西",
                              "path": ["JJG"], "count": 5, "min_elapsed_min": 400, "min_cost": 80.0}
                         ]}
                    ],
                }
            ],
            "province_summary": [{"province": "江西", "count": 5, "min_elapsed_min": 400, "min_cost": 80.0}],
        }
        st1 = ctrl.apply_command(prune_stations=["九江"])
        snap1 = st1["tree_snapshot"]
        self.assertEqual(snap1["nodes"], [])
        self.assertEqual(snap1["provinces"], [])
        self.assertEqual(snap1["province_summary"], [])
        self.assertEqual(snap1["total_states"], 0)

        # 对称 unprune: prune 存 "九江市"，unprune 传 "九江" 也应清干净
        ctrl.apply_command(prune_cities=["九江市"], prune_stations=["九江站"])
        ctrl.apply_command(unprune_cities=["九江"], unprune_stations=["九江"])
        with ctrl.lock:
            self.assertEqual(ctrl.pruned_cities, set())
            self.assertEqual(ctrl.pruned_stations, set())

    def test_main_effective_max_legs_price_skip_and_styles(self):
        from app import main as main_mod
        import time

        self.assertEqual(main_mod._effective_max_legs(2, "武汉, 南昌", "and"), 3)
        self.assertEqual(main_mod._effective_max_legs(2, "武汉, 南昌, 合肥, 九江", "and"), 5)
        self.assertEqual(main_mod._effective_max_legs(2, "武汉, 南昌, 合肥, 九江, 福州", "and"), 2)

        # start_transfers 应按 eff_legs 计算 total 并激活 TreePruneController
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [("XMS", "厦门", "厦门"), ("WHN", "武汉", "武汉"), ("NOG", "南昌", "南昌"), ("WHH", "威海", "威海")],
            )
        main_mod.jobs.clear()
        main_mod._job_cancels.clear()
        main_mod._job_trees.clear()

        created_ctrls = []
        def fake_search(*args, **kwargs):
            created_ctrls.append(kwargs.get("tree_ctrl"))
            return {"transfers": [], "direct": [], "prune_config": {}}

        req = main_mod.TransferSearchReq(
            from_station="厦门", to_station="威海", date="2026-11-26",
            max_legs=2, include_stations="武汉, 南昌", include_stations_mode="and",
            tree_prune_mode="live",
        )
        with mock.patch("app.main.transfer.search", side_effect=fake_search):
            res = main_mod.start_transfers(req)
            jid = res["job_id"]
            st = None
            for _ in range(80):
                st = main_mod.job_status(jid)
                if st["status"] != "running":
                    break
                time.sleep(0.02)
        self.assertEqual(st["status"], "done")
        self.assertEqual(st["total"], 7)  # eff_legs=3 -> 5 + (3 - 1)
        self.assertIsNotNone(created_ctrls[0])

        # _price_job: 跳过已有票价(含 zfill(2) 规范化)和缺失 station_no，且同键去重
        with db.tx() as conn:
            conn.executemany(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                                       from_station_no,to_station_no,start_time,arrive_time,duration,can_web_buy,seats,seat_types)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    ("T_CACHED", "G1", "2026-11-26", "XMS", "WHN", "1", "5", "08:00", "10:00", "02:00", "Y", "{}", "OM"),
                    ("T_NO_SNO", "G2", "2026-11-26", "XMS", "WHN", "", "5", "09:00", "11:00", "02:00", "Y", "{}", "OM"),
                    ("T_NEED", "G3", "2026-11-26", "XMS", "WHN", "2", "6", "10:00", "12:00", "02:00", "Y", "{}", "OM"),
                ],
            )
            conn.execute(
                "INSERT INTO prices(train_no,train_date,from_station_no,to_station_no,seat_type,seat_name,price) VALUES('T_CACHED','2026-11-26','01','05','ze','二等座',100.0)"
            )
            conn.execute(
                "INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,station_train_date,train_style) VALUES('XMS','厦门','G3','T_NEED','2026-11-26','CR400AF')"
            )
            conn.execute(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled) VALUES('T_NEED','G3','2026-11-26',2,'厦门','XMS','----','10:00',1)"
            )
        jid_p = main_mod._create_job({"status": "running", "done": 0, "total": 0, "current": "", "errors": []})
        with mock.patch("app.main.crawler.crawl_price") as m_cp:
            main_mod._price_job(jid_p[0], jid_p[1], "XMS", "WHN", "2026-11-26")
        m_cp.assert_called_once_with("T_NEED", "02", "06", "OM", "2026-11-26")

        # /api/timetable, /api/trains, /api/tickets 返回 train_style
        self.assertEqual(main_mod.timetable("T_NEED")["train_style"], "CR400AF")
        t_rows = {r["train_no"]: r for r in main_mod.trains("G3")}
        self.assertEqual(t_rows["T_NEED"].get("train_style"), "CR400AF")
        tk_rows = {r["train_no"]: r for r in main_mod.tickets("厦门", "武汉", "2026-11-26")}
        self.assertEqual(tk_rows["T_NEED"].get("train_style"), "CR400AF")

    def test_crawl_all_timetables_rank_and_frontend_markers(self):
        import crawl_all_timetables as cat

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,station_train_date) VALUES(?,?,?,?,?)",
                [
                    ("XMS", "厦门", "V104", "5nV104", "2026-11-26"),
                    ("XMS", "厦门", "X1", "5nX1", "2026-11-26"),
                    ("XMS", "厦门", "S201", "5nS201", "2026-11-26"),
                    ("XMS", "厦门", "N12", "5nN12", "2026-11-26"),
                ],
            )
        items = cat.collect_timetable_targets("2026-11-26", target_telecodes=None, all_db_trains=False, force=False)
        codes = [x["code"] for x in items]
        self.assertEqual(codes, ["X1", "N12", "V104", "S201"])

        html_text = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for marker in ("function fmtErr(", "function escJsArg(", "l.live_train_no", "saveSearchPrefs()"):
            self.assertIn(marker, html_text, f"缺失审计修复前端标记: {marker}")

    def test_geo_update_station_allows_laos_and_rejects_random_foreign(self):
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [("YTM", "万象", "万象"), ("XMN", "厦门", "厦门")],
            )
        # 南向扩展边界点 (16.5, 102.6) 超出 CHINA_BBOX(min_lat=17.5) 但处于老挝境内范围，允许保存
        res = main_mod.geo_update_station("YTM", main_mod.GeoStationReq(lat=16.5, lon=102.6))
        self.assertAlmostEqual(res["station"]["lat"], 16.5, places=2)
        self.assertAlmostEqual(res["station"]["lon"], 102.6, places=2)

        # 国内车站厦门给予境外坐标应被拒绝
        with self.assertRaises(main_mod.HTTPException) as ctx:
            main_mod.geo_update_station("XMN", main_mod.GeoStationReq(lat=16.5, lon=102.6))
        self.assertEqual(ctx.exception.status_code, 400)

    def test_filter_plans_before_detour_and_dominance_plus_exclude_no_auto_relax(self):
        # 当存在更快的被排除 G 车时，exclude_prefixes="G" 不应被 G 车卡紧 detour_limit_min 或支配放行的 K/D 车，
        # 且 exclude_prefixes 单独设置不得触发 auto_relaxed=True (防止 4x frontier_k 膨胀)
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [("XMS", "厦门", "厦门"), ("HGH", "杭州", "杭州"), ("WHH", "威海", "威海")],
            )
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,?,?,?,?,?,?,1)""",
                [
                    # 被排除的超快 G 车链路: 厦门 08:00 -> 杭州 10:00 -> 威海 12:00 (4h)
                    ("T_G1", "G10", "2026-11-26", 1, "厦门", "XMS", "----", "08:00"),
                    ("T_G1", "G10", "2026-11-26", 2, "杭州", "HGH", "10:00", "10:00"),
                    ("T_G2", "G12", "2026-11-26", 1, "杭州", "HGH", "----", "10:40"),
                    ("T_G2", "G12", "2026-11-26", 2, "威海", "WHH", "12:00", "12:00"),
                    # 合法的非 G 慢车链路: 厦门 08:00 -> 杭州 14:00 -> 威海 22:00 (14h, > 4h*2=8h)
                    ("T_K1", "K10", "2026-11-26", 1, "厦门", "XMS", "----", "08:00"),
                    ("T_K1", "K10", "2026-11-26", 2, "杭州", "HGH", "14:00", "14:00"),
                    ("T_K2", "K12", "2026-11-26", 1, "杭州", "HGH", "----", "14:40"),
                    ("T_K2", "K12", "2026-11-26", 2, "威海", "WHH", "22:00", "22:00"),
                ],
            )

        res = transfer.search(
            "厦门", "威海", "2026-11-26",
            min_wait=30, max_wait=120, max_legs=2,
            exclude_prefixes="G", detour_ratio=1.5, prune_dominated=True,
            expand_city=False, allow_cross_station=False,
        )
        self.assertFalse(res["prune_config"]["auto_relaxed"])
        chains = [tuple(l["train"] for l in p["legs"]) for p in res["transfers"]]
        self.assertIn(("K10", "K12"), chains)
        self.assertNotIn(("G10", "G12"), chains)

    def test_complete_screen_from_tt_across_distant_dates_and_empty_date(self):
        from types import SimpleNamespace
        from app import transfer as tr_mod

        # screen 日期为 2026-11-26 (距 2026-11-01 已超过 7 天) 且缺首末站
        sd_min = tr_mod._date_min("2026-11-26")
        screen = {
            ("T_LONG", sd_min): {
                "code": "K88",
                "start_name": "上海",
                "end_name": "北京",
                "sd_min": sd_min,
                "obs": {
                    "HFH": {"name": "合肥", "telecode": "HFH", "no": 2, "arr": sd_min + 600, "dep": sd_min + 610},
                },
            }
        }
        tt = [
            SimpleNamespace(
                train_no="T_LONG", code="K88", train_date="2026-11-01",
                stops=[
                    {"station_no": 1, "station_name": "上海", "telecode": "SHH", "key": "SHH", "arr": 360, "dep": 360, "enabled": 1},
                    {"station_no": 2, "station_name": "合肥", "telecode": "HFH", "key": "HFH", "arr": 600, "dep": 610, "enabled": 1},
                    {"station_no": 3, "station_name": "北京", "telecode": "BJP", "key": "BJP", "arr": 1080, "dep": 1080, "enabled": 1},
                ],
            )
        ]
        tr_mod._complete_screen_from_tt(screen, tt)
        obs = screen[("T_LONG", sd_min)]["obs"]
        self.assertIn("SHH", obs)
        self.assertIn("BJP", obs)
        self.assertTrue(obs["SHH"].get("bridged"))
        self.assertEqual(obs["BJP"]["arr"], sd_min + 1080)

    def test_empty_screen_ingest_cleans_stale_and_clear_cache_keeps_empty_date(self):
        from app import importer

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,station_train_date) VALUES(?,?,?,?,?)",
                [
                    ("XMS", "厦门", "G1", "T1", "2026-11-26"),
                    ("XMS", "厦门", "G2", "T2", "2026-11-25"),
                    ("XMS", "厦门", "G3", "T3", ""),
                ],
            )
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time) VALUES(?,?,?,?,?,?,?,?)",
                [
                    ("T2", "G2", "2026-11-25", 1, "厦门", "XMS", "----", "08:00"),
                    ("T3", "G3", "", 1, "厦门", "XMS", "----", "09:00"),
                ],
            )
        # 空大屏写入清理当日过时车次
        importer.ingest('{"data": []}', api_type="station_screen", source="test", ctx={"station": "XMS", "date": "20261126"})
        rows_26 = db.rows("SELECT train_no FROM station_trains WHERE station_telecode='XMS' AND station_train_date='2026-11-26'")
        self.assertEqual(rows_26, [])

        # clear_cache(before_date='2026-11-26') 只清理早于该日期的有效日期行，不得误删空日期行
        db.clear_cache(before_date="2026-11-26")
        st_left = [r["train_no"] for r in db.rows("SELECT train_no FROM station_trains ORDER BY train_no")]
        tt_left = [r["train_no"] for r in db.rows("SELECT train_no FROM train_stops ORDER BY train_no")]
        self.assertEqual(st_left, ["T3"])
        self.assertEqual(tt_left, ["T3"])

    def test_multiday_price_lookup_and_zero_duration_guard(self):
        from app import transfer as tr_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [("XMS", "厦门", "厦门"), ("HGH", "杭州", "杭州"), ("WHH", "威海", "威海")],
            )
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,?,?,?,?,?,?,1)""",
                [
                    # 合法多日接续: D+0 20:00 厦门 -> D+1 08:00 杭州；D+1 09:00 杭州 -> D+1 15:00 威海
                    ("T_M1", "K101", "2026-11-26", 1, "厦门", "XMS", "----", "20:00"),
                    ("T_M1", "K101", "2026-11-26", 2, "杭州", "HGH", "08:00", "08:00"),
                    ("T_M2", "K102", "2026-11-26", 1, "杭州", "HGH", "----", "09:00"),
                    ("T_M2", "K102", "2026-11-26", 2, "威海", "WHH", "15:00", "15:00"),
                    # 0 时长幽灵记录，应被跳过
                    ("T_ZERO", "K999", "2026-11-26", 1, "厦门", "XMS", "----", "10:00"),
                    ("T_ZERO", "K999", "2026-11-26", 2, "杭州", "HGH", "10:00", "10:00"),
                ],
            )
            # 为 K102 同时写入 D+0(100元) 和 D+1(150元) 票价，跨天第2程(D+1)应精确命中 150 元且 stale=False
            conn.executemany(
                "INSERT INTO prices(train_no,train_date,from_station_no,to_station_no,seat_type,seat_name,price) VALUES(?,?,?,?,?,?,?)",
                [
                    ("T_M2", "2026-11-26", "01", "02", "yz", "硬座", 100.0),
                    ("T_M2", "2026-11-27", "01", "02", "yz", "硬座", 150.0),
                ],
            )
        res = transfer.search(
            "厦门", "威海", "2026-11-26",
            min_wait=30, max_wait=180, max_legs=2, expand_city=False, allow_cross_station=False,
        )
        all_chains = {tuple(l["train"] for l in p["legs"]): p for p in res["transfers"]}
        self.assertIn(("K101", "K102"), all_chains)
        self.assertNotIn(("K999", "K102"), all_chains)
        leg2 = all_chains[("K101", "K102")]["legs"][1]
        self.assertEqual(leg2["depart"][:10], "2026-11-27")
        self.assertFalse(leg2.get("price_stale"))
        self.assertEqual(leg2["prices"][0]["price"], 150.0)
        self.assertEqual(tr_mod._pick_price_rec({"items": [{"price": 100}], "date": "2026-11-26", "stale": True, "by_date": {"2026-11-27": [{"price": 150}]}}, "2026-11-27"), ([{"price": 150}], "2026-11-27", False))

    def test_route_job_price_zfill_and_tree_ctrl_cross_station_adaptive(self):
        from app import main as main_mod
        from app import transfer as tr_mod
        import time

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [("XMS", "厦门", "厦门"), ("WHH", "威海", "威海")],
            )
            conn.executemany(
                "INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,station_train_date) VALUES(?,?,?,?,?)",
                [("XMS", "厦门", "K10", "T_R1", "2026-11-26")],
            )
            conn.executemany(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                                       from_station_no,to_station_no,start_time,arrive_time,duration,can_web_buy,seats,seat_types)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    ("T_R1", "K10", "2026-11-26", "XMS", "WHH", "1", "8", "08:00", "20:00", "12:00", "Y", "{}", "13"),
                    ("T_R2", "K11", "2026-11-26", "XMS", "WHH", "", "8", "09:00", "21:00", "12:00", "Y", "{}", "13"),
                ],
            )
        jid, ev = main_mod._create_job({"status": "running", "done": 0, "total": 0, "phase": "init", "current": "", "log": [], "errors": []})
        with mock.patch("app.main.crawler.crawl_station_trains", return_value={"parsed": 1}), \
             mock.patch("app.main.crawler.crawl_timetable"), \
             mock.patch("app.main.crawler.crawl_tickets"), \
             mock.patch("app.main.crawler.crawl_price") as m_cp:
            main_mod._route_job(jid, ev, "XMS", "WHH", "2026-11-26", True, "single", None, None)
        m_cp.assert_called_once_with("T_R1", "01", "08", "13", "2026-11-26")

        # TreePruneController: live 自适应冷却随构建耗时增大 + 异站双端剪枝
        ctrl = tr_mod.TreePruneController(pause_after_layer=False)
        self.assertFalse(ctrl.has_rules())
        ctrl.update_live_snapshot(
            [], 1, 3, "running",
            lambda *a: (time.sleep(0.25), {"total_states": 1, "provinces": [], "nodes": [], "province_summary": []})[1],
            force=True,
        )
        self.assertGreaterEqual(ctrl._live_cooldown, 0.5)
        ctrl.apply_command(prune_stations=["BJP"])
        self.assertTrue(ctrl.has_rules())
        self.assertTrue(ctrl.is_cross_dep_pruned([], "北京", "BJP", "北京"))
        ctrl.apply_command(unprune_stations=["BJP"])
        ctrl.apply_command(prune_cities=["北京"])
        self.assertTrue(ctrl.is_cross_dep_pruned([], "北京", "BXP", "北京西"))


class TestTrainFeaturesAndBadges(TempDBTestCase):
    def test_parsers_and_sample_feature_extraction(self):
        # 1. 真实样本：leftTicket_BJP_SHH.json & queryTrainByStation_BJP.json
        lt_payload = json.loads((SAMPLES / "leftTicket_BJP_SHH.json").read_text(encoding="utf-8"))
        lt_rows = parsers.parse_left_ticket(lt_payload, {"date": "2026-11-20"})
        self.assertGreater(len(lt_rows), 10)
        # 样本中所有解析记录均包含新标志字段键
        for r in lt_rows:
            self.assertIn("exchange_train_flag", r)
            self.assertIn("dw_flag", r)
            self.assertIn("train_flag", r)
        # 从真实样本应能提取到 复兴号 / 智能动车 / 静 / 兑 等至少若干特征
        lt_feats = [
            parsers.extract_train_features(
                dw_flag=r["dw_flag"],
                exchange_train_flag=r["exchange_train_flag"],
                train_flag=r["train_flag"],
            )
            for r in lt_rows
        ]
        self.assertTrue(any(f["is_fuxing"] for f in lt_feats))
        self.assertTrue(any(f["is_smart"] for f in lt_feats))
        self.assertTrue(any("兑" in f["tags"] or "静" in f["tags"] for f in lt_feats))

        scr_payload = json.loads((SAMPLES / "queryTrainByStation_BJP.json").read_text(encoding="utf-8"))
        scr_rows = parsers.parse_station_screen(scr_payload, {"station": "BJP", "date": "2026-11-20"})
        self.assertGreater(len(scr_rows), 10)
        self.assertTrue(any(r.get("train_flag") for r in scr_rows))
        scr_feats = [
            parsers.extract_train_features(
                train_style=r.get("train_style") or r.get("jiaolu_train_style"),
                train_flag=r.get("train_flag"),
            )
            for r in scr_rows
        ]
        self.assertTrue(any(f["style"] for f in scr_feats))
        self.assertTrue(any(f["is_fuxing"] for f in scr_feats))

        # 2. 全量标志位矩阵：智(5 / #Z / -S/-AS/-BS/-Z)、复(1 / CR / ZL200J)、静(Q)、馨(R)、动感号(D)、铺(p6)、敬(p7)、兑(ex=1)
        f_full = parsers.extract_train_features(
            train_style="CR400BF-Z_重联",
            dw_flag="5#1#Q#0#0#D#1#1",
            exchange_train_flag="1",
            train_flag="",
        )
        self.assertEqual(f_full["style"], "CR400BF-Z")
        self.assertTrue(f_full["is_smart"])
        self.assertTrue(f_full["is_fuxing"])
        self.assertEqual(f_full["tags"], ["静", "动感号", "铺", "敬", "兑"])

        f_sleep = parsers.extract_train_features(train_style="CRH1E", dw_flag="0#0#R#0#0#0#1#z")
        self.assertFalse(f_sleep["is_smart"])
        self.assertFalse(f_sleep["is_fuxing"])
        self.assertEqual(f_sleep["tags"], ["馨", "铺"])

        for smart_style in ("CR400AF-S", "CR400BF-AS", "CR400BF-BS", "CR400AF-Z"):
            fs = parsers.extract_train_features(train_style=smart_style)
            self.assertTrue(fs["is_smart"], smart_style)
            self.assertTrue(fs["is_fuxing"], smart_style)

        for fx_style in ("CR400BF", "CR200J", "ZL200J"):
            ff = parsers.extract_train_features(train_style=fx_style)
            self.assertFalse(ff["is_smart"], fx_style)
            self.assertTrue(ff["is_fuxing"], fx_style)

        f_crh = parsers.extract_train_features(train_style="CRH1A")
        self.assertEqual(f_crh["style"], "CRH1A")
        self.assertFalse(f_crh["is_smart"])
        self.assertFalse(f_crh["is_fuxing"])

        f_tf = parsers.extract_train_features(train_flag="Q1#Z#1")
        self.assertTrue(f_tf["is_smart"])
        self.assertTrue(f_tf["is_fuxing"])
        self.assertEqual(f_tf["tags"], ["静"])

    def test_legacy_db_migration_and_backfill_preserves_newer_seats(self):
        import sqlite3

        # 构造缺少新列的旧版库：验证 init_db() 自动加列 + 从 raw_payloads 回填且不覆盖更新后的 seats/raw_id
        db.close_conn()
        legacy_path = Path(self._tmp.name) / "legacy.db"
        conn = sqlite3.connect(legacy_path)
        conn.executescript("""
            CREATE TABLE raw_payloads(id INTEGER PRIMARY KEY AUTOINCREMENT, api_type TEXT NOT NULL, params TEXT, source TEXT NOT NULL, fetched_at TEXT NOT NULL, payload TEXT NOT NULL);
            CREATE TABLE station_trains(
              id INTEGER PRIMARY KEY AUTOINCREMENT, station_telecode TEXT NOT NULL, station_name TEXT,
              query_date TEXT, station_train_code TEXT NOT NULL, train_no TEXT, station_train_date TEXT,
              start_train_date TEXT, station_no INTEGER, arrive_time TEXT, start_time TEXT, stopover_time TEXT,
              arrive_day_diff INTEGER, start_day_diff INTEGER, start_station_name TEXT, start_station_telecode TEXT,
              end_station_name TEXT, end_station_telecode TEXT, train_class_name TEXT, seat_types TEXT,
              running_fig TEXT, train_style TEXT, jiaolu_train_style TEXT, start_start_time TEXT,
              end_arrive_time TEXT, running_time TEXT, distance INTEGER, raw_id INTEGER,
              UNIQUE(station_telecode, station_train_code, station_train_date)
            );
            CREATE TABLE tickets(
              id INTEGER PRIMARY KEY AUTOINCREMENT, train_no TEXT NOT NULL, station_train_code TEXT,
              train_date TEXT NOT NULL, from_telecode TEXT, to_telecode TEXT, from_station_no TEXT,
              to_station_no TEXT, start_time TEXT, arrive_time TEXT, duration TEXT, can_web_buy TEXT,
              seat_types TEXT, seats TEXT, raw_id INTEGER,
              UNIQUE(train_no, train_date, from_telecode, to_telecode)
            );
        """)
        fields = [""] * 58
        fields[2] = "240000G1010A"
        fields[3] = "G101"
        fields[6] = "BJP"
        fields[7] = "SHH"
        fields[8] = "08:00"
        fields[9] = "12:30"
        fields[10] = "04:30"
        fields[11] = "Y"
        fields[13] = "20261128"
        fields[16] = "01"
        fields[17] = "05"
        fields[30] = "10"  # 旧 payload 中的 ze
        fields[35] = "O"
        fields[36] = "1"
        fields[46] = "5#1#Q#0#0#0#1#1"
        fields[57] = "Q1#Z#1"
        lt_js = json.dumps({"data": {"result": ["|".join(fields)]}})
        scr_js = json.dumps({
            "data": [{
                "station_train_code": "G101", "train_no": "240000G1010A",
                "station_telecode": "BJP", "station_name": "北京南",
                "train_style": "CR400BF-Z", "train_flag": "Q1#Z#1",
                "start_train_date": "20261128",
            }]
        })
        conn.execute(
            "INSERT INTO raw_payloads(id,api_type,params,source,fetched_at,payload) VALUES(1,'left_ticket',?,?,?,?,?)"[:0]
            or "INSERT INTO raw_payloads(id,api_type,params,source,fetched_at,payload) VALUES(1,'left_ticket','{}','test','2026-11-27T08:00:00',?)",
            (lt_js,),
        )
        conn.execute(
            "INSERT INTO raw_payloads(id,api_type,params,source,fetched_at,payload) VALUES(2,'station_screen',?,?,?,?)",
            (json.dumps({"station": "BJP", "date": "2026-11-28"}), "test", "2026-11-27T08:00:00", scr_js),
        )
        # 故意写入较新的 seats / raw_id=99，回填新列时绝不能覆盖已有 seats/raw_id
        conn.execute(
            """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                                   from_station_no,to_station_no,start_time,arrive_time,duration,can_web_buy,seat_types,seats,raw_id)
               VALUES('240000G1010A','G101','2026-11-28','BJP','SHH','01','05','08:00','12:30','04:30','Y','O','{"ze":"无"}',99)"""
        )
        conn.execute(
            """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                                          station_train_date,start_train_date,train_style,raw_id)
               VALUES('BJP','北京南','2026-11-28','G101','240000G1010A','2026-11-28','2026-11-28','CR400BF-Z',2)"""
        )
        conn.commit()
        conn.close()

        db.DB_PATH = legacy_path
        db.init_db()

        tk = db.rows("SELECT seats,raw_id,exchange_train_flag,dw_flag,train_flag FROM tickets WHERE train_no='240000G1010A'")[0]
        self.assertEqual(tk["seats"], '{"ze":"无"}')
        self.assertEqual(tk["raw_id"], 99)
        self.assertEqual(tk["exchange_train_flag"], "1")
        self.assertEqual(tk["dw_flag"], "5#1#Q#0#0#0#1#1")
        self.assertEqual(tk["train_flag"], "Q1#Z#1")

        st = db.rows("SELECT train_style,train_flag FROM station_trains WHERE train_no='240000G1010A'")[0]
        self.assertEqual(st["train_style"], "CR400BF-Z")
        self.assertEqual(st["train_flag"], "Q1#Z#1")

    def test_search_and_browse_endpoints_expose_features_and_root_fallback(self):
        from app import main as main_mod

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [("BJP", "北京", "北京"), ("TJP", "天津", "天津"), ("SHH", "上海", "上海")],
            )
            # 大屏记录 train_no 版本位不同 (..0A)，时刻表与余票用 ..0C，验证 10 位根码+车次号只读外观兜底
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                                              station_train_date,start_train_date,station_no,arrive_time,start_time,
                                              train_style,train_flag)
                   VALUES('BJP','北京','2026-11-28','G101','240000G1010A','2026-11-28','2026-11-28',1,'----','08:00','CR400BF-AS','Q1#Z#1')"""
            )
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,?,?,?,?,?,?,1)""",
                [
                    ("240000G1010C", "G101", "2026-11-28", 1, "北京", "BJP", "----", "08:00"),
                    ("240000G1010C", "G101", "2026-11-28", 2, "天津", "TJP", "08:35", "08:40"),
                    ("240000G20201", "G202", "2026-11-28", 1, "天津", "TJP", "----", "09:30"),
                    ("240000G20201", "G202", "2026-11-28", 2, "上海", "SHH", "14:00", "14:00"),
                ],
            )
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,train_no,
                                              station_train_date,start_train_date,station_no,arrive_time,start_time,
                                              train_style,train_flag)
                   VALUES('TJP','天津','2026-11-28','G202','240000G20209','2026-11-28','2026-11-28',1,'----','09:30','CRH1A','')"""
            )
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                                       from_station_no,to_station_no,start_time,arrive_time,duration,can_web_buy,
                                       seats,seat_types,exchange_train_flag,dw_flag,train_flag)
                   VALUES('240000G1010C','G101','2026-11-28','BJP','TJP','01','02','08:00','08:35','00:35','Y',
                          '{"ze":"有"}','O','1','5#1#Q#0#0#0#z#1','')"""
            )

        res = transfer.search("北京", "上海", "2026-11-28", min_wait=20, max_wait=180, max_legs=2, expand_city=False)
        self.assertEqual(len(res["transfers"]), 1)
        leg1, leg2 = res["transfers"][0]["legs"]
        self.assertEqual(leg1["train_style"], "CR400BF-AS")
        self.assertTrue(leg1["is_smart"])
        self.assertTrue(leg1["is_fuxing"])
        self.assertEqual(leg1["train_tags"], ["静", "敬", "兑"])
        self.assertEqual(leg2["train_style"], "CRH1A")
        self.assertFalse(leg2.get("is_smart"))
        self.assertFalse(leg2.get("is_fuxing"))

        tk_api = main_mod.tickets("BJP", "TJP", "2026-11-28")
        self.assertEqual(tk_api[0]["train_style"], "CR400BF-AS")
        self.assertTrue(tk_api[0]["is_smart"])
        self.assertEqual(tk_api[0]["train_tags"], ["静", "敬", "兑"])

        tt_api = main_mod.timetable("240000G1010C")
        self.assertEqual(tt_api["train_style"], "CR400BF-AS")
        self.assertTrue(tt_api["is_smart"])
        self.assertIn("敬", tt_api["train_tags"])

        tr_api = main_mod.trains("G101")
        self.assertEqual(tr_api[0]["train_style"], "CR400BF-AS")
        self.assertTrue(tr_api[0]["is_fuxing"])

        st_api = main_mod.station_trains("BJP", "2026-11-28")
        self.assertEqual(st_api[0]["train_style"], "CR400BF-AS")
        self.assertIn("静", st_api[0]["train_tags"])

    def test_plan_tickets_bounded_style_screens_and_dedup(self):
        from datetime import timedelta
        from app import main as main_mod

        today_str = db.cn_today().isoformat()
        fut_str = (db.cn_today() + timedelta(days=2)).isoformat()
        past_str = (db.cn_today() - timedelta(days=2)).isoformat()

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [
                    ("SHH", "上海", "上海"),
                    ("NJH", "南京", "南京"),
                    ("HGH", "杭州", "杭州"),
                    ("WHN", "武汉", "武汉"),
                    ("XMS", "厦门", "厦门"),
                ],
            )

        legs = [
            # SHH 覆盖 2 条缺车型行程段（最高优先级）
            {"key": "1", "train_no": "T_S1", "train": "G1", "from": "SHH", "to": "NJH", "date": fut_str},
            {"key": "2", "train_no": "T_S2", "train": "G2", "from": "SHH", "to": "HGH", "date": fut_str},
            # NJH 覆盖 2 条
            {"key": "3", "train_no": "T_N1", "train": "G3", "from": "NJH", "to": "WHN", "date": fut_str},
            {"key": "4", "train_no": "T_N2", "train": "G4", "from": "NJH", "to": "SHH", "date": fut_str},
            # HGH 仅 1 条（超出 max_style_screens=2 上限，不应被请求）
            {"key": "5", "train_no": "T_H1", "train": "D5", "from": "HGH", "to": "XMS", "date": fut_str},
            # 过去日期不应查余票也不应补查大屏
            {"key": "6", "train_no": "T_P1", "train": "K6", "from": "XMS", "to": "SHH", "date": past_str},
        ]

        def fake_crawl_screen(telecode, date):
            if telecode == "SHH":
                with db.tx() as conn:
                    conn.executemany(
                        """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,
                                                      train_no,station_train_date,start_train_date,train_style,train_flag)
                           VALUES(?,?,?,?,?,?,?,?,?)""",
                        [
                            ("SHH", "上海", date, "G1", "T_S1", date, date, "CR400BF", ""),
                            ("SHH", "上海", date, "G2", "T_S2", date, date, "CR400AF-S", "Q1#Z#1"),
                        ],
                    )
            elif telecode == "NJH":
                with db.tx() as conn:
                    conn.execute(
                        """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,
                                                      train_no,station_train_date,start_train_date,train_style,train_flag)
                           VALUES('NJH','南京',?,'G3','T_N1',?,?,'CRH1A','')""",
                        (date, date, date),
                    )
            return {"parsed": 1}

        jid, ev = main_mod._create_job({"status": "running", "done": 0, "total": 0, "errors": [], "result": {}})
        with mock.patch("app.main.crawler.crawl_tickets"), \
             mock.patch("app.main.crawler.crawl_price"), \
             mock.patch("app.main.crawler.crawl_station_trains", side_effect=fake_crawl_screen) as m_scr:
            main_mod._plan_tickets_job(jid, ev, legs, fetch_styles=True, max_style_screens=2)

        called = [c.args for c in m_scr.call_args_list]
        self.assertEqual(len(called), 2)
        self.assertEqual({tc for tc, _ in called}, {"SHH", "NJH"})
        self.assertTrue(all(d >= today_str for _, d in called))

        res = main_mod.jobs[jid]["result"]
        self.assertEqual(res["1"]["train_style"], "CR400BF")
        self.assertTrue(res["1"]["is_fuxing"])
        self.assertEqual(res["2"]["train_style"], "CR400AF-S")
        self.assertTrue(res["2"]["is_smart"])
        self.assertIn("静", res["2"]["train_tags"])
        self.assertEqual(res["3"]["train_style"], "CRH1A")
        self.assertFalse(res["3"].get("is_fuxing"))

        # 重复执行同样缺失车型补查（含已有库/已尝试标记），SHH/NJH/HGH 若已尝试/入库不重复抓取 SHH & NJH
        jid2, ev2 = main_mod._create_job({"status": "running", "done": 0, "total": 0, "errors": [], "result": {}})
        with mock.patch("app.main.crawler.crawl_tickets"), \
             mock.patch("app.main.crawler.crawl_price"), \
             mock.patch("app.main.crawler.crawl_station_trains", side_effect=fake_crawl_screen) as m_scr2:
            main_mod._plan_tickets_job(jid2, ev2, legs[:4], fetch_styles=True, max_style_screens=2)
        self.assertEqual(m_scr2.call_count, 0)

        # /api/crawl/tickets with_styles=True 只为始发站补抓一次，且大屏报错不阻断余票返回
        with mock.patch("app.main.crawler.crawl_tickets", return_value={"saved": 5}), \
             mock.patch("app.main.crawler.crawl_station_trains", side_effect=RuntimeError("mock screen fail")) as m_tscr:
            tk_res = main_mod.crawl_tickets(
                main_mod.TicketReq(from_station="HGH", to_station="XMS", date=fut_str, with_styles=True)
            )
        self.assertEqual(tk_res["saved"], 5)
        self.assertEqual(m_tscr.call_count, 1)

    def test_frontend_ui_badges_and_auto_style_hooks(self):
        html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for token in (
            "function styleBadges(arg)",
            "rail-badges",
            'id="s-auto-style"',
            'id="c-styles"',
            "fetch_styles",
            "智能动车",
            "复兴号",
            "l.train_tags",
            "l.is_smart",
            "l.is_fuxing",
            "with_styles",
        ):
            self.assertIn(token, html)

    def test_ticket_query_controls_and_status_filter_wiring(self):
        html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for token in (
            'id="s-query-mode"',
            'id="s-seat-options"',
            'id="s-status-available"',
            'id="s-status-waitlist"',
            'id="s-status-not-waitlist"',
            'id="s-status-unknown"',
            'id="s-status-level"',
            "function seatStatus(l,seat,level=currentStatusLevel())",
            "seat_types:selectedSeatTypes()",
            "match_level:currentStatusLevel()",
            "activeStatuses.includes(seatStatus(l,s,statusLevel).status)",
        ):
            self.assertIn(token, html)

    def test_custom_cross_station_controls_and_payload_wiring(self):
        html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for token in (
            'id="s-cross-station-mode"',
            'id="s-cross-custom-area"',
            'id="s-xcross-mode"',
            'id="s-xcross-chips"',
            "xcross:{mode:'s-xcross-mode'",
            "cross_mode:customCrossActive?'custom':'radius'",
            "cross_stations:customCrossActive?xcrossStations:[]",
            "cross_station_query:customCrossActive?xcrossQuery:''",
            "cross_station_mode:customCrossActive?xcrossMode:null",
            "custom_cross_stations",
            "custom_cross_stations",
            # 实验性地理闸门只管依赖坐标的参数，自定义站集不得被一起禁用
            "const allowCross=!isDirect&&(!geoOff||customCrossActive)&&raw.transferScope!=='only_same'",
            "const gateLock=off&&!customCrossModeActive();",
            'id="s-cross-custom-box"',
            "$('s-cross-station-mode').onchange=()=>{crossPrefsChanged();applyGeoGate();}",
            "自定义异站选站不依赖坐标，仍然生效",
        ):
            self.assertIn(token, html)


class TestRailLineInference(TempDBTestCase):
    def test_all_line_stations_exist_in_official_station_names(self):
        from app import rail_lines

        official = {s["name"] for s in parsers.parse_stations((SAMPLES / "station_name.js").read_text(encoding="utf-8"))}
        missing = []
        for lname, _, _, paths in rail_lines.LINE_DEFS:
            for path in paths:
                for st in path:
                    if st not in official:
                        missing.append((lname, st))
        for pair in list(rail_lines.AMBIGUOUS_NONSTOP_PAIRS) + list(rail_lines.SAME_HUB_APPROACHES):
            for st in pair:
                if st not in official:
                    missing.append(("pair", st))
        self.assertEqual(missing, [])

    def test_certain_vs_ambiguous_fujian_and_trunk_corridors(self):
        from app import rail_lines

        # 1. 福州→延平：绝对确定走合福高铁
        r_hf = rail_lines.infer_leg_lines("福州", "延平", train_code="G163", train_style="CR400BF-Z")
        self.assertIsNotNone(r_hf)
        self.assertTrue(r_hf["certain"])
        self.assertEqual(r_hf["summary"], "合福高铁")
        self.assertEqual(r_hf["certain_summary"], "合福高铁")

        # 2. 厦门北→漳州 一站直达：杭深/龙厦/甬广三线共廊，不盲目拍板
        r_xz = rail_lines.infer_leg_lines("厦门北", "漳州", train_code="G325", train_style="CR400BF")
        self.assertIsNotNone(r_xz)
        self.assertFalse(r_xz["certain"])
        self.assertEqual(r_xz["certain_summary"], "")
        self.assertEqual(set(r_xz["segments"][0]["lines"]), {"甬广高铁(福厦段)", "杭深线", "龙厦线"})
        self.assertTrue(r_xz["summary"].endswith("?"))

        # 2b. 停靠角美：剔除甬广高铁(福厦段)，缩窄为 杭深线/龙厦线
        r_jm = rail_lines.infer_leg_lines("厦门北", "漳州", train_code="D6412", stop_names=["厦门北", "角美", "漳州"])
        self.assertFalse(r_jm["certain"])
        self.assertEqual(set(r_jm["segments"][0]["lines"]), {"杭深线", "龙厦线"})

        # 2c. 普速 K 车走 厦门北→漳州：杭深与福厦高铁不跑普速 K，收窄至 龙厦线
        r_k = rail_lines.infer_leg_lines("厦门北", "漳州", train_code="K904")
        self.assertTrue(r_k["certain"])
        self.assertEqual(r_k["summary"], "龙厦线")

        # 3. 同城枢纽接入吸收：福州→福州南→泉州南→厦门北，靠泉州南确定整段走 甬广高铁(福厦段)
        r_fg = rail_lines.infer_leg_lines(
            "福州", "厦门北", train_code="G1651", stop_names=["福州", "福州南", "福清西", "泉州南", "厦门北"]
        )
        self.assertTrue(r_fg["certain"])
        self.assertEqual(r_fg["summary"], "甬广高铁(福厦段)")

        # 4. 前确定 + 后共廊待定：福州南→泉州南→厦门北→漳州
        r_mix = rail_lines.infer_leg_lines(
            "福州南", "漳州", train_code="G1651", stop_names=["福州南", "泉州南", "厦门北", "漳州"]
        )
        self.assertFalse(r_mix["certain"])
        self.assertEqual(r_mix["certain_summary"], "甬广高铁(福厦段) → 待定")

        # 5. 跨线串联：福州→延平→上饶→南昌西 => 合福高铁 → 沪昆高铁
        r_cross = rail_lines.infer_leg_lines(
            "福州", "南昌西", train_code="G168", stop_names=["福州", "延平", "上饶", "南昌西"]
        )
        self.assertTrue(r_cross["certain"])
        self.assertEqual(r_cross["summary"], "合福高铁 → 沪昆高铁")

        # 6. 杭州东→福州：直跳防误判；停延平 vs 停温州南分别消歧
        r_hz_fz = rail_lines.infer_leg_lines("杭州东", "福州", train_code="G163")
        self.assertFalse(r_hz_fz["certain"])
        r_hz_hf = rail_lines.infer_leg_lines("杭州东", "福州", train_code="G163", stop_names=["杭州东", "上饶", "延平", "福州"])
        self.assertTrue(r_hz_hf["certain"])
        self.assertEqual(r_hz_hf["summary"], "沪昆高铁 → 合福高铁")
        r_hz_hs = rail_lines.infer_leg_lines("杭州东", "福州", train_code="D3201", stop_names=["杭州东", "宁波", "温州南", "福州"])
        self.assertTrue(r_hz_hs["certain"])
        self.assertEqual(r_hz_hs["summary"], "杭深线")

        # 7. 牵引制式与车型区分共站平行线（南京→上海）：G 走沪宁城际、K/CR200J 走京沪线、未知车型 D 保留双候选
        self.assertEqual(rail_lines.infer_leg_lines("南京", "上海", train_code="G7001")["summary"], "沪宁城际")
        self.assertEqual(rail_lines.infer_leg_lines("南京", "上海", train_code="K155")["summary"], "京沪线")
        self.assertEqual(
            rail_lines.infer_leg_lines("南京", "上海", train_code="D701", train_style="CR200J")["summary"],
            "京沪线",
        )
        r_d_unk = rail_lines.infer_leg_lines("南京", "上海", train_code="D305")
        self.assertFalse(r_d_unk["certain"])
        self.assertEqual(set(r_d_unk["segments"][0]["lines"]), {"沪宁城际", "京沪线"})

    def test_line_metadata_is_attached_only_to_certain_segments(self):
        from app import rail_lines

        r_hf = rail_lines.infer_leg_lines("福州", "延平", train_code="G163", train_style="CR400BF-Z")
        self.assertEqual(
            r_hf["segments"][0]["line_meta"],
            {"design_speed_kmh": 350, "operating_speed_kmh": 300, "track_type": "无砟"},
        )
        r_xz = rail_lines.infer_leg_lines("厦门北", "漳州", train_code="G325", train_style="CR400BF")
        self.assertNotIn("line_meta", r_xz["segments"][0])
        r_mix = rail_lines.infer_leg_lines(
            "福州南", "漳州", train_code="G1651",
            stop_names=["福州南", "泉州南", "厦门北", "漳州"],
        )
        self.assertEqual(r_mix["segments"][0]["line_meta"]["design_speed_kmh"], 350)
        self.assertNotIn("line_meta", r_mix["segments"][1])
        for name, _, _, _ in rail_lines.LINE_DEFS:
            self.assertEqual(
                set(rail_lines.line_metadata(name)),
                {"design_speed_kmh", "operating_speed_kmh", "track_type"},
            )

    def test_schedule_speed_requires_certain_line_and_valid_distance(self):
        from app import rail_lines

        certain = rail_lines.infer_leg_lines("福州", "延平", train_code="G163", train_style="CR400BF-Z")
        rail_lines.attach_schedule_speed(certain, 200, 40)
        self.assertEqual(certain["schedule_speed"]["avg_kmh"], 300.0)
        self.assertEqual(certain["schedule_speed"]["distance_km"], 200.0)
        self.assertEqual(certain["schedule_speed"]["duration_min"], 40)

        candidate = rail_lines.infer_leg_lines("厦门北", "漳州", train_code="G325", train_style="CR400BF")
        rail_lines.attach_schedule_speed(candidate, 60, 19)
        self.assertNotIn("schedule_speed", candidate)
        for km, minutes in ((None, 40), (0, 40), (-1, 40), (200, None), (200, 0), (1000, 60)):
            fresh = rail_lines.infer_leg_lines("福州", "延平", train_code="G163", train_style="CR400BF-Z")
            rail_lines.attach_schedule_speed(fresh, km, minutes)
            self.assertNotIn("schedule_speed", fresh)

    def test_schedule_speed_normalizes_legacy_text_distances(self):
        from app import rail_lines

        with db.tx() as conn:
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                     station_train_date,station_no,distance) VALUES(?,?,?,?,?,?,?)""",
                [
                    ("FZS", "福州", "G168", "TN_TEXT_DIST", "2026-11-20", 1, "100"),
                    ("YPS", "延平", "G168", "TN_TEXT_DIST", "2026-11-20", 2, "220"),
                ],
            )
        distances = transfer.load_leg_distances(["TN_TEXT_DIST"])
        self.assertEqual(distances[("TN_TEXT_DIST", "FZS")], 100)
        self.assertEqual(distances[("TN_TEXT_DIST", "YPS")], 220)
        rl = rail_lines.infer_leg_lines("福州", "延平", train_code="G168", train_style="CR400BF-Z")
        leg = {"rail_lines": rl, "train_no": "TN_TEXT_DIST", "from_telecode": "FZS",
               "to_telecode": "YPS", "duration_min": 60}
        transfer.attach_leg_schedule_speed(leg, distances)
        self.assertEqual(rl["schedule_speed"]["avg_kmh"], 120.0)

    def test_timetable_duration_handles_midnight_and_missing_terminal_departure(self):
        from app import main as main_mod

        stops = [
            {"start_time": "23:50", "arrive_time": "----"},
            {"start_time": "00:05", "arrive_time": "00:03"},
            {"start_time": "----", "arrive_time": "06:10"},
        ]
        self.assertEqual(main_mod._timetable_duration_min(stops), 380)

    def test_conflicting_official_distances_are_not_used_for_speed(self):
        from app import rail_lines, transfer

        with db.tx() as conn:
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,station_train_code,train_no,
                                              station_train_date,station_no,distance)
                   VALUES(?,?,?,?,?,?,?)""",
                [
                    ("FZS", "福州", "G168", "TN_CONFLICT", "2026-11-28", 1, 0),
                    ("YPS", "延平", "G168", "TN_CONFLICT", "2026-11-28", 3, 200),
                    ("FZS", "福州", "G168", "TN_CONFLICT", "2026-11-29", 1, 10),
                ],
            )
        distances = transfer.load_leg_distances(["TN_CONFLICT"])
        self.assertNotIn(("TN_CONFLICT", "FZS"), distances)
        rl = rail_lines.infer_leg_lines("福州", "延平", train_code="G168", train_style="CR400BF-Z")
        leg = {
            "rail_lines": rl, "train_no": "TN_CONFLICT", "from_telecode": "FZS",
            "to_telecode": "YPS", "duration_min": 40,
        }
        transfer.attach_leg_schedule_speed(leg, distances)
        self.assertNotIn("schedule_speed", rl)

    def test_transfer_main_apis_and_ui_rail_line_integration(self):
        from datetime import timedelta
        from app import main as main_mod

        fut_str = (db.cn_today() + timedelta(days=2)).isoformat()
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,city) VALUES(?,?,?)",
                [
                    ("FZS", "福州", "福州"),
                    ("YPS", "延平", "南平"),
                    ("XKS", "厦门北", "厦门"),
                    ("ZUS", "漳州", "漳州"),
                    ("NKH", "南京", "南京"),
                    ("SHH", "上海", "上海"),
                ],
            )
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,?,?,?,?,?,?,1)""",
                [
                    ("57000G16800", "G168", "2026-11-28", 1, "福州", "FZS", "----", "08:00"),
                    ("57000G16800", "G168", "2026-11-28", 2, "古田北", "", "08:22", "08:24"),
                    ("57000G16800", "G168", "2026-11-28", 3, "延平", "YPS", "08:40", "08:40"),
                    ("57000G32500", "G325", "2026-11-28", 1, "厦门北", "XKS", "----", "09:00"),
                    ("57000G32500", "G325", "2026-11-28", 2, "漳州", "ZUS", "09:19", "09:19"),
                    ("55000D30500", "D305", "2026-11-28", 1, "南京", "NKH", "----", "10:00"),
                    ("55000D30500", "D305", "2026-11-28", 2, "上海", "SHH", "12:30", "12:30"),
                ],
            )
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,
                                              train_no,station_train_date,start_train_date,station_no,arrive_time,
                                              start_time,start_station_name,start_station_telecode,end_station_name,
                                              end_station_telecode,distance)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    ("FZS", "福州", "2026-11-28", "G168", "57000G16800", "2026-11-28", "2026-11-28", 1,
                     "08:00", "08:00", "福州", "FZS", "延平", "YPS", 0),
                    ("YPS", "延平", "2026-11-28", "G168", "57000G16800", "2026-11-28", "2026-11-28", 3,
                     "08:40", "08:40", "福州", "FZS", "延平", "YPS", 200),
                    ("XKS", "厦门北", "2026-11-28", "G325", "57000G32500", "2026-11-28", "2026-11-28", 1,
                     "09:00", "09:00", "厦门北", "XKS", "漳州", "ZUS", 0),
                    ("ZUS", "漳州", "2026-11-28", "G325", "57000G32500", "2026-11-28", "2026-11-28", 2,
                     "09:19", "09:19", "厦门北", "XKS", "漳州", "ZUS", 60),
                ],
            )
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,
                                       from_station_no,to_station_no,start_time,arrive_time,duration,can_web_buy,seats,seat_types)
                   VALUES('57000G16800','G168','2026-11-28','FZS','YPS','01','03','08:00','08:40','00:40','Y','{"ze":"有"}','O')"""
            )

        res_hf = transfer.search("福州", "延平", "2026-11-28", max_legs=1, expand_city=False)
        leg_hf = res_hf["direct"][0]["legs"][0]
        self.assertTrue(leg_hf["rail_lines"]["certain"])
        self.assertEqual(leg_hf["rail_lines"]["summary"], "合福高铁")
        self.assertEqual(leg_hf["rail_lines"]["segments"][0]["line_meta"]["design_speed_kmh"], 350)
        self.assertEqual(leg_hf["rail_lines"]["schedule_speed"]["avg_kmh"], 300.0)

        res_xz = transfer.search("厦门北", "漳州", "2026-11-28", max_legs=1, expand_city=False)
        leg_xz = res_xz["direct"][0]["legs"][0]
        self.assertFalse(leg_xz["rail_lines"]["certain"])
        self.assertEqual(leg_xz["rail_lines"]["certain_summary"], "")
        self.assertNotIn("schedule_speed", leg_xz["rail_lines"])
        self.assertNotIn("line_meta", leg_xz["rail_lines"]["segments"][0])

        tk_api = main_mod.tickets("FZS", "YPS", "2026-11-28")
        self.assertEqual(tk_api[0]["rail_lines"]["summary"], "合福高铁")
        self.assertEqual(tk_api[0]["rail_lines"]["schedule_speed"]["avg_kmh"], 300.0)

        tt_api = main_mod.timetable("57000G16800")
        self.assertEqual(tt_api["rail_lines"]["summary"], "合福高铁")
        self.assertEqual(tt_api["rail_lines"]["schedule_speed"]["avg_kmh"], 300.0)
        self.assertEqual(tt_api["stops"][1]["rail_line"]["label"], "合福高铁")
        self.assertEqual(tt_api["stops"][1]["rail_line"]["line_meta"]["track_type"], "无砟")

        tr_api = main_mod.trains("G168")
        self.assertEqual(tr_api[0]["rail_lines"]["summary"], "合福高铁")

        # 补查车型获取到 CRH2B 后，D305(南京→上海) 在 build_out 自动消歧为确定 沪宁城际
        def fake_screen_nj(tc, date):
            with db.tx() as conn:
                conn.execute(
                    """INSERT OR IGNORE INTO station_trains(station_telecode,station_name,query_date,station_train_code,
                                                  train_no,station_train_date,start_train_date,station_no,start_time,
                                                  arrive_time,train_style,distance)
                       VALUES('NKH','南京',?,'D305','55000D30500',?,?,1,'10:00','10:00','CRH2B',0)""",
                    (date, date, date),
                )
                conn.execute(
                    """INSERT OR IGNORE INTO station_trains(station_telecode,station_name,query_date,station_train_code,
                                                  train_no,station_train_date,start_train_date,station_no,start_time,
                                                  arrive_time,train_style,distance)
                       VALUES('SHH','上海',?,'D305','55000D30500',?,?,2,'12:30','12:30','CRH2B',300)""",
                    (date, date, date),
                )
            return {"parsed": 1}

        jid, ev = main_mod._create_job({"status": "running", "done": 0, "total": 0, "errors": [], "result": {}})
        with mock.patch("app.main.crawler.crawl_tickets"), \
             mock.patch("app.main.crawler.crawl_price"), \
             mock.patch("app.main.crawler.crawl_station_trains", side_effect=fake_screen_nj):
            main_mod._plan_tickets_job(
                jid, ev,
                [{"key": "k1", "train_no": "55000D30500", "train": "D305", "from": "NKH", "to": "SHH",
                  "from_name": "南京", "to_name": "上海", "date": fut_str}],
                fetch_styles=True, max_style_screens=2,
            )
        rl_out = main_mod.jobs[jid]["result"]["k1"]["rail_lines"]
        self.assertTrue(rl_out["certain"])
        self.assertEqual(rl_out["summary"], "沪宁城际")
        self.assertEqual(rl_out["schedule_speed"]["avg_kmh"], 120.0)

        html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        for token in ('id="s-line-mode"', 'id="d-line-mode"', "railLineMode", "function lineBadge(arg)", "rline-ok", "rline-cand",
                      'class="disclaimer"', '非官方第三方项目', '不构成出行保证',
                      'id="g-sync-facilities"', '官方标注中转换乘', '不推荐',
                      'data-tab="screen"', 'id="sc-refresh"', '/api/station_trains/batch', 'function runningFigLabel',
                      'id="cs-scope"', 'id="cs-province"', 'id="cs-start"', '/api/crawl/scope/preview',
                      '当日不开行', 'berthSpecs', '接口未提供',
                      'id="i-db-file"', '/api/import/rail_db'):
            self.assertIn(token, html)


class TestDataPipelineAndJobFixes(TempDBTestCase):
    """数据管道（空大屏/快照替换/迁移回填）与任务终态、余票兜底口径的回归测试。"""

    def _screen(self, rows, err: str = "", station="XMS", date="2026-11-20") -> str:
        return json.dumps({"data": rows, "errorMsg": err}, ensure_ascii=False)

    def _row(self, code, std, qd="2026-11-20", dep="08:00", arr="08:05", **kw):
        base = {"station_telecode": "XMS", "station_name": "厦门", "station_train_code": code,
                "train_no": f"TN{code}", "station_train_date": std, "station_no": 1,
                "arrive_time": arr, "start_time": dep, "start_station_name": "厦门",
                "end_station_name": "福州"}
        base.update(kw)
        return base

    def test_transient_screen_error_is_not_authoritative_empty(self):
        # 临时性失败即使文案里带“暂无/无数据”，也只能算抓取失败：不得清库、不得写 empty 覆盖
        importer.ingest(self._screen([self._row("G1", "2026-11-20")]), "station_screen",
                        ctx={"station": "XMS", "date": "2026-11-20"}, source="test")
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM station_trains")[0]["c"], 1)

        bad = json.dumps({"data": None, "errorMsg": "系统繁忙，请稍后重试：暂无数据"}, ensure_ascii=False)
        with self.assertRaises(ValueError):
            importer.ingest(bad, "station_screen",
                            ctx={"station": "XMS", "date": "2026-11-20"}, source="test")
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM station_trains")[0]["c"], 1)
        # 覆盖状态必须仍是第一次成功抓取的 ok，不能被临时失败改写成 empty
        self.assertEqual(db.rows("SELECT status FROM station_screen_coverage")[0]["status"], "ok")

    def test_genuine_empty_clears_cross_midnight_rows(self):
        # 跨零点车次的 station_train_date 是前一日，但同属当次查询日快照，必须一并清掉
        importer.ingest(self._screen([self._row("K1", "2026-11-19", dep="23:50", arr="23:55"),
                                      self._row("G2", "2026-11-20")]), "station_screen",
                        ctx={"station": "XMS", "date": "2026-11-20"}, source="test")
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM station_trains")[0]["c"], 2)

        res = importer.ingest(json.dumps({"data": None, "errorMsg": "无数据"}, ensure_ascii=False),
                              "station_screen", ctx={"station": "XMS", "date": "2026-11-20"}, source="test")
        self.assertEqual(res["parsed"], 0)
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM station_trains")[0]["c"], 0)
        cov = db.rows("SELECT status FROM station_screen_coverage WHERE station_telecode='XMS'")
        self.assertEqual([c["status"] for c in cov], ["empty"])

    def test_screen_snapshot_replaces_same_query_date_only(self):
        # 同日重新抓取：消失的车次要清掉；其他查询日的快照不受影响
        importer.ingest(self._screen([self._row("G1", "2026-11-20"), self._row("G2", "2026-11-20")]),
                        "station_screen", ctx={"station": "XMS", "date": "2026-11-20"}, source="test")
        importer.ingest(self._screen([self._row("G9", "2026-11-21")]), "station_screen",
                        ctx={"station": "XMS", "date": "2026-11-21"}, source="test")
        importer.ingest(self._screen([self._row("G1", "2026-11-20")]), "station_screen",
                        ctx={"station": "XMS", "date": "2026-11-20"}, source="test")

        rows = db.rows("SELECT station_train_code,query_date FROM station_trains ORDER BY station_train_code")
        self.assertEqual([(r["station_train_code"], r["query_date"]) for r in rows],
                         [("G1", "2026-11-20"), ("G9", "2026-11-21")])

    def test_screen_missing_station_train_date_is_stable(self):
        # 缺 station_train_date 时退到查询日，避免 NULL 让唯一键失效、每次抓取都累积重复行
        for _ in range(2):
            importer.ingest(self._screen([self._row("G1", None)]), "station_screen",
                            ctx={"station": "XMS", "date": "2026-11-20"}, source="test")
        rows = db.rows("SELECT station_train_date FROM station_trains")
        self.assertEqual([r["station_train_date"] for r in rows], ["2026-11-20"])

    def test_pending_backfill_marker_resumes_after_interrupted_migration(self):
        # 模拟上次迁移中断：列已存在但回填未执行，标记仍留在 settings
        with db.tx() as conn:
            conn.execute("""INSERT INTO raw_payloads(api_type,params,source,fetched_at,payload)
                            VALUES('station_screen',?, 'test','2026-11-20T00:00:00',
                                   ?)""",
                         (json.dumps({"station": "XMS", "date": "2026-11-20"}),
                          self._screen([self._row("G1", "2026-11-20", train_style="CR400AF")])))
            conn.execute("""INSERT INTO station_trains(station_telecode,station_name,query_date,
                              station_train_code,train_no,station_train_date,station_no)
                            VALUES('XMS','厦门','2026-11-20','G1','TNG1','2026-11-20',1)""")
            conn.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('pending_backfill_screen','1')")

        db.init_db()

        self.assertEqual(db.rows("SELECT train_style FROM station_trains")[0]["train_style"], "CR400AF")
        self.assertFalse(db.rows("SELECT 1 FROM settings WHERE key='pending_backfill_screen'"))

    def test_cancelled_job_is_not_overwritten_by_done(self):
        from app import main as main_mod

        jid, _ev = main_mod._create_job({"status": "running", "done": 0, "total": 1, "errors": []})
        try:
            main_mod.cancel_job(jid)
            main_mod._job_update(jid, status="done", done=1)
            self.assertEqual(main_mod.jobs[jid]["status"], "cancelled")
        finally:
            with main_mod._jobs_lock:
                main_mod.jobs.pop(jid, None)
                main_mod._job_cancels.pop(jid, None)

    def test_ticket_digit_fallback_refuses_ambiguous_match(self):
        rec_a = ("47000K827850", "K8278", "01", "05", "10:00", "12:00", "{}", 1, "", "", "", "")
        rec_b = ("47000K827851", "K8278", "01", "05", "15:00", "17:00", "{}", 1, "", "", "", "")
        aux = {"by_exact": {}, "by_sched": {}, "by_digits": {
            ("8278", "XMS", "SHH", "2026-11-20"): [rec_a, rec_b],
        }}
        # 时刻对不上且候选不唯一 -> 不猜，返回 None（界面显示余票未知）
        self.assertIsNone(transfer._resolve_live_ticket(
            "47000K827852", "K8278", "XMS", "SHH", "2026-11-20", "11:00", "13:00", aux, style_map={}))
        # 时刻精确命中 -> 正常返回
        self.assertEqual(rec_a, transfer._resolve_live_ticket(
            "47000K827852", "K8278", "XMS", "SHH", "2026-11-20", "10:00", "12:00", aux, style_map={}))
        # 候选唯一 -> 允许按数字段兜底
        aux["by_digits"][("8278", "XMS", "SHH", "2026-11-20")] = [rec_a]
        self.assertEqual(rec_a, transfer._resolve_live_ticket(
            "47000K827852", "K8278", "XMS", "SHH", "2026-11-20", "11:00", "13:00", aux, style_map={}))

    def test_city_stations_alias_limits_name_mode_scope(self):
        text = (SAMPLES / "station_name.js").read_text(encoding="utf-8")
        importer.ingest(text, "stations", source="test")
        hlbe = {s["name"] for s in db.city_stations("呼伦贝尔")}
        self.assertEqual(hlbe, {"海拉尔"})
        yb = {s["name"] for s in db.city_stations("延边")}
        self.assertEqual(yb, {"延吉", "延吉西"})


    def test_limit_bucket_keeps_not_running_quota(self):
        def plan(i, nr=False):
            return {"legs": [{"train_no": f"T{i}", "service_check": "not_running" if nr else "ok"}],
                    "total_min": i}
        items = [plan(i) for i in range(12)] + [plan(100 + i, True) for i in range(5)]
        kept = transfer._limit_bucket(items, 10)
        self.assertEqual(len(kept), 10)
        self.assertEqual(len([p for p in kept if not transfer._plan_not_running(p)]), 9)
        self.assertEqual(len([p for p in kept if transfer._plan_not_running(p)]), 1)
        # 没有不开行方案时额度全部给正常方案；budget 为 0 返回空；未超额度原样返回
        self.assertEqual(len(transfer._limit_bucket(items[:12], 10)), 10)
        self.assertEqual(transfer._limit_bucket(items, 0), [])
        self.assertEqual(transfer._limit_bucket(items[:3], 10), items[:3])


class TestCrawlScriptsFixes(TempDBTestCase):
    """批量抓取脚本：断点文件原子写入、入口默认日期一致、权威空站跳过判定。"""

    def test_state_save_is_atomic_and_leaves_no_tmp(self):
        import crawl_all_timetables as cat

        p = Path(self._tmp.name) / "state.json"
        cat.save_state(p, {"date": "2026-11-20", "done_stations": ["AAA"]})
        self.assertEqual(json.loads(p.read_text(encoding="utf-8"))["done_stations"], ["AAA"])

        # 并发写同一断点文件不得产生半截 JSON，也不残留 .tmp
        threads = [
            threading.Thread(target=cat.save_state,
                             args=(p, {"date": "2026-11-20", "done_stations": [str(i)]}))
            for i in range(6)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        parsed = json.loads(p.read_text(encoding="utf-8"))
        self.assertEqual(parsed["date"], "2026-11-20")
        self.assertEqual(list(p.parent.glob("*.tmp")), [])

    def test_nationwide_entry_uses_same_default_date(self):
        import crawl_all_timetables as cat
        import crawl_nationwide

        with mock.patch.object(crawl_nationwide, "crawl_main", return_value=0) as m:
            crawl_nationwide.main([])
        args = m.call_args.args[0]
        # 两个入口共用同一默认日期，否则共用断点文件会互相作废
        self.assertEqual(args[:2], ["--date", cat.default_tomorrow()])

    def test_skip_db_screens_counts_authoritative_empty_station(self):
        import crawl_all_timetables as cat

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode,name,pinyin,short,city) VALUES(?,?,?,?,?)",
                [("AAA", "甲", "jia", "j", "甲"), ("BBB", "乙", "yi", "y", "乙")],
            )
            # 权威空站：业务表无行，只在覆盖表留 empty
            conn.execute(
                """INSERT INTO station_screen_coverage(station_telecode,service_date,status,fetched_at)
                   VALUES('AAA','2026-11-20','empty','2026-11-20T00:00:00')"""
            )

        called = []

        def fake_screen(tc, d):
            called.append(tc)
            return {"parsed": 1, "saved": 1}

        with mock.patch.object(cat.crawler, "crawl_station_trains", side_effect=fake_screen), \
             mock.patch.object(cat.crawler, "crawl_stations", return_value={"parsed": 0, "saved": 0}), \
             mock.patch.object(cat.crawler, "set_rate"):
            summary = cat.run_crawl(
                date="2026-11-20", phase="screens", scope="nationwide",
                skip_db_screens=True, ignore_maintenance=True, report_sec=999,
                state_path=Path(self._tmp.name) / "state.json",
                log_path=Path(self._tmp.name) / "log.txt",
            )
        self.assertNotIn("AAA", called)
        self.assertIn("BBB", called)
        self.assertEqual(summary["screens_skipped"], 1)

    def test_frontend_job_error_and_pref_revision_persisted(self):
        html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        # 票价任务失败不得显示为“查询完成”
        self.assertIn("j.status==='error'", html)
        # 旧搜索的迟到响应不得清理新任务的轮询/取消按钮
        self.assertIn("if(myGen!==searchGen)return", html)
        # 偏好版本号必须随保存落盘，否则用户设置的 30/360 每次刷新会被改回默认值
        self.assertIn("waitDefaultsRev:2", html)
        # 旧存储迁移时 fixedExtra=0 不能被当成假值替换成 60
        self.assertIn("Number.isFinite(+obj.fixedExtra)", html)


class TestFifthRoundFixes(TempDBTestCase):
    """跨引擎重复合并、权威空文案统一、解析失效保护、空范围报错、提交阶段软取消。"""

    @staticmethod
    def _plan(train, dep, frm="北京南", to="上海虹桥", ftc=None, ttc=None, prices=False):
        leg = {"train": train, "train_no": "TN" + train, "from": frm, "to": to,
               "from_telecode": ftc, "to_telecode": ttc,
               "depart": dep, "arrive": "2026-11-21 12:00"}
        if prices:
            leg["prices"] = [{"seat": "二等座", "price": 100}]
        return {"legs": [leg], "total_min": 60}

    def test_near_duplicate_merge_uses_station_code_mapping(self):
        # 大屏侧缺电报码、时刻表侧有码，发车差 1 分钟 → 同一趟车，只应保留一条
        a = self._plan("G1", "2026-11-21 08:00", prices=True)
        b = self._plan("G1", "2026-11-21 08:01", ftc="VNP", ttc="AOH")
        merged = transfer._merge_near_duplicate_departures(
            [a, b], {"北京南": "VNP", "上海虹桥": "AOH"}, lambda p: 0,
        )
        self.assertEqual(len(merged), 1)
        # 保留 rank 更优（有票价）的那条
        self.assertIn("prices", merged[0]["legs"][0])

    def test_near_duplicate_merge_keeps_distinct_services(self):
        plans = [
            self._plan("G1", "2026-11-21 08:00"),
            self._plan("G1", "2026-11-21 08:20"),   # 同车次但发车差 20 分钟：不同班次
            self._plan("G2", "2026-11-21 08:00"),   # 不同车次
        ]
        merged = transfer._merge_near_duplicate_departures(plans, {}, lambda p: 0)
        self.assertEqual(len(merged), 3)

    def test_authoritative_empty_message_excludes_transient_failures(self):
        self.assertTrue(parsers.is_authoritative_empty_message("暂无数据"))
        self.assertTrue(parsers.is_authoritative_empty_message("未查询到相关车次"))
        self.assertFalse(parsers.is_authoritative_empty_message("系统繁忙，请稍后重试：暂无数据"))
        self.assertFalse(parsers.is_authoritative_empty_message("网络超时，暂无数据"))
        self.assertFalse(parsers.is_authoritative_empty_message(""))

    def test_screen_payload_all_rows_unparsable_raises_instead_of_clearing(self):
        ctx = {"station": "VNP", "date": "2026-11-21"}
        with self.assertRaises(ValueError):
            parsers.parse_station_screen({"data": [{"foo": 1}, {"bar": 2}], "errorMsg": ""}, ctx)
        # 过半行缺核心字段同样视为结构变化，不用残缺快照替换已有数据
        with self.assertRaises(ValueError):
            parsers.parse_station_screen(
                {"data": [{"station_train_code": "G1", "train_no": "TNG1"}, {"foo": 1}, {"bar": 2}],
                 "errorMsg": ""}, ctx)
        # 真正的空数组仍是合法空结果（不打补丁误伤）
        self.assertEqual(parsers.parse_station_screen({"data": [], "errorMsg": ""}, ctx), [])
        # 少量脏行（<50%）不阻断正常入库
        rows = parsers.parse_station_screen(
            {"data": [{"station_train_code": "G1", "train_no": "TNG1"},
                      {"station_train_code": "G2", "train_no": "TNG2"},
                      {"foo": 1}], "errorMsg": ""}, ctx)
        self.assertEqual([r["station_train_code"] for r in rows], ["G1", "G2"])

    def test_run_crawl_empty_scope_raises_but_offset_beyond_range_is_empty(self):
        import crawl_all_timetables as cat

        common = dict(
            date="2026-11-21", phase="screens", scope="city", city="不存在的市",
            refresh_stations=False, ignore_maintenance=True, report_sec=999,
            state_path=Path(self._tmp.name) / "state.json",
            log_path=Path(self._tmp.name) / "log.txt",
        )
        with mock.patch.object(cat.crawler, "set_rate"):
            with self.assertRaises(ValueError):
                cat.run_crawl(**common)
            # offset 超出范围属于正常的“没有下一页”，不应报错
            summary = cat.run_crawl(offset=1, **common)
        self.assertEqual(summary["stations_total"], 0)

    def test_frontend_submit_phase_uses_soft_cancel(self):
        html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn("function setSoftCancelBtn", html)
        # 提交阶段不得再用 abort（否则拿不到 job_id，服务端任务照旧跑完）
        self.assertNotIn("setAbortBtn('s-cancel',ctrl", html)
        self.assertNotIn("setAbortBtn(cancelBtnId,ctrl", html)
        # 提交中的 start/plan_tickets 请求也不得被 abort，否则同样丢掉 job_id
        self.assertNotIn("searchCtrl.abort()", html)
        self.assertNotIn("planCtrl.abort()", html)


class TestTransferAlgorithmFixes(TempDBTestCase):
    """换乘算法层回归：跨天噪声、城市绕回口径、补站车次号、多程末段支配。"""

    def _seed_stations(self, items):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode, name, pinyin, short, city) VALUES(?,?,?,?,?)",
                items,
            )

    def _stops(self, rows):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,"
                "station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                rows,
            )

    def _screen(self, rows, date="2026-11-21"):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,"
                "train_no,station_train_date,start_train_date,station_no,arrive_time,start_time,"
                "arrive_day_diff,start_day_diff,start_station_name,start_station_telecode,"
                "end_station_name,end_station_telecode) VALUES(?,?,?,?,?,?,?,?,?,?,0,0,?,?,?,?)",
                [(tc, nm, date, code, tn, date, date, no, arr, dep, ssn, sst, esn, est)
                 for (tc, nm, code, tn, no, arr, dep, ssn, sst, esn, est) in rows],
            )

    def test_load_trains_noise_does_not_shift_whole_run(self):
        """相邻停站轻微倒挂属源数据噪声，只能兜底到“不早于上站发车”，不能整列车 +1440。"""
        self._stops([
            ("TN1", "K1", "2026-11-21", 1, "甲站", "A1", "----", "10:00"),
            # 到达 09:58 早于上站发车 10:00，倒挂仅 2 分钟
            ("TN1", "K1", "2026-11-21", 2, "乙站", "B1", "09:58", "10:02"),
            ("TN1", "K1", "2026-11-21", 3, "丙站", "C1", "12:00", "12:00"),
            # 对照：20:00 发、次日 08:00 到，倒挂 720 分钟属真实跨天
            ("TN2", "K2", "2026-11-21", 1, "甲站", "A1", "----", "20:00"),
            ("TN2", "K2", "2026-11-21", 2, "丁站", "D1", "08:00", "08:00"),
            ("TN2", "K2", "2026-11-21", 3, "戊站", "E1", "09:00", "09:00"),
        ])
        trains = {t.code: t for t in transfer._load_trains()}
        k1 = trains["K1"].stops
        self.assertEqual(k1[-1]["arr"] - k1[0]["dep"], 120, "2 分钟噪声不应把全程推后一天")
        self.assertEqual(k1[1]["arr"], k1[0]["dep"], "噪声站到达应兜底为不早于上站发车")
        k2 = trains["K2"].stops
        self.assertEqual(k2[-1]["arr"] - k2[0]["dep"], 780, "真实跨天仍须 +1440")

    def test_screen_engine_prunes_city_loop_like_timetable_engine(self):
        """第一程途经城市再折回，大屏引擎必须与时刻表引擎结论一致（此前大屏只封始发市）。"""
        self._seed_stations([
            ("A1", "甲北", "jb", "jb", "甲市"),
            ("M1", "中一", "zy", "zy", "中市"),
            ("M2", "中二", "ze", "ze", "中市"),
            ("X1", "乙南", "yn", "yn", "乙市"),
            ("D1", "终一", "zy1", "zy1", "终市"),
        ])
        # 第一程 甲北→(途经中市 中一)→乙南；第二程 乙南→(折回中市 中二)→终一
        self._screen([
            ("A1", "甲北", "K1", "T1", 1, "08:00", "08:00", "甲北", "A1", "乙南", "X1"),
            ("M1", "中一", "K1", "T1", 2, "09:00", "09:05", "甲北", "A1", "乙南", "X1"),
            ("X1", "乙南", "K1", "T1", 3, "11:00", "11:00", "甲北", "A1", "乙南", "X1"),
            ("X1", "乙南", "K2", "T2", 1, "11:30", "11:30", "乙南", "X1", "终一", "D1"),
            ("M2", "中二", "K2", "T2", 2, "12:30", "12:35", "乙南", "X1", "终一", "D1"),
            ("D1", "终一", "K2", "T2", 3, "14:00", "14:00", "乙南", "X1", "终一", "D1"),
        ])
        res = transfer.search("甲北", "终一", "2026-11-21", min_wait=10, max_wait=200,
                              max_legs=2, allow_cross_station=False)
        self.assertEqual(res["transfers"], [], "大屏引擎不应产出折回已走过城市的绕圈方案")
        self.assertGreaterEqual((res.get("prune_stats") or {}).get("city_loop", 0), 1)

    def test_bridged_screen_stop_takes_nearest_train_code(self):
        """时刻表补全的停站必须带自己的车次号，不能退到该 run 任意首行编号（改号车会判错）。"""
        self._seed_stations([
            ("J1", "甲站", "j", "j", "甲市"),
            ("B1", "丙站", "b", "b", "丙市"),
            ("Y1", "乙站", "y", "y", "乙市"),
        ])
        # 先插入乙站行，使该 run 的 t["code"] 成为 Z127
        self._screen([
            ("Y1", "乙站", "Z127", "TZ", 3, "11:00", "11:00", "甲站", "J1", "乙站", "Y1"),
            ("J1", "甲站", "Z126", "TZ", 1, "08:00", "08:00", "甲站", "J1", "乙站", "Y1"),
        ])
        self._stops([
            ("TZ", "Z126", "2026-11-21", 1, "甲站", "J1", "----", "08:00"),
            ("TZ", "Z127", "2026-11-21", 2, "丙站", "B1", "09:30", "09:35"),
            ("TZ", "Z127", "2026-11-21", 3, "乙站", "Y1", "11:00", "11:00"),
        ])
        screen = transfer._load_screen()
        self.assertEqual([t["code"] for t in screen.values()], ["Z127"])
        transfer._complete_screen_from_tt(screen, transfer._load_trains())
        obs = list(screen.values())[0]["obs"]
        bridged = obs["B1"]
        self.assertTrue(bridged.get("bridged"))
        self.assertEqual(bridged["code"], "Z126", "站序最近的已观测停站车次号应被采用")

    def test_multi_leg_final_dedup_keeps_plan_with_other_train(self):
        """多程末段去重判支配必须比较已用车次，不能把“同枢纽链、换了车”的合法方案剪掉。"""
        self._seed_stations([
            ("A1", "甲北", "jb", "jb", "甲市"),
            ("H1", "中转一", "z1", "z1", "中一市"),
            ("H2", "中转二", "z2", "z2", "中二市"),
            ("D1", "终一", "z3", "z3", "终市"),
        ])
        # G11 晚发早到（支配者），G12 早发晚到；两者同枢纽链但车次不同
        self._stops([
            ("T1a", "G11", "2026-11-21", 1, "甲北", "A1", "----", "07:20"),
            ("T1a", "G11", "2026-11-21", 2, "中转一", "H1", "09:00", "09:00"),
            ("T1b", "G12", "2026-11-21", 1, "甲北", "A1", "----", "07:10"),
            ("T1b", "G12", "2026-11-21", 2, "中转一", "H1", "09:10", "09:10"),
            ("T2", "G21", "2026-11-21", 1, "中转一", "H1", "----", "10:00"),
            ("T2", "G21", "2026-11-21", 2, "中转二", "H2", "12:00", "12:00"),
            ("T3", "G31", "2026-11-21", 1, "中转二", "H2", "----", "13:00"),
            ("T3", "G31", "2026-11-21", 2, "终一", "D1", "15:00", "15:00"),
        ])
        res = transfer.search("甲北", "终一", "2026-11-21", min_wait=30, max_wait=120,
                              max_legs=3, prune_level="strict",
                              allow_cross_station=False, limit=0)
        chains = {tuple(l["train"] for l in p["legs"]) for p in res["transfers"]}
        self.assertIn(("G11", "G21", "G31"), chains)
        self.assertIn(("G12", "G21", "G31"), chains, "换了车的同枢纽链方案不应被支配剪枝误删")


class TestResidualRiskFixes(TempDBTestCase):
    """第六轮遗留风险项：缺站号折返守卫、余票不全误剔除、无界档命中上限。"""

    def _seed_stations(self, items):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO stations(telecode, name, pinyin, short, city) VALUES(?,?,?,?,?)",
                items,
            )

    def _screen(self, rows, date="2026-11-21"):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO station_trains(station_telecode,station_name,query_date,station_train_code,"
                "train_no,station_train_date,start_train_date,station_no,arrive_time,start_time,"
                "arrive_day_diff,start_day_diff,start_station_name,start_station_telecode,"
                "end_station_name,end_station_telecode) VALUES(?,?,?,?,?,?,?,?,?,?,0,0,?,?,?,?)",
                [(tc, nm, date, code, tn, date, date, no, arr, dep, ssn, sst, esn, est)
                 for (tc, nm, code, tn, no, arr, dep, ssn, sst, esn, est) in rows],
            )

    def _stops(self, rows):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,"
                "station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                rows,
            )

    def _run_screen_variant(self, rows, from_q, to_q, date="2026-11-21", **kw):
        with db.tx() as conn:
            conn.execute("DELETE FROM station_trains")
        transfer.invalidate_cache()
        self._screen(rows, date=date)
        transfer.invalidate_cache()
        return transfer.search(from_q, to_q, date, **kw)

    def test_ordered_and_span_fall_back_to_clock(self):
        # 缺 station_no：按绝对分钟时刻排序，不再是“恒 True”
        a = {"no": None, "dep": 100}
        b = {"no": None, "arr": 200}
        self.assertTrue(transfer._ordered(a, b))
        self.assertFalse(transfer._ordered(b, a))
        # 站序优先：有号时即使时刻看起来倒挂（跨零点原始数据未归一时会出现）仍按站序
        self.assertFalse(transfer._ordered({"no": 2, "dep": 200}, {"no": 1, "arr": 100}))
        # 时刻缺失或完全相等：放行，不误剪
        self.assertTrue(transfer._ordered({"no": None}, {"no": None}))
        self.assertTrue(transfer._ordered({"no": None, "dep": 100}, {"no": None, "arr": 100}))

        a = {"key": "A", "no": None, "dep": 100}
        b = {"key": "C", "no": None, "arr": 400}
        obs = {
            "A": a,
            "B": {"key": "B", "no": None, "arr": 200, "dep": 210},
            "C": b,
            "D": {"key": "D", "no": None, "arr": 500, "dep": 500},
        }
        mid, after = transfer._obs_span(obs, a, b)
        self.assertEqual([k for _t, k, _o in mid], ["B"])
        self.assertEqual(after, ["D"])
        mid_start, _ = transfer._obs_span(obs, a, b, include_start=True)
        self.assertEqual([k for _t, k, _o in mid_start], ["A", "B"], "已乘坐区间须含起点站，口径与站号版一致")

        # 站号版：中途/后续集合与时刻版一致
        a_no = {"key": "A", "no": 1, "dep": 100}
        b_no = {"key": "C", "no": 3, "arr": 400}
        obs_no = {
            "A": a_no,
            "B": {"key": "B", "no": 2, "arr": 200},
            "C": b_no,
            "D": {"key": "D", "no": 4, "arr": 500},
        }
        mid_no, after_no = transfer._obs_span(obs_no, a_no, b_no)
        self.assertEqual([k for _t, k, _o in mid_no], ["B"])
        self.assertEqual(after_no, ["D"])

    def test_missing_station_no_keeps_screen_guards(self):
        """大屏缺 station_no 时“换乘前已越过到达站”必须仍被剪，否则会产出坐过站再折回的方案。"""
        self._seed_stations([
            ("A1", "甲站", "jz", "jz", "甲市"),
            ("B1", "乙站", "yz", "yz", "乙市"),
            ("C1", "丙站", "bz", "bz", "丙市"),
            ("D1", "丁站", "dz", "dz", "丁市"),
            ("E1", "戊站", "wz", "wz", "戊市"),
        ])
        base = [
            ("A1", "甲站", "G1", "TN1", 1, "08:00", "08:00", "甲站", "A1", "丁站", "D1"),
            ("B1", "乙站", "G1", "TN1", 2, "09:00", "09:05", "甲站", "A1", "丁站", "D1"),
            ("C1", "丙站", "G1", "TN1", 3, "10:00", "10:05", "甲站", "A1", "丁站", "D1"),
            ("D1", "丁站", "G1", "TN1", 4, "11:00", "11:00", "甲站", "A1", "丁站", "D1"),
            # G2 从丁站折回丙站再去戊站：配合 T1 坐到丁站即“坐过站再折回”
            ("D1", "丁站", "G2", "TN2", 1, "12:00", "12:00", "丁站", "D1", "戊站", "E1"),
            ("C1", "丙站", "G2", "TN2", 2, "13:00", "13:00", "丁站", "D1", "戊站", "E1"),
            ("E1", "戊站", "G2", "TN2", 3, "14:00", "14:00", "丁站", "D1", "戊站", "E1"),
        ]
        null_rows = [(r[0], r[1], r[2], r[3], None) + r[5:] for r in base]

        with_no = self._run_screen_variant(base, "甲站", "丙站", min_wait=5, max_wait=600,
                                           max_legs=2, allow_cross_station=False)
        without_no = self._run_screen_variant(null_rows, "甲站", "丙站", min_wait=5, max_wait=600,
                                              max_legs=2, allow_cross_station=False)
        self.assertEqual({p["legs"][0]["train"] for p in with_no["direct"]}, {"G1"})
        self.assertEqual({p["legs"][0]["train"] for p in without_no["direct"]}, {"G1"})
        self.assertGreater(with_no["prune_stats"]["passed_dest"], 0)
        self.assertEqual(
            without_no["prune_stats"]["passed_dest"], with_no["prune_stats"]["passed_dest"],
            "缺站号与有站号的折返剪枝次数必须一致",
        )
        self.assertEqual(
            [tuple(l["train"] for l in p["legs"]) for p in without_no["transfers"]],
            [tuple(l["train"] for l in p["legs"]) for p in with_no["transfers"]],
        )
        self.assertEqual(without_no["transfers"], [], "不得产出 甲→丁→丙 的坐过站折回方案")

    def test_missing_station_no_keeps_multi_leg_services(self):
        """缺 station_no 的车次仍须进入多程引擎，不能整列车被 _load_services 丢弃。"""
        self._seed_stations([
            ("S1", "起点", "qd", "qd", "起市"),
            ("A1", "中转一", "z1", "z1", "中一市"),
            ("B1", "中转二", "z2", "z2", "中二市"),
            ("T1", "终点", "zd", "zd", "终市"),
        ])
        base = [
            ("S1", "起点", "G1", "TN1", 1, "08:00", "08:00", "起点", "S1", "中转一", "A1"),
            ("A1", "中转一", "G1", "TN1", 2, "09:00", "09:00", "起点", "S1", "中转一", "A1"),
            ("A1", "中转一", "G2", "TN2", 1, "10:00", "10:00", "中转一", "A1", "中转二", "B1"),
            ("B1", "中转二", "G2", "TN2", 2, "11:00", "11:00", "中转一", "A1", "中转二", "B1"),
            ("B1", "中转二", "G3", "TN3", 1, "12:00", "12:00", "中转二", "B1", "终点", "T1"),
            ("T1", "终点", "G3", "TN3", 2, "13:00", "13:00", "中转二", "B1", "终点", "T1"),
        ]
        null_rows = [(r[0], r[1], r[2], r[3], None) + r[5:] for r in base]
        kw = dict(min_wait=5, max_wait=600, max_legs=3, allow_cross_station=False,
                  prune_level="unbounded")
        with_no = self._run_screen_variant(base, "起点", "终点", **kw)
        without_no = self._run_screen_variant(null_rows, "起点", "终点", **kw)
        chain = ("G1", "G2", "G3")
        self.assertIn(chain, {tuple(l["train"] for l in p["legs"]) for p in with_no["transfers"]})
        self.assertIn(chain, {tuple(l["train"] for l in p["legs"]) for p in without_no["transfers"]},
                      "缺站号不应让该车次从多程服务集合中消失")
        self.assertEqual(
            [tuple(l["train_no"] for l in p["legs"]) for p in without_no["transfers"]],
            [tuple(l["train_no"] for l in p["legs"]) for p in with_no["transfers"]],
        )

    def test_tk_conflict_requires_whole_day_absence(self):
        """余票列表不完整时，不能因“本 OD 缺该车”就把实际开行的推算方案当停运剔除。"""
        real_tk = {("A1", "B1", "2026-11-20"): {"G1"}}
        day = {"2026-11-20": {"G1", "G9"}}
        self.assertFalse(transfer._tk_conflict("G1", ("A1", "B1", "2026-11-20"), real_tk, day))
        # 本 OD 没抓到，但该车当天在别处有票 → 车是开行的
        self.assertFalse(transfer._tk_conflict("G9", ("A1", "B1", "2026-11-20"), real_tk, day))
        # 该车当天完全查无票务记录 → 可判不开行
        self.assertTrue(transfer._tk_conflict("G7", ("A1", "B1", "2026-11-20"), real_tk, day))
        # 该 OD 本身没有余票数据 → 无从判定
        self.assertFalse(transfer._tk_conflict("G7", ("A1", "C1", "2026-11-20"), real_tk, day))

    def test_date_cache_collects_day_ticket_trains(self):
        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,"
                "from_station_no,to_station_no,seat_types,seats,can_web_buy) VALUES(?,?,?,?,?,?,?,?,?,?)",
                [
                    ("T1", "G1", "2026-11-20", "A1", "B1", "01", "02", "ze", '{"ze":"有"}', "Y"),
                    ("T1", "G1", "2026-11-20", "A1", "C1", "01", "03", "ze", '{"ze":"有"}', "Y"),
                    ("T2", "G2", "2026-11-21", "A1", "B1", "01", "02", "ze", '{"ze":"无"}', "Y"),
                ],
            )
        entry = transfer._get_date_cache((987654,), "2026-11-20", {})
        self.assertEqual(entry["tk_day_trains"]["2026-11-20"], {"T1"}, "按日期汇总全 OD 车次，供误剔保护使用")
        # 与 _seat_map 的 `train_date >= 查询日` 口径一致：跨天接续会带入次日余票
        self.assertEqual(entry["tk_day_trains"]["2026-11-21"], {"T2"})

    def test_unbounded_raw_results_hard_cap(self):
        """unbounded 档不做时间/束宽截断，但必须有内存硬上限并计入 raw_cap 诊断。"""
        self._seed_stations([
            ("S1", "起点", "qd", "qd", "起市"),
            ("A1", "中转", "zz", "zz", "中市"),
            ("B1", "中转二", "z2", "z2", "中二市"),
            ("C1", "中转三", "z3", "z3", "中三市"),
            ("T1", "终点", "zd", "zd", "终市"),
        ])
        self._stops([
            ("M1", "M1", "2026-11-21", 1, "起点", "S1", "----", "08:00"),
            ("M1", "M1", "2026-11-21", 2, "中转", "A1", "08:30", "08:30"),
            ("M2", "M2", "2026-11-21", 1, "中转", "A1", "----", "09:00"),
            ("M2", "M2", "2026-11-21", 2, "中转二", "B1", "09:30", "09:30"),
            ("M3", "M3", "2026-11-21", 1, "中转", "A1", "----", "09:05"),
            ("M3", "M3", "2026-11-21", 2, "中转二", "B1", "09:35", "09:35"),
            ("M4", "M4", "2026-11-21", 1, "中转", "A1", "----", "09:10"),
            ("M4", "M4", "2026-11-21", 2, "中转三", "C1", "09:40", "09:40"),
            ("M5", "M5", "2026-11-21", 1, "中转二", "B1", "----", "10:00"),
            ("M5", "M5", "2026-11-21", 2, "终点", "T1", "10:30", "10:30"),
            ("M6", "M6", "2026-11-21", 1, "中转三", "C1", "----", "10:20"),
            ("M6", "M6", "2026-11-21", 2, "终点", "T1", "10:50", "10:50"),
        ])
        transfer.invalidate_cache()
        with mock.patch.object(transfer, "RAW_RESULTS_HARD_CAP", 2):
            res = transfer.search("起点", "终点", "2026-11-21", min_wait=5, max_wait=600,
                                  max_legs=3, prune_level="unbounded",
                                  allow_cross_station=False, limit=0)
        self.assertGreater(res["prune_stats"]["raw_cap"], 0, "超过硬上限必须计入 raw_cap")
        self.assertLessEqual(len(res["transfers"]), 2, "瘦身后原始命中不得超过上限")
        self.assertTrue(res["transfers"], "上限保护不应把方案全部清空")


class TestSchemaV2AndPipelineFixes(TempDBTestCase):
    """第八轮：schema 终版迁移、抓取时刻先后、空快照回放、时刻表完整性、限速与地理口径。"""

    # ---------------- schema v2：UNIQUE 补齐 / NULL 归一 / 去重 ----------------

    def _downgrade_table(self, table: str) -> None:
        """把终版表降级为旧库形态（无 UNIQUE 约束）。

        WHY: 老库是 CREATE TABLE IF NOT EXISTS 时代建的，缺 UNIQUE；这里用终版 DDL 去掉
        UNIQUE 子句重建，才能真实复现“旧库升级”路径，而不是只在空库上建表。
        """
        legacy = re.sub(r",\s*\n\s*UNIQUE\([^)]*\)", "", db._table_ddl(table), count=1)
        # 旧库的唯一键列是可空 TEXT（当时没有 NOT NULL DEFAULT ''），正是 NULL 让 ON CONFLICT 失效
        for col in ("train_date", "from_telecode", "to_telecode",
                    "from_station_no", "to_station_no", "seat_type"):
            legacy = legacy.replace(f"{col} TEXT NOT NULL DEFAULT ''", f"{col} TEXT")
        self.assertNotIn("UNIQUE(", legacy)
        with db._write_lock, db.tx() as conn:
            conn.execute(f"DROP TABLE {table}")
            conn.execute(legacy)

    def test_legacy_table_rebuild_restores_unique_and_dedupes(self):
        self._downgrade_table("tickets")
        with db._write_lock, db.tx() as conn:
            # 旧库唯一键列可为 NULL，且缺 UNIQUE 时会累积重复行
            conn.executemany(
                "INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,to_telecode,"
                "from_station_no,to_station_no,start_time,arrive_time,seats) VALUES(?,?,?,?,?,?,?,?,?,?)",
                [("T1", "G1", None, "XMS", "SHH", "01", "05", "08:00", "12:00", '{"ze":"1"}'),
                 ("T1", "G1", None, "XMS", "SHH", "01", "05", "09:00", "13:00", '{"ze":"9"}')],
            )

        db.init_db()

        got = db.rows("SELECT train_date,start_time,seats FROM tickets")
        self.assertEqual(len(got), 1, "同一唯一键只保留最后一版（rowid 最大）")
        self.assertEqual(got[0]["train_date"], "", "唯一键列上的 NULL 必须归一为空串")
        self.assertEqual(got[0]["start_time"], "09:00")
        self.assertEqual(got[0]["seats"], '{"ze":"9"}')
        self.assertEqual(db.rows("PRAGMA user_version")[0]["user_version"], db.SCHEMA_VERSION)
        self.assertTrue(db._has_unique_key(
            db.get_conn(), "tickets",
            ("train_no", "train_date", "from_telecode", "to_telecode")))
        # 重建表会连带删除索引，必须补回，否则按查询键检索退化为全表扫描
        idx = {r["name"] for r in db.rows(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='tickets'")}
        self.assertIn("idx_tk_query", idx)
        # 约束生效后，重复键必须由数据库拒绝，而不是靠调用方自觉
        with self.assertRaises(sqlite3.IntegrityError):
            with db.tx() as conn:
                conn.execute(
                    "INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,"
                    "to_telecode,from_station_no,to_station_no) VALUES('T1','G1','','XMS','SHH','01','05')")

    # ---------------- 抓取时刻：新不盖旧 ----------------

    @staticmethod
    def _ticket_rec(seats: str, start: str, date=None) -> dict:
        return {
            "train_no": "T1", "station_train_code": "G1", "train_date": date,
            "from_telecode": "xms", "to_telecode": "shh",
            "from_station_no": "01", "to_station_no": "05",
            "start_time": start, "arrive_time": "13:00", "duration": "300",
            "can_web_buy": "Y", "seat_types": "ze", "seats": {"ze": seats},
            "exchange_train_flag": "", "dw_flag": "", "train_flag": "",
        }

    def test_newer_fetched_at_wins_and_key_columns_are_normalized(self):
        with db.tx() as conn:
            importer._save_with_conn(conn, "left_ticket", [self._ticket_rec("9", "09:00")], 1,
                                     fetched_at="2026-11-21T10:00:00")
        with db.tx() as conn:
            # 迟到的旧快照（并发抓取/重放）不得覆盖更新的快照
            importer._save_with_conn(conn, "left_ticket", [self._ticket_rec("1", "08:00")], 2,
                                     fetched_at="2026-11-21T09:00:00")

        row = db.rows("SELECT seats,start_time,train_date,from_telecode,raw_id FROM tickets")[0]
        self.assertEqual(json.loads(row["seats"]), {"ze": "9"})
        self.assertEqual(row["start_time"], "09:00")
        self.assertEqual(row["train_date"], "", "缺 train_date 必须落空串，否则唯一键失效")
        self.assertEqual(row["from_telecode"], "XMS", "电报码统一大写")
        self.assertEqual(row["raw_id"], 1)

        # 同一抓取时刻重复导入幂等（>=），更新快照正常覆盖
        with db.tx() as conn:
            importer._save_with_conn(conn, "left_ticket", [self._ticket_rec("8", "08:30")], 3,
                                     fetched_at="2026-11-21T10:00:00")
        with db.tx() as conn:
            importer._save_with_conn(conn, "left_ticket", [self._ticket_rec("7", "07:30")], 4,
                                     fetched_at="2026-11-21T11:00:00")
        rows = db.rows("SELECT seats,raw_id FROM tickets")
        self.assertEqual(len(rows), 1)
        self.assertEqual(json.loads(rows[0]["seats"]), {"ze": "7"})
        self.assertEqual(rows[0]["raw_id"], 4)

        def price(sno, price_val):
            return {"train_no": "T1", "station_train_code": "G1", "train_date": None,
                    "from_station_no": sno, "to_station_no": "10", "seat_type": "ze",
                    "seat_name": "二等座", "price": price_val}

        with db.tx() as conn:
            importer._save_with_conn(conn, "price", [price(5, 100.0)], 1,
                                     fetched_at="2026-11-21T10:00:00")
        with db.tx() as conn:
            importer._save_with_conn(conn, "price", [price("05", 55.5)], 2,
                                     fetched_at="2026-11-21T09:30:00")
        pr = db.rows("SELECT price,from_station_no,train_date FROM prices")
        self.assertEqual(len(pr), 1, "站序 zfill 对齐后必须命中原唯一键")
        self.assertEqual(pr[0]["price"], 100.0)
        self.assertEqual(pr[0]["from_station_no"], "05")
        self.assertEqual(pr[0]["train_date"], "")

    # ---------------- 空快照回放不得复活旧车次 ----------------

    def test_replay_empty_screen_clears_rows_and_marks_coverage_empty(self):
        screen = json.dumps({"data": [{
            "station_telecode": "XMS", "station_name": "厦门", "station_train_code": "G1",
            "train_no": "TNG1", "station_train_date": "2026-11-21", "station_no": 1,
            "arrive_time": "08:00", "start_time": "08:05",
            "start_station_name": "厦门", "end_station_name": "福州"}], "errorMsg": ""},
            ensure_ascii=False)
        params = json.dumps({"station": "XMS", "date": "20261121"})
        importer.replay_screen(screen, params, 1, "2026-11-21T08:00:00")
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM station_trains")[0]["c"], 1)
        # 上下文日期 8 位数字也要归一
        self.assertEqual(db.rows("SELECT status FROM station_screen_coverage")[0]["status"], "ok")

        # 空大屏是权威结果：回放必须删掉该站该日旧行，并写 coverage=empty
        empty = json.dumps({"data": None, "errorMsg": "无数据"}, ensure_ascii=False)
        importer.replay_screen(empty, params, 2, "2026-11-21T09:00:00")
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM station_trains")[0]["c"], 0)
        cov = db.rows("SELECT service_date,status,raw_id FROM station_screen_coverage")
        self.assertEqual([(c["service_date"], c["status"], c["raw_id"]) for c in cov],
                         [("2026-11-21", "empty", 2)])

    # ---------------- 时刻表完整性 ----------------

    def test_timetable_completeness_detects_truncated_snapshot(self):
        import crawl_all_timetables as cat

        def stops(tn, nos):
            return [(tn, f"G{tn[-1]}", "2026-11-21", no, f"站{no}", f"S{no}", "----", "08:00")
                    for no in nos]

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,"
                "station_name,telecode,arrive_time,start_time,enabled) VALUES(?,?,?,?,?,?,?,?,1)",
                stops("T_FULL", [1, 2, 3]) + stops("T_TRUNC", [1, 2, 4]) + stops("T_SINGLE", [1]),
            )
        comp = cat.timetable_completeness()
        self.assertTrue(comp["T_FULL"])
        self.assertFalse(comp["T_TRUNC"], "停站数 < 最大站序 = 截断，必须重爬")
        self.assertFalse(comp["T_SINGLE"], "单站时刻表无意义，不算完整")

        with db.tx() as conn:
            conn.executemany(
                "INSERT INTO station_trains(station_telecode,station_name,query_date,"
                "station_train_code,train_no,station_train_date,station_no) VALUES(?,?,?,?,?,?,1)",
                [("XMS", "厦门", "2026-11-21", f"G{i}", f"T_{n}", "2026-11-21")
                 for i, n in enumerate(("FULL", "TRUNC", "SINGLE", "NEW"), 1)],
            )
        got = {t["train_no"] for t in cat.collect_timetable_targets("2026-11-21", None, False, force=False)}
        self.assertEqual(got, {"T_TRUNC", "T_SINGLE", "T_NEW"})
        # force=True 时完整性不再作为跳过依据
        forced = {t["train_no"] for t in cat.collect_timetable_targets("2026-11-21", None, False, force=True)}
        self.assertIn("T_FULL", forced)

    # ---------------- 限速：地板/天花板/冷却 ----------------

    def test_rate_limit_floor_ceiling_and_cooldown(self):
        c = crawler.crawler
        self.assertGreaterEqual(crawler.MIN_INTERVAL, 1.0, "默认间隔不能快于 1 QPS")
        self.assertGreaterEqual(crawler.MIN_FLOOR, 1.0, "手工最快也不得突破 1 QPS")

        st = c.set_rate("manual", 0.1)
        self.assertEqual(st["mode"], "manual")
        self.assertEqual(st["manual_interval"], crawler.MIN_FLOOR, "过快的手工值必须抬到地板")
        st = c.set_rate("manual", 1e9)
        self.assertEqual(st["manual_interval"], crawler.MAX_CEIL, "过慢的手工值必须压到天花板")
        self.assertEqual(st["ceiling"], crawler.MAX_CEIL)

        before = c.status()["throttled_events"]
        c._interval = crawler.MIN_INTERVAL
        c._note_throttled(cooldown=False)  # 纯网络抖动：只放大间隔，不冷却
        self.assertGreater(c._interval, crawler.MIN_INTERVAL)
        self.assertEqual(c.status()["cooldown_remaining"], 0)

        c._note_throttled(retry_after=4.0)  # 风控：按 Retry-After 冷却
        self.assertGreaterEqual(c.status()["cooldown_remaining"], 3.0)
        c._note_throttled()  # 无 Retry-After 时指数退避叠加，不会缩短已有冷却
        self.assertGreaterEqual(c.status()["cooldown_remaining"], 3.0)
        c._note_throttled(retry_after=1e6)  # 荒谬值封顶，防止被锁死
        self.assertLessEqual(c.status()["cooldown_remaining"], crawler.COOLDOWN_MAX)
        self.assertEqual(c.status()["throttled_events"] - before, 3, "纯网络抖动不计入风控事件")

        st = c.set_rate("auto")  # 回到自动模式立即解除冷却
        self.assertEqual(st["mode"], "auto")
        self.assertEqual(st["cooldown_remaining"], 0)

    def test_search_param_limit_cap(self):
        from app import main as main_mod

        with self.assertRaises(main_mod.HTTPException) as ctx:
            main_mod._validate_search_params("2026-11-21", 2, 60, None, "balanced", None, None,
                                             limit=transfer.MAX_RESULT_LIMIT + 1)
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertIn(str(transfer.MAX_RESULT_LIMIT), ctx.exception.detail)
        # 上限本身与“不设上限”都必须放行
        main_mod._validate_search_params("2026-11-21", 2, 60, None, "balanced", None, None,
                                         limit=transfer.MAX_RESULT_LIMIT)
        main_mod._validate_search_params("2026-11-21", 2, 60, None, "balanced", None, None, limit=0)
        with self.assertRaises(main_mod.HTTPException) as ctx2:
            main_mod._validate_search_params("2026-11-21", 2, 60, None, "balanced", None, None, limit=-1)
        self.assertEqual(ctx2.exception.status_code, 400)

    # ---------------- 地理口径：枢纽覆盖 / 同城回退 / 自适应离群 ----------------

    def _seed(self, tc: str, name: str, city: str, *, lat=None, lon=None,
              status: str = "ok", src: str = "overpass", hub=None):
        with db.tx() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO stations(telecode,name,city,pinyin,short) VALUES(?,?,?,?,?)",
                (tc, name, city, tc.lower(), tc.lower()))
        if lat is not None and lon is not None:
            db.update_station_coords(tc, lat, lon, source=src, status=status,
                                     confidence=0.9, is_major_hub=hub)

    def _geo_index(self):
        from app import geo
        return geo.StationGeoIndex(db.rows("SELECT * FROM stations"), [],
                                   [], geo.load_transit_cities())

    def test_effective_hub_override_beats_default_name_list(self):
        from app import geo

        self.assertTrue(geo.effective_hub(0, None, "上海虹桥"))
        self.assertTrue(geo.effective_hub(0, None, "上海虹桥站"))
        self.assertFalse(geo.effective_hub(0, 0, "上海虹桥"), "人工关闭必须能压过默认站名清单")
        self.assertTrue(geo.effective_hub(0, 1, "某某小站"))
        self.assertTrue(geo.effective_hub(1, None, "某某小站"))

        # update_station_coords 只写 hub_override，不动物化列 is_major_hub
        self._seed("SHH", "上海虹桥", "上海", lat=31.19, lon=121.31, status="verified", hub=False)
        row = db.rows("SELECT is_major_hub, hub_override FROM stations WHERE telecode='SHH'")[0]
        self.assertEqual(row["is_major_hub"], 0)
        self.assertEqual(row["hub_override"], 0)
        self.assertFalse(self._geo_index().is_hub["SHH"], "显式关闭枢纽必须生效")
        # 后续坐标更新不传 is_major_hub 时必须保留既有人工意图
        db.update_station_coords("SHH", 31.20, 121.32, source="overpass", status="ok")
        self.assertEqual(
            db.rows("SELECT hub_override FROM stations WHERE telecode='SHH'")[0]["hub_override"], 0)

    def test_cross_city_fallback_gated_by_distance_and_spread(self):
        self._seed("AAA", "甲站A", "甲市", lat=30.00, lon=120.00)
        self._seed("BBB", "甲站B", "甲市", lat=30.60, lon=120.00)  # ~67km
        self._seed("CCC", "甲站C", "甲市", lat=30.05, lon=120.00)  # ~5.5km
        self._seed("DDD", "乙站D", "乙市")                         # 无坐标
        self._seed("EEE", "乙站E", "乙市", lat=30.00, lon=120.00)
        self._seed("FFF", "乙站F", "乙市", lat=40.00, lon=120.00)  # 与 E 相距 ~1100km
        self._seed("GGG", "丙站G", "丙市")                         # 整城无坐标

        idx = self._geo_index()
        self.assertTrue(idx.fallback_allowed("甲市", "AAA", "CCC"))
        self.assertFalse(idx.fallback_allowed("甲市", "AAA", "BBB"), "同城但相距 >60km 不得当作可换乘")
        self.assertFalse(idx.fallback_allowed("乙市", "DDD", "EEE"), "城市跨度 >100km 时缺坐标不得回退")
        self.assertTrue(idx.fallback_allowed("丙市", "GGG", "AAA"), "整城无坐标保持原行为（由开关控制）")

    def test_coord_audit_threshold_adapts_to_city_spread(self):
        from app import geo

        # 呼伦贝尔型：站点沿东西向铺开 300+km，都是真实同城站 —— 固定 150km 阈值会误伤
        for i, lon in enumerate((120.0, 121.5, 122.5, 123.5, 125.0), 1):
            self._seed(f"HL{i}", f"呼站{i}", "呼伦贝尔市", lat=49.0, lon=lon)
        # 紧凑型：本该同城的 3 站都在 3km 内，另有一个 300km 外的错坐标
        self._seed("P1", "紧站1", "紧凑市", lat=30.0, lon=120.0)
        self._seed("P2", "紧站2", "紧凑市", lat=30.02, lon=120.0)
        self._seed("P3", "紧站3", "紧凑市", lat=30.0, lon=120.03)
        self._seed("P4", "错站", "紧凑市", lat=32.7, lon=120.0)

        geo.audit_station_coords()

        hl = {r["telecode"]: r["coord_status"]
              for r in db.rows("SELECT telecode,coord_status FROM stations WHERE telecode LIKE 'HL%'")}
        self.assertEqual(len(hl), 5)
        self.assertTrue(all(s == "ok" for s in hl.values()), f"大跨度地级市不应被标疑：{hl}")
        pk = {r["telecode"]: (r["coord_status"], r["coord_issue"])
              for r in db.rows("SELECT telecode,coord_status,coord_issue FROM stations WHERE telecode LIKE 'P%'")}
        self.assertEqual(pk["P4"][0], "suspect")
        self.assertIn("city_outlier", pk["P4"][1])
        for tc in ("P1", "P2", "P3"):
            self.assertEqual(pk[tc][0], "ok", f"{tc} 属同城正常站，不应被判离群")


class TestRenumberingAndLegacyCompat(TempDBTestCase):
    """第九轮：车次改号（D↔T/K）兼容、改号映射学习、实验性地理开关、旧库完全向后兼容。"""

    # ---------------- 造数辅助 ----------------

    def _station(self, tc: str, name: str, city: str | None = None):
        with db.tx() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO stations(telecode,name,city,pinyin,short) VALUES(?,?,?,?,?)",
                (tc, name, city or name, tc.lower(), tc.lower()))

    def _screen(self, rows, date: str = "2026-11-21"):
        """rows: (站电报码, 站名, 车次号, train_no, 站序, 到, 发, 始发站名, 始发电报码, 终到站名, 终到电报码)"""
        with db.tx() as conn:
            conn.executemany(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,
                     station_train_code,train_no,station_train_date,start_train_date,station_no,
                     arrive_time,start_time,start_station_name,start_station_telecode,
                     end_station_name,end_station_telecode)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [(tc, nm, date, code, tn, date, date, no, arr, dep, ssn, sst, esn, est)
                 for (tc, nm, code, tn, no, arr, dep, ssn, sst, esn, est) in rows])
        transfer.invalidate_cache()

    def _stops(self, rows):
        """rows: (train_no, 车次号, 站序, 站名, 电报码, 到, 发)"""
        with db.tx() as conn:
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,
                     station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,'2026-11-21',?,?,?,?,?,1)""",
                rows)
        transfer.invalidate_cache()

    # ---------------- 车次头桥接 ----------------

    def test_bridge_covers_emu_renumbering_without_touching_filters(self):
        from app import parsers

        self.assertEqual(parsers.bridge_family("D1234"), "D")
        self.assertEqual(parsers.bridge_family("T1234", is_emu=True), "TN")
        self.assertTrue(parsers.bridge_compatible("D1234", True, "T1234", True))
        self.assertTrue(parsers.bridge_compatible("D1234", True, "K1234", False))
        self.assertFalse(parsers.bridge_compatible("T1234", False, "K1234", False),
                         "T 与 K 之间没有改号通道，不能互相顶替")
        self.assertFalse(parsers.bridge_compatible("G1", True, "D1", True))
        # 桥接只给出“候选”写法，不构成判重证据（判重见 test_repeat_train_prunes_*）
        self.assertIn("T1234", parsers.code_bridge_variants("D1234"))
        self.assertTrue(parsers.code_bridge_variants("D1234") & parsers.code_bridge_variants("T1234"))
        # ZNV/ZTK 是确定性 1:1 改写，判重可直接用；D↔T 不在其中，必须靠映射表
        self.assertIn("N1234", transfer._train_codes("T1234"))
        self.assertNotIn("T1234", transfer._train_codes("D1234", is_emu=True))
        # 但用户的车次头筛选不能被桥接污染：筛 D 不得带出 T/K 车次
        self.assertFalse(transfer._match_prefix("T1234", ["D"]))
        self.assertTrue(transfer._match_prefix("D1234", ["D"]))

    def test_ticket_resolution_uses_schedule_to_confirm_bridged_code(self):
        """动车组改号：数字段相同但字母头变了，只有发到时刻吻合才认。"""
        aux = {"by_exact": {}, "by_digits": {}, "by_sched": {}}
        new_rec = ("99000T123400", "T1234", "01", "05", "10:00", "12:00", "{}", 1, "", "", "", "")
        aux["by_digits"][("1234", "XMS", "SHH", "2026-11-21")] = [new_rec]
        aux["by_sched"][("XMS", "SHH", "2026-11-21", "10:00", "12:00")] = [new_rec]
        style_map = {}

        # 时刻吻合 -> 认作同一趟改号车
        self.assertEqual(
            transfer._resolve_live_ticket("27000D123400", "D1234", "XMS", "SHH", "2026-11-21",
                                          "10:00", "12:00", aux, style_map=style_map),
            new_rec)
        # 时刻对不上 -> 不能凭数字段硬套（否则会把别人的余票挂到本方案上）
        self.assertIsNone(
            transfer._resolve_live_ticket("27000D123400", "D1234", "XMS", "SHH", "2026-11-21",
                                          "08:00", "10:00", aux, style_map=style_map))
        # G 与 D 之间没有改号证据，同样不能套
        self.assertIsNone(
            transfer._resolve_live_ticket("27000G123400", "G1234", "XMS", "SHH", "2026-11-21",
                                          "10:00", "12:00", aux, style_map=style_map))

    def test_alias_resolves_identity_even_when_digits_change(self):
        rec = ("66000K889900", "K8899", "01", "05", "10:00", "12:00", "{}", 1, "", "", "", "")
        db.save_train_alias("27000D123400", "D1234", "66000K889900", "K8899")
        transfer.invalidate_cache()
        aux = {"by_exact": {("66000K889900", "XMS", "SHH", "2026-11-21"): rec},
               "by_digits": {}, "by_sched": {}}
        # 数字段完全不同（1234 vs 8899），只有映射表能连上
        self.assertEqual(
            transfer._resolve_live_ticket("27000D123400", "D1234", "XMS", "SHH", "2026-11-21",
                                          "10:00", "12:00", aux, style_map={}),
            rec)
        # 一对多视为不确定：不参与自动关联
        db.save_train_alias("27000D123400", "D1234", "77000T555500", "T5555")
        transfer.invalidate_cache()
        self.assertEqual(db.train_alias_map()["train_no"].get("27000D123400"), None)
        self.assertIsNone(
            transfer._resolve_live_ticket("27000D123400", "D1234", "XMS", "SHH", "2026-11-21",
                                          "10:00", "12:00", aux, style_map={}))
        # 旧号歧义后，反向单侧看似唯一的映射也不得进入索引（否则判重会误剪真实方案）
        mp_amb = db.train_alias_map()
        self.assertIsNone(mp_amb["code"].get("K8899"), "旧号歧义后其全部映射都要退出索引")
        self.assertIsNone(mp_amb["code"].get("T5555"), "反向单侧也不得泄漏进索引")

        # 对照：歧义解除（删掉一条）后，双向 1:1 立即恢复
        rows_now = db.list_train_aliases()
        db.delete_train_alias(next(r["id"] for r in rows_now if r["new_code"] == "T5555"))
        transfer.invalidate_cache()
        mp_ok = db.train_alias_map()
        self.assertEqual(mp_ok["code"].get("D1234"), "K8899")
        self.assertEqual(mp_ok["code"].get("K8899"), "D1234")

    def test_repeat_train_prunes_same_physical_train_under_two_codes(self):
        for tc, nm in (("A1", "甲站"), ("B1", "乙站"), ("C1", "丙站")):
            self._station(tc, nm, "甲市" if tc != "C1" else "丙市")
        # 同一物理车次：甲→乙 的批次记作 D1234，乙→丙 的批次记作 T1234（不同 train_no）
        self._screen([
            ("A1", "甲站", "D1234", "27000D123400", 1, "----", "08:00", "甲站", "A1", "丙站", "C1"),
            ("B1", "乙站", "D1234", "27000D123400", 2, "10:00", "10:10", "甲站", "A1", "丙站", "C1"),
            ("B1", "乙站", "T1234", "99000T123400", 2, "10:00", "10:10", "甲站", "A1", "丙站", "C1"),
            ("C1", "丙站", "T1234", "99000T123400", 3, "12:00", "----", "甲站", "A1", "丙站", "C1"),
        ])
        kw = dict(min_wait=5, max_wait=600, max_legs=2, allow_cross_station=False, limit=0)
        # 只有字母不同、train_no 不同：判重属于“会删方案”的剪枝，无映射证据时宁可漏剪不误剪
        before = transfer.search("甲站", "丙站", "2026-11-21", **kw)
        self.assertEqual(before["prune_stats"]["repeat_train"], 0,
                         "未确认映射前不得凭车次头相似度剪枝（D1234 与 T1234 可能是两趟真车）")

        # 物理证据（同区间、同到发时刻、不同 train_no）由 learn/人工确认后，判重立即生效
        db.save_train_alias("27000D123400", "D1234", "99000T123400", "T1234")
        transfer.invalidate_cache()
        res = transfer.search("甲站", "丙站", "2026-11-21", **kw)
        self.assertGreaterEqual(res["prune_stats"]["repeat_train"], 1,
                                "D1234 与 T1234 已确认是同一趟车，必须按同车判重剪掉")
        for tr in res["transfers"]:
            codes = [lg.get("train") or "" for lg in tr["legs"]]
            self.assertNotEqual(sorted(codes), ["D1234", "T1234"], "同一趟车不能坐两次")
        # 直达仍应在（甲→丙 两段拼不起来，但同一 train_no 的完整停站并不存在，故只校验未被过度剪枝）
        self.assertEqual([p for p in res["transfers"] if len(p["legs"]) == 1], [])

    def test_multi_leg_counts_confirmed_alias_as_same_train(self):
        """多程引擎必须与大屏引擎同口径：改号映射确认的两段不能拼成“同一趟车坐两次”。"""
        for tc, nm, city in (("A1", "甲站", "甲市"), ("B1", "乙站", "乙市"),
                             ("C1", "丙站", "丙市"), ("D1", "丁站", "丁市")):
            self._station(tc, nm, city)
        # X：甲→乙（旧号 D1234）；G2：乙→丙；Y：丙→丁（新号 T1234，映射后与 X 同为一趟车）
        self._stops([
            ("27000D123400", "D1234", 1, "甲站", "A1", "----", "08:00"),
            ("27000D123400", "D1234", 2, "乙站", "B1", "10:00", "10:10"),
            ("31000G200000", "G2", 1, "乙站", "B1", "----", "10:40"),
            ("31000G200000", "G2", 2, "丙站", "C1", "11:20", "11:30"),
            ("99000T123400", "T1234", 1, "丙站", "C1", "----", "12:00"),
            ("99000T123400", "T1234", 2, "丁站", "D1", "14:00", "----"),
        ])
        kw = dict(min_wait=30, max_wait=180, max_legs=3, expand_city=False,
                  allow_cross_station=False, limit=0)
        before = transfer.search("甲站", "丁站", "2026-11-21", **kw)
        pairs = [[lg.get("train") for lg in tr["legs"]] for tr in before["transfers"]
                 if len(tr["legs"]) == 3]
        self.assertIn(["D1234", "G2", "T1234"], pairs,
                      "无映射时两段是不同车次号，三程方案应被枚举出来（否则本用例失去意义）")
        self.assertEqual(before["prune_stats"]["repeat_train"], 0,
                         "未确认映射前不得凭字母族猜测剪枝")

        db.save_train_alias("27000D123400", "D1234", "99000T123400", "T1234")
        transfer.invalidate_cache()
        after = transfer.search("甲站", "丁站", "2026-11-21", **kw)
        self.assertGreaterEqual(after["prune_stats"]["repeat_train"], 1,
                                "已确认映射必须让多程判重生效")
        for tr in after["transfers"]:
            codes = [lg.get("train") or "" for lg in tr["legs"]]
            self.assertNotIn(["D1234", "G2", "T1234"], [codes], "同一趟车不能坐两次")

    def test_two_leg_counts_confirmed_alias_as_same_train(self):
        """两程引擎同口径：映射确认的“接力”其实是同一趟车，不能当作换乘方案返回。"""
        for tc, nm, city in (("A1", "甲站", "甲市"), ("B1", "乙站", "乙市"), ("D1", "丁站", "丁市")):
            self._station(tc, nm, city)
        self._stops([
            ("27000D123400", "D1234", 1, "甲站", "A1", "----", "08:00"),
            ("27000D123400", "D1234", 2, "乙站", "B1", "10:00", "10:10"),
            ("99000T123400", "T1234", 1, "乙站", "B1", "----", "10:40"),
            ("99000T123400", "T1234", 2, "丁站", "D1", "14:00", "----"),
        ])
        kw = dict(min_wait=30, max_wait=180, max_legs=2, expand_city=False,
                  allow_cross_station=False, limit=0)
        before = transfer.search("甲站", "丁站", "2026-11-21", **kw)
        self.assertTrue([p for p in before["transfers"] if len(p["legs"]) == 2],
                        "未确认映射前这是两个不同车次号，两程方案应成立")
        self.assertEqual(before["prune_stats"]["repeat_train"], 0)

        db.save_train_alias("27000D123400", "D1234", "99000T123400", "T1234")
        transfer.invalidate_cache()
        after = transfer.search("甲站", "丁站", "2026-11-21", **kw)
        self.assertGreaterEqual(after["prune_stats"]["repeat_train"], 1)
        self.assertFalse([p for p in after["transfers"] if len(p["legs"]) == 2],
                         "映射确认后同一趟车不得作为两程方案出现")

    def test_train_alias_endpoints_crud_and_learn(self):
        from app import main as main_mod

        self.assertEqual(main_mod.get_config()["train_alias_count"], 0)
        self.assertEqual(main_mod.list_train_aliases()["aliases"], [])

        out = main_mod.save_train_alias(main_mod.TrainAliasBody(
            old_train_no="27000D123400", old_code="D1234",
            new_train_no="99000T123400", new_code="T1234", note="人工确认"))
        self.assertEqual(out["alias"]["note"], "人工确认")
        # 落库后必须立刻能驱动查询（数据版本号变更会让别名快照失效）
        self.assertEqual(db.train_alias_map()["code"].get("D1234"), "T1234")
        self.assertEqual(transfer._alias_snapshot()["code"].get("D1234"), "T1234")
        listed = main_mod.list_train_aliases()
        self.assertEqual(len(listed["aliases"]), 1)
        self.assertEqual(listed["resolved"]["train_no"].get("99000T123400"), "27000D123400")

        main_mod.set_config(main_mod.ConfigBody(geo_experimental=False))
        self.assertEqual(main_mod.get_config()["train_alias_count"], 1)

        self.assertEqual(main_mod.learn_train_aliases(dry_run=True)["saved"], 0, "dry-run 不得落库")
        self.assertEqual(main_mod.delete_train_alias(listed["aliases"][0]["id"])["deleted"], 1)
        self.assertEqual(main_mod.get_config()["train_alias_count"], 0)

    def test_screen_completion_uses_bridged_route_with_time_guard(self):
        self._station("A1", "甲站")
        self._station("B1", "乙站")
        self._station("C1", "丙站")
        # 时刻表：train_no Z，车次号 D1234，甲 08:00 → 乙 10:00/10:10 → 丙 12:00
        self._stops([
            ("99000Z000100", "D1234", 1, "甲站", "A1", "----", "08:00"),
            ("99000Z000100", "D1234", 2, "乙站", "B1", "10:00", "10:10"),
            ("99000Z000100", "D1234", 3, "丙站", "C1", "12:00", "----"),
        ])
        # 大屏只拍到乙站，且车次号已改成 T1234 —— 族内回退应补全甲/丙
        self._screen([
            ("B1", "乙站", "T1234", "77000T123400", 2, "10:00", "10:10", "甲站", "A1", "丙站", "C1"),
        ])
        scr = transfer._load_screen()
        tts = transfer._load_trains()
        transfer._complete_screen_from_tt(scr, tts)
        obs = next(iter(scr.values()))["obs"]
        self.assertIn("A1", obs, "改号后仍应按同区间族补全始发站")
        self.assertIn("C1", obs)
        self.assertTrue(obs["A1"].get("bridged"))

        # 时刻对不上 -> 不得贴别人的停站表（防“同区间同族不同车”被认成一趟）
        with db.tx() as conn:
            conn.execute("DELETE FROM station_trains")
            conn.execute("DELETE FROM train_stops")
        self._stops([
            ("99000Z000100", "D1234", 1, "甲站", "A1", "----", "08:00"),
            ("99000Z000100", "D1234", 2, "乙站", "B1", "10:00", "10:10"),
            ("99000Z000100", "D1234", 3, "丙站", "C1", "12:00", "----"),
        ])
        self._screen([
            ("B1", "乙站", "T1234", "77000T123400", 2, "11:30", "11:40", "甲站", "A1", "丙站", "C1"),
        ])
        scr2 = transfer._load_screen()
        tts2 = transfer._load_trains()
        transfer._complete_screen_from_tt(scr2, tts2)
        self.assertEqual(set(next(iter(scr2.values()))["obs"]), {"B1"},
                         "时刻不吻合时宁可缺停站，也不能贴错")

    # ---------------- 改号映射学习 ----------------

    def test_learn_requires_unique_physical_evidence(self):
        from app import train_alias

        self._station("B1", "乙站")
        self._screen([
            ("B1", "乙站", "D1234", "27000D123400", 2, "10:00", "10:10", "甲站", "A1", "丙站", "C1"),
        ])
        self._stops([
            ("99000T123400", "T1234", 1, "甲站", "A1", "----", "08:00"),
            ("99000T123400", "T1234", 2, "乙站", "B1", "10:00", "10:10"),
            ("99000T123400", "T1234", 3, "丙站", "C1", "12:00", "----"),
        ])
        dry = train_alias.learn(dry_run=True)
        self.assertEqual(dry["proposal_count"], 1)
        self.assertEqual(dry["saved"], 0, "dry-run 不得落库")
        self.assertEqual(dry["proposals"][0]["old_code"], "D1234")
        self.assertEqual(dry["proposals"][0]["new_code"], "T1234")

        applied = train_alias.learn(dry_run=False)
        self.assertEqual(applied["saved"], 1)
        mp = db.train_alias_map()
        self.assertEqual(mp["train_no"].get("27000D123400"), "99000T123400")
        self.assertEqual(mp["code"]["D1234"], "T1234")

        # 同站同刻再来一趟同区间车 -> 双向都不唯一，必须拒绝（否则会串车）
        db.delete_train_alias(db.list_train_aliases()[0]["id"])
        self._stops([
            ("88000K555500", "K5555", 1, "甲站", "A1", "----", "08:00"),
            ("88000K555500", "K5555", 2, "乙站", "B1", "10:00", "10:10"),
            ("88000K555500", "K5555", 3, "丙站", "C1", "12:00", "----"),
        ])
        amb = train_alias.learn(dry_run=True)
        self.assertEqual(amb["proposal_count"], 0, "一对多不得自动写入")
        self.assertGreaterEqual(amb["ambiguous"], 1)

    # ---------------- 实验性地理开关 ----------------

    def test_learn_uniqueness_ignores_limit_window(self):
        """唯一性判定必须看全量证据：窗口外的冲突对侧（hits 更低、被 limit 排除）同样算歧义。"""
        from app import train_alias

        self._station("A1", "甲站", "甲市")
        self._station("B1", "乙站", "乙市")
        self._station("C1", "丙站", "丙市")
        # 目标对：D2000 的大屏记录与 T2000 在乙/丙两站吻合（hits=2）
        self._screen([
            ("B1", "乙站", "D2000", "27000D200000", 2, "10:00", "10:10", "甲站", "A1", "丁站", "D1"),
            ("C1", "丙站", "D2000", "27000D200000", 3, "12:00", "12:10", "甲站", "A1", "丁站", "D1"),
        ])
        self._stops([
            ("99000T200000", "T2000", 1, "甲站", "A1", "----", "08:00"),
            ("99000T200000", "T2000", 2, "乙站", "B1", "10:00", "10:10"),
            ("99000T200000", "T2000", 3, "丙站", "C1", "12:00", "12:10"),
            ("99000T200000", "T2000", 4, "丁站", "D1", "14:00", "----"),
            # 冲突对侧：T2001 与 D2000 在乙站同刻吻合（hits=1，排序在窗口之外）
            ("99000T200100", "T2001", 1, "乙站", "B1", "10:00", "10:10"),
        ])
        # 9 个填充对（各自独立车次/时刻，hits=2）：把 (D2000,T2000) 顶进 limit=10 的窗口，
        # 同时把冲突对 (D2000,T2001) 挤到窗口外 —— 旧实现（只在窗口内判唯一）会误写这条假 1:1
        for i in range(1, 10):
            hm = f"{i:02d}"
            self._screen([
                ("B1", "乙站", f"DF{i}", f"27000DF{i:04d}00", 1, f"{hm}:00", f"{hm}:10", "甲站", "A1", "丁站", "D1"),
                ("C1", "丙站", f"DF{i}", f"27000DF{i:04d}00", 2, f"{hm}:20", f"{hm}:30", "甲站", "A1", "丁站", "D1"),
            ])
            self._stops([
                (f"99000TF{i:04d}00", f"TF{i}", 1, "乙站", "B1", f"{hm}:00", f"{hm}:10"),
                (f"99000TF{i:04d}00", f"TF{i}", 2, "丙站", "C1", f"{hm}:20", f"{hm}:30"),
            ])
        res = train_alias.learn(dry_run=True, limit=10)
        self.assertEqual(res["scanned"], 10, "窗口确实截断了连接结果（否则本用例失去意义）")
        self.assertEqual(res["proposal_count"], 0, "窗口外的冲突证据也必须参与唯一性判定")
        self.assertGreaterEqual(res["ambiguous"], 1)
        # 对照：全量扫描时结论一致（歧义），证明不是窗口效应的偶发
        res_full = train_alias.learn(dry_run=True, limit=20000)
        self.assertEqual(res_full["proposal_count"], 0)

    def test_learn_uniqueness_groups_by_physical_train_no(self):
        """唯一性聚合必须按物理身份（train_no）分组，而不是 (train_no, code)。

        同一 train_no 跨日期快照的车次码会变（调图改码）：按码分组会把
        “一个物理车对多个对侧身份”拆成多个假 1:1 写进映射表，进而误剪真实方案。
        """
        from app import train_alias

        self._station("B1", "乙站", "乙市")
        # 同一物理车 99000T200000：11-14 快照记 T2000（10:00 过乙站），11-21 快照记 V2000（11:00 过乙站）
        # （train_stops 的 UNIQUE 是 (train_no, train_date, station_no)，跨日期允许同站两行，故用原生 SQL）
        with db.tx() as conn:
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,
                     station_name,telecode,arrive_time,start_time,enabled)
                   VALUES(?,?,?,?,?,?,?,?,1)""",
                [("99000T200000", "T2000", "2026-11-14", 1, "甲站", "A1", "----", "08:00"),
                 ("99000T200000", "T2000", "2026-11-14", 2, "乙站", "B1", "10:00", "10:10"),
                 ("99000T200000", "T2000", "2026-11-14", 3, "丙站", "C1", "12:00", "----"),
                 ("99000T200000", "V2000", "2026-11-21", 1, "甲站", "A1", "----", "09:00"),
                 ("99000T200000", "V2000", "2026-11-21", 2, "乙站", "B1", "11:00", "11:10"),
                 ("99000T200000", "V2000", "2026-11-21", 3, "丙站", "C1", "13:00", "----")])
        transfer.invalidate_cache()
        # 两趟大屏车分别按时刻命中同一个物理车（的不同码快照）
        self._screen([
            ("B1", "乙站", "K300", "27000K300000", 2, "10:00", "10:10", "甲站", "A1", "丙站", "C1"),
            ("B1", "乙站", "K100", "27000K100000", 2, "11:00", "11:10", "甲站", "A1", "丙站", "C1"),
        ])
        res = train_alias.learn(dry_run=True)
        self.assertEqual(res["proposal_count"], 0,
                         "同一物理车命中两个对侧身份 = 多对一，必须判歧义，"
                         "不得拆成 (K300→T2000) 与 (K100→V2000) 两条假 1:1")
        self.assertGreaterEqual(res["ambiguous"], 2)

    def test_geo_is_experimental_and_gated_off_by_default(self):
        from app import main as main_mod
        import inspect
        import os as _os

        self.assertFalse(db.geo_experimental(), "地理判定默认必须关闭")
        self.assertFalse(main_mod.get_config()["geo_experimental"])

        captured = {}
        real_sig = inspect.signature(transfer.search)

        def fake_search(*a, **k):
            captured["bound"] = real_sig.bind(*a, **k).arguments
            return {"transfers": [], "direct": []}

        with mock.patch.object(transfer, "search", fake_search):
            res = main_mod.transfers("甲站", "丙站", "2026-11-21", allow_cross_station=True,
                                     cross_radius_km=20.0, transit_discount_on=True,
                                     fallback_ungeocoded=True)
        self.assertFalse(res["geo_experimental"])
        self.assertIs(captured["bound"]["allow_cross_station"], False)
        self.assertEqual(captured["bound"]["cross_radius_km"], 0.0)
        self.assertIs(captured["bound"]["transit_discount_on"], False)
        self.assertIs(captured["bound"]["fallback_ungeocoded"], False)

        # 显式开启后才按请求放行
        main_mod.set_config(main_mod.ConfigBody(geo_experimental=True))
        self.assertTrue(db.geo_experimental())
        with mock.patch.object(transfer, "search", fake_search):
            main_mod.transfers("甲站", "丙站", "2026-11-21", allow_cross_station=True,
                               cross_radius_km=20.0)
        self.assertIs(captured["bound"]["allow_cross_station"], True)
        self.assertEqual(captured["bound"]["cross_radius_km"], 20.0)

        # 环境变量优先级高于库内设置（便于 CI / 调试）
        main_mod.set_config(main_mod.ConfigBody(geo_experimental=True))
        with mock.patch.dict(_os.environ, {"GEO_EXPERIMENTAL": "0"}):
            self.assertFalse(db.geo_experimental())
        with mock.patch.dict(_os.environ, {"GEO_EXPERIMENTAL": "1"}):
            self.assertTrue(db.geo_experimental())

    # ---------------- 旧库完全向后兼容 ----------------

    @staticmethod
    def _v0_ddl(table: str, extra_col: str = "") -> str:
        """把终版 DDL 还原成 v0 形态：唯一键列可空无默认、无 fetched_at、多一个第三方列。"""
        ddl = db._table_ddl(table)
        out = []
        for ln in ddl.split("\n"):
            s = ln.strip()
            if s == "fetched_at TEXT NOT NULL DEFAULT '',":
                continue
            for col in ("train_date", "from_telecode", "to_telecode", "from_station_no",
                        "to_station_no", "station_train_date"):
                if s == f"{col} TEXT NOT NULL DEFAULT '',":
                    ln = ln.replace(f"{col} TEXT NOT NULL DEFAULT '',", f"{col} TEXT,")
                    break
            out.append(ln)
        ddl = "\n".join(out)
        if extra_col:
            ddl = ddl.replace("  UNIQUE(", f"  {extra_col} TEXT,\n  UNIQUE(", 1)
        return ddl.replace(f"CREATE TABLE IF NOT EXISTS {table}", f"CREATE TABLE {table}", 1)

    def test_v0_database_converges_to_final_schema_without_data_loss(self):
        # 1) 造出 v0 形态（唯一键列可空、无 fetched_at、带一个第三方列）
        for table, extra in (("tickets", "legacy_note"), ("prices", ""),
                             ("train_stops", ""), ("station_trains", "")):
            with db._write_lock, db.tx() as conn:
                conn.execute(f"DROP TABLE {table}")
                conn.execute(self._v0_ddl(table, extra))
        with db._write_lock, db.tx() as conn:
            conn.execute("PRAGMA user_version=0")   # 未记录版本的旧库

            conn.execute(
                """INSERT INTO raw_payloads(api_type,params,source,fetched_at,payload)
                   VALUES('left_ticket','{}','test','2026-11-20T09:00:00','{}')""")
            raw_id = conn.execute("SELECT id FROM raw_payloads").fetchone()[0]
            # 同一逻辑键的重复行（旧库 NULL 电报码让 UNIQUE 失效）
            conn.executemany(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,
                       to_telecode,from_station_no,to_station_no,start_time,arrive_time,seats,raw_id,
                       legacy_note)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                [("T1", "G1", "2026-11-21", None, None, "01", "05", "08:00", "12:00", '{"ze":"1"}', raw_id, "来自旧库"),
                 ("T1", "G1", "2026-11-21", None, None, "01", "05", "09:00", "13:00", '{"ze":"9"}', raw_id, "来自旧库")])
            conn.execute(
                """INSERT INTO prices(train_no,station_train_code,train_date,from_station_no,
                       to_station_no,seat_type,seat_name,price,raw_id)
                   VALUES('T1','G1','2026-11-21','01','05','ze','二等座',100.0,?)""", (raw_id,))
            # 时刻表：station_no 非空（v0 就是 NOT NULL），日期列则是可空且真为 NULL
            conn.executemany(
                """INSERT INTO train_stops(train_no,station_train_code,train_date,station_no,
                       station_name,telecode,arrive_time,start_time,enabled,raw_id)
                   VALUES(?,?,?,?,?,?,?,?,1,?)""",
                [("T1", "G1", None, 1, "甲站", "A1", "----", "08:00", raw_id),
                 ("T1", "G1", None, 2, "丙站", "C1", "12:00", "----", raw_id)])
            # 大屏：station_train_date 为 NULL（v0 允许），coverage 尚未回填
            conn.execute(
                """INSERT INTO station_trains(station_telecode,station_name,query_date,
                       station_train_code,train_no,station_train_date,station_no,
                       arrive_time,start_time,raw_id)
                   VALUES('A1','甲站','2026-11-21','G1','T1',NULL,1,'----','08:00',?)""", (raw_id,))
            conn.execute(
                """INSERT INTO stations(telecode,name,city,pinyin,short,lat,lon,coord_status)
                   VALUES('A1','甲站','甲市','a','a',30.0,120.0,'missing')""")

        self.assertTrue(db._needs_rebuild(db.get_conn(), "tickets", db._UNIQUE_KEYS["tickets"]),
                        "fixture 必须真的处于“需要重建”的旧形态，否则本用例形同虚设")

        db.init_db()

        # 2) 结构已收敛到终版
        self.assertEqual(db.rows("PRAGMA user_version")[0]["user_version"], db.SCHEMA_VERSION)
        for table, keys in db._UNIQUE_KEYS.items():
            self.assertFalse(db._needs_rebuild(db.get_conn(), table, keys),
                             f"{table} 必须收敛到终版结构")
        # 3) 数据不丢：同键重复合并成一条，第三方列原样保留
        tk = db.rows("SELECT train_date,from_telecode,to_telecode,start_time,legacy_note,fetched_at FROM tickets")
        self.assertEqual(len(tk), 1)
        self.assertEqual(tk[0]["train_date"], "2026-11-21")
        self.assertEqual(tk[0]["from_telecode"], "")
        self.assertEqual(tk[0]["start_time"], "09:00", "合并保留最新一版")
        self.assertEqual(tk[0]["legacy_note"], "来自旧库", "终版没有的列不能被重建丢掉")
        self.assertEqual(tk[0]["fetched_at"], "2026-11-20T09:00:00", "抓取时刻应从留档回填")
        self.assertEqual(len(db.rows("SELECT * FROM prices")), 1)
        self.assertEqual([r["train_date"] for r in db.rows("SELECT train_date FROM train_stops")],
                         ["", ""], "train_stops.train_date 的 NULL 必须归一为空串")
        self.assertEqual([r["station_train_date"] for r in db.rows("SELECT station_train_date FROM station_trains")],
                         [""])
        # 4) 版本闸门内的存量修复同样生效
        self.assertEqual(db.rows("SELECT coord_status FROM stations WHERE telecode='A1'")[0]["coord_status"], "ok")
        cov = db.rows("SELECT station_telecode,status FROM station_screen_coverage")
        self.assertEqual([(c["station_telecode"], c["status"]) for c in cov], [("A1", "ok")])
        # 5) 收敛后照常读写：自增序号、约束、业务查询都正常
        with db.tx() as conn:
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,
                       to_telecode,from_station_no,to_station_no) VALUES('T2','G2','2026-11-21','A1','C1','01','02')""")
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM tickets")[0]["c"], 2)
        with self.assertRaises(sqlite3.IntegrityError):
            with db.tx() as conn:
                conn.execute(
                    """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,
                           to_telecode,from_station_no,to_station_no) VALUES('T2','G2','2026-11-21','A1','C1','01','02')""")
        self.assertIn("A1", {s["telecode"] for s in db.resolve_stations("甲站")})
        self.assertEqual(transfer._price_map("2026-11-21")[("T1", "01", "05")]["items"][0]["price"], 100.0)

    def test_rebuild_keeps_row_with_latest_fetched_at(self):
        """重复行合并时按 fetched_at 取最新：即使"新数据"的 rowid 更小（原地 UPDATE 过的旧库）。"""
        for table in ("tickets",):
            with db._write_lock, db.tx() as conn:
                conn.execute(f"DROP TABLE {table}")
                conn.execute(self._v0_ddl(table))
                conn.execute("ALTER TABLE tickets ADD COLUMN fetched_at TEXT")
                conn.execute("PRAGMA user_version=0")
                # 新版数据先插入（rowid 小、fetched_at 新）；旧版后插入（rowid 大、fetched_at 旧）
                conn.executemany(
                    """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,
                           to_telecode,from_station_no,to_station_no,start_time,arrive_time,seats,fetched_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                    [("T1", "G1", "2026-11-21", None, None, "01", "05", "09:00", "13:00", '{"ze":"9"}', "2026-11-20T10:00:00"),
                     ("T1", "G1", "2026-11-21", None, None, "01", "05", "08:00", "12:00", '{"ze":"1"}', "2026-11-20T08:00:00")])
        db.init_db()
        tk = db.rows("SELECT seats, fetched_at FROM tickets")
        self.assertEqual(len(tk), 1)
        self.assertEqual(tk[0]["seats"], '{"ze":"9"}', "必须按 fetched_at 保留最新一版，而不是最后插入的那行")
        self.assertEqual(tk[0]["fetched_at"], "2026-11-20T10:00:00")

    def test_rebuild_normalizes_null_in_notnull_default_columns(self):
        """重建表里非键"必填+默认值"列的 NULL 必须归一成默认值，而不是迁移失败。

        依据 SQLite 文档：INSERT OR REPLACE 遇 NOT NULL 冲突时自动用该列默认值替换 NULL。
        本用例把这一语义钉住（模拟第三方分叉把 train_code_aliases 建成可空并塞 NULL）。
        """
        with db._write_lock, db.tx() as conn:
            ddl = db._table_ddl("train_code_aliases").replace(
                "CREATE TABLE IF NOT EXISTS train_code_aliases",
                "CREATE TABLE train_code_aliases", 1
            ).replace("source TEXT NOT NULL DEFAULT 'manual',", "source TEXT,") \
             .replace("confidence REAL NOT NULL DEFAULT 1.0,", "confidence REAL,")
            conn.execute("DROP TABLE train_code_aliases")
            conn.execute(ddl)
            conn.execute("PRAGMA user_version=0")
            conn.execute(
                """INSERT INTO train_code_aliases(old_train_no,old_code,new_train_no,new_code,source,confidence)
                   VALUES('27000D123400','D1234','99000T123400','T1234',NULL,NULL)""")
        db.init_db()
        row = db.rows("SELECT source, confidence FROM train_code_aliases")
        self.assertEqual(len(row), 1)
        self.assertEqual(row[0]["source"], "manual", "NULL 必须归一成声明的默认值")
        self.assertEqual(row[0]["confidence"], 1.0)


class TestMainDbBackwardCompat(TempDBTestCase):
    """主数据库向后兼容契约（只约束核心表；地理等新功能表可自由演进）：

    1) 历史版本(v1/v2)的主表列必须是当前终版的子集——列只允许增加，
       不允许改名/删除（改名对旧库等价于“丢旧列+多新列”，旧数据会读不出来）；
    2) 任意历史版本号的库都能收敛到终版且不丢数据；
    3) 版本号比程序更新的库必须拒绝打开（防止按旧 DDL 把新结构改坏）；
    4) 第三方/未知表一律不碰。
    """

    # 从 git 历史提取的真实历史列清单（v1=a2e9181, v2=ad940c9），作为契约字面量钉死
    LEGACY_V1_COLS = {
        "stations": ['telecode', 'name', 'pinyin', 'short', 'city', 'lat', 'lon', 'coord_source', 'coord_updated_at', 'coord_status', 'coord_grid', 'coord_confidence', 'coord_issue', 'transit_zone_id', 'nearest_rail_stop_distance_m', 'rail_access_mode', 'is_major_hub', 'transfer_facility_status', 'transfer_facility_source', 'transfer_facility_checked_at', 'transfer_facility_note'],
        "station_trains": ['id', 'station_telecode', 'station_name', 'query_date', 'station_train_code', 'train_no', 'station_train_date', 'start_train_date', 'station_no', 'arrive_time', 'start_time', 'stopover_time', 'arrive_day_diff', 'start_day_diff', 'start_station_name', 'start_station_telecode', 'end_station_name', 'end_station_telecode', 'train_class_name', 'seat_types', 'running_fig', 'train_style', 'jiaolu_train_style', 'train_flag', 'start_start_time', 'end_arrive_time', 'running_time', 'distance', 'raw_id'],
        "train_stops": ['id', 'train_no', 'station_train_code', 'train_date', 'station_no', 'station_name', 'telecode', 'arrive_time', 'start_time', 'stopover_time', 'enabled', 'raw_id'],
        "tickets": ['id', 'train_no', 'station_train_code', 'train_date', 'from_telecode', 'to_telecode', 'from_station_no', 'to_station_no', 'start_time', 'arrive_time', 'duration', 'can_web_buy', 'seat_types', 'seats', 'exchange_train_flag', 'dw_flag', 'train_flag', 'raw_id'],
        "prices": ['id', 'train_no', 'station_train_code', 'train_date', 'from_station_no', 'to_station_no', 'seat_type', 'seat_name', 'price', 'raw_id'],
        "raw_payloads": ['id', 'api_type', 'params', 'source', 'fetched_at', 'payload', 'http_status', 'response_headers', 'error'],
        "station_screen_coverage": ['station_telecode', 'service_date', 'status', 'fetched_at', 'raw_id'],
        "transfer_groups": ['id', 'name', 'default_extra_min', 'note', 'enabled_by_default', 'connect_mode', 'hub_telecode', 'created_at'],
        "transfer_group_members": ['group_id', 'telecode'],
        "transfer_pair_overrides": ['id', 'a_telecode', 'b_telecode', 'mode', 'custom_extra_min', 'note', 'created_at', 'updated_at'],
        "settings": ['key', 'value'],
    }
    LEGACY_V2_COLS = {
        "stations": ['telecode', 'name', 'pinyin', 'short', 'city', 'lat', 'lon', 'coord_source', 'coord_updated_at', 'coord_status', 'coord_grid', 'coord_confidence', 'coord_issue', 'transit_zone_id', 'nearest_rail_stop_distance_m', 'rail_access_mode', 'is_major_hub', 'hub_override', 'transfer_facility_status', 'transfer_facility_source', 'transfer_facility_checked_at', 'transfer_facility_note'],
        "station_trains": ['id', 'station_telecode', 'station_name', 'query_date', 'station_train_code', 'train_no', 'station_train_date', 'start_train_date', 'station_no', 'arrive_time', 'start_time', 'stopover_time', 'arrive_day_diff', 'start_day_diff', 'start_station_name', 'start_station_telecode', 'end_station_name', 'end_station_telecode', 'train_class_name', 'seat_types', 'running_fig', 'train_style', 'jiaolu_train_style', 'train_flag', 'start_start_time', 'end_arrive_time', 'running_time', 'distance', 'raw_id'],
        "train_stops": ['id', 'train_no', 'station_train_code', 'train_date', 'station_no', 'station_name', 'telecode', 'arrive_time', 'start_time', 'stopover_time', 'enabled', 'raw_id'],
        "tickets": ['id', 'train_no', 'station_train_code', 'train_date', 'from_telecode', 'to_telecode', 'from_station_no', 'to_station_no', 'start_time', 'arrive_time', 'duration', 'can_web_buy', 'seat_types', 'seats', 'exchange_train_flag', 'dw_flag', 'train_flag', 'fetched_at', 'raw_id'],
        "prices": ['id', 'train_no', 'station_train_code', 'train_date', 'from_station_no', 'to_station_no', 'seat_type', 'seat_name', 'price', 'fetched_at', 'raw_id'],
        "raw_payloads": ['id', 'api_type', 'params', 'source', 'fetched_at', 'payload', 'http_status', 'response_headers', 'error'],
        "station_screen_coverage": ['station_telecode', 'service_date', 'status', 'fetched_at', 'raw_id'],
        "transfer_groups": ['id', 'name', 'default_extra_min', 'note', 'enabled_by_default', 'connect_mode', 'hub_telecode', 'created_at'],
        "transfer_group_members": ['group_id', 'telecode'],
        "transfer_pair_overrides": ['id', 'a_telecode', 'b_telecode', 'mode', 'custom_extra_min', 'note', 'created_at', 'updated_at'],
        "settings": ['key', 'value'],
    }

    def _final_cols(self) -> dict:
        db.init_db()
        return {t: {r["name"] for r in db.rows(f"PRAGMA table_info({t})")}
                for t in self.LEGACY_V1_COLS}

    def test_legacy_column_sets_are_subset_of_final(self):
        final = self._final_cols()
        for ver, legacy in (("v1", self.LEGACY_V1_COLS), ("v2", self.LEGACY_V2_COLS)):
            for t, cols in legacy.items():
                missing = set(cols) - final[t]
                self.assertFalse(
                    missing,
                    f"{ver} 的 {t} 列 {sorted(missing)} 在当前终版中消失了——"
                    "主表列只允许增加，不允许改名或删除（改名=丢旧列，旧数据读不出来）")

    def test_v2_database_gains_alias_table_without_data_loss(self):
        db.init_db()
        with db._write_lock, db.tx() as conn:
            conn.execute(
                """INSERT INTO tickets(train_no,station_train_code,train_date,from_telecode,
                       to_telecode,from_station_no,to_station_no,start_time,arrive_time,seats)
                   VALUES('T1','G1','2026-11-21','A1','C1','01','05','08:00','12:00','{"ze":"1"}')""")
            conn.execute("DROP TABLE train_code_aliases")
            conn.execute("PRAGMA user_version=2")
        db.init_db()
        self.assertEqual(db.rows("PRAGMA user_version")[0]["user_version"], db.SCHEMA_VERSION)
        self.assertEqual(len(db.rows("SELECT * FROM train_code_aliases")), 0, "新表空启动")
        tk = db.rows("SELECT train_no, seats FROM tickets")
        self.assertEqual(tk, [{"train_no": "T1", "seats": '{"ze":"1"}'}], "v2 库升级不丢数据")

    def test_newer_database_file_is_refused(self):
        with db._write_lock, db.tx() as conn:
            conn.execute("PRAGMA user_version=99")
        with self.assertRaises(RuntimeError):
            db.init_db()

    def test_foreign_extra_table_survives_migration(self):
        db.init_db()
        with db._write_lock, db.tx() as conn:
            conn.execute("CREATE TABLE user_notes(note TEXT)")
            conn.execute("INSERT INTO user_notes VALUES('用户自己的数据')")
            conn.execute("DROP TABLE train_code_aliases")
            conn.execute("PRAGMA user_version=0")
        db.init_db()
        self.assertEqual([r["note"] for r in db.rows("SELECT * FROM user_notes")],
                         ["用户自己的数据"], "未知来源的第三方表在迁移中必须原样保留")


class TestTenthRoundAuditFixes(TempDBTestCase):
    """第十轮审查修复的回归钉子：爬虫/地理/事务/设施/解析。"""

    def test_json_non_dict_payload_raises_crawl_error(self):
        """12306 返回 JSON 但顶层不是对象时，必须抛 CrawlError 而非让调用方 AttributeError。"""
        class FakeResp:
            status_code = 200
            text = "ok"
            headers = {}

            def json(self):
                return ["unexpected", "list"]

        c = crawler.Crawler()
        with mock.patch.object(c, "_request", return_value=FakeResp()):
            with self.assertRaises(crawler.CrawlError) as ctx:
                c._json("GET", "https://example.invalid/x")
        self.assertIn("顶层不是对象", str(ctx.exception))

    def test_overpass_remark_is_treated_as_failure(self):
        """Overpass 超时返回 200 + remark 时必须抛错，否则该切片被永久标记完成、站点静默丢失。"""
        from app import geo

        body = json.dumps({"version": 0.6, "osm3s": {"timestamp_osm_base": "x"},
                           "remark": "runtime error: Query timed out"}).encode()
        g = geo.GeoCoordCrawler(http_fn=lambda *a, **k: body)
        with self.assertRaises(RuntimeError) as ctx:
            g._query_overpass_tile((30.0, 110.0, 31.0, 111.0))
        self.assertIn("remark", str(ctx.exception))

    def test_overpass_missing_elements_key_is_failure(self):
        """响应里没有 elements 键同样必须报错，不能当空结果。"""
        from app import geo

        body = json.dumps({"version": 0.6, "osm3s": {}}).encode()
        g = geo.GeoCoordCrawler(http_fn=lambda *a, **k: body)
        with self.assertRaises(RuntimeError) as ctx:
            g._query_overpass_tile((30.0, 110.0, 31.0, 111.0))
        self.assertIn("elements", str(ctx.exception))

    def test_overpass_empty_elements_is_ok(self):
        """elements 明确为空列表是合法结果（该切片确实没站），不能误报。"""
        from app import geo

        body = json.dumps({"version": 0.6, "osm3s": {}, "elements": []}).encode()
        g = geo.GeoCoordCrawler(http_fn=lambda *a, **k: body)
        els, nbytes = g._query_overpass_tile((30.0, 110.0, 31.0, 111.0))
        self.assertEqual(els, [])
        self.assertEqual(nbytes, len(body))

    def test_tx_rolls_back_ddl_on_keyboard_interrupt(self):
        """Ctrl-C 打断建表也必须回滚：DDL 默认自动提交，不显式 BEGIN 就留在库里。"""
        with self.assertRaises(KeyboardInterrupt):
            with db.tx() as conn:
                conn.execute("CREATE TABLE kb_probe(v INTEGER)")
                raise KeyboardInterrupt
        self.assertEqual(db.rows("SELECT name FROM sqlite_master WHERE name='kb_probe'"), [],
                         "中断后建表必须被回滚")
        self.assertEqual(db.rows("SELECT 1 AS ok")[0]["ok"], 1, "连接必须仍可用")

    def test_tx_rolls_back_dml_on_keyboard_interrupt(self):
        with db._write_lock, db.tx() as conn:
            conn.execute("CREATE TABLE kb_dml(v INTEGER)")
        with self.assertRaises(KeyboardInterrupt):
            with db.tx() as conn:
                conn.execute("INSERT INTO kb_dml VALUES(1)")
                raise KeyboardInterrupt
        self.assertEqual(db.rows("SELECT COUNT(*) c FROM kb_dml")[0]["c"], 0)

    def test_tx_nested_does_not_double_begin(self):
        """嵌套 tx() 不能重复 BEGIN 报 cannot start a transaction within a transaction。"""
        with db.tx() as outer:
            outer.execute("CREATE TABLE kb_nested(v INTEGER)")
            with db.tx() as inner:
                inner.execute("INSERT INTO kb_nested VALUES(7)")
        self.assertEqual(db.rows("SELECT v FROM kb_nested")[0]["v"], 7)

    def test_official_sync_never_overwrites_manual_facility(self):
        """人工标注的换乘设施状态不得被官方批量同步覆盖。"""
        with db._write_lock, db.tx() as conn:
            conn.execute("INSERT INTO stations(name,telecode) VALUES('测试站','TST')")
        db.set_transfer_facility_manual("TST", "listed", note="人工核对过")
        db.update_transfer_facilities([{"telecode": "TST", "status": "not_listed"}],
                                      source="official")
        row = db.rows("SELECT transfer_facility_status,transfer_facility_source,"
                      "transfer_facility_note FROM stations WHERE telecode='TST'")[0]
        self.assertEqual(row["transfer_facility_status"], "listed")
        self.assertEqual(row["transfer_facility_source"], "manual")
        self.assertEqual(row["transfer_facility_note"], "人工核对过")

    def test_official_sync_still_updates_unmarked_station(self):
        """未人工标注的站，官方同步照常生效（保护不能误伤）。"""
        with db._write_lock, db.tx() as conn:
            conn.execute("INSERT INTO stations(name,telecode) VALUES('普通站','NRM')")
        db.update_transfer_facilities([{"telecode": "NRM", "status": "listed"}],
                                      source="official")
        row = db.rows("SELECT transfer_facility_status,transfer_facility_source "
                      "FROM stations WHERE telecode='NRM'")[0]
        self.assertEqual(row["transfer_facility_status"], "listed")
        self.assertEqual(row["transfer_facility_source"], "official")

    def test_parse_left_ticket_skips_empty_train_no(self):
        """train_no 为空必须跳过：它是 tickets 唯一键的一部分，空值会让不同车次互相覆盖。"""
        fields = [""] * 60
        fields[parsers.LT["train_no"]] = ""            # 空 train_no
        fields[parsers.LT["station_train_code"]] = "G1234"
        fields[parsers.LT["from_station_telecode"]] = "XMS"
        fields[parsers.LT["to_station_telecode"]] = "PTF"
        payload = {"data": {"result": ["|".join(fields)]}}
        self.assertEqual(parsers.parse_left_ticket(payload, {"date": "2026-12-10"}), [],
                         "空 train_no 的行必须被丢弃")

        fields[parsers.LT["train_no"]] = "240000G1234"  # 正常行
        ok = parsers.parse_left_ticket({"data": {"result": ["|".join(fields)]}},
                                       {"date": "2026-12-10"})
        self.assertEqual(len(ok), 1)
        self.assertEqual(ok[0]["train_no"], "240000G1234")

    def test_parse_left_ticket_skips_empty_station_train_code(self):
        fields = [""] * 60
        fields[parsers.LT["train_no"]] = "240000G1234"
        fields[parsers.LT["station_train_code"]] = ""   # 空车次号
        payload = {"data": {"result": ["|".join(fields)]}}
        self.assertEqual(parsers.parse_left_ticket(payload, {"date": "2026-12-10"}), [])

    def test_throttle_never_shorter_than_configured_interval(self):
        """负向抖动不得把实际间隔压到配置值以下（1 QPS 承诺）。"""
        c = crawler.Crawler()
        c._manual = 1.0
        c._interval = 1.0
        c._last = 0.0
        times = []
        for _ in range(8):
            c._throttle()
            times.append(time.monotonic())
        gaps = [b - a for a, b in zip(times, times[1:])]
        self.assertGreaterEqual(min(gaps), 0.98,
                                f"最短间隔 {min(gaps):.3f}s 短于配置 1.0s，限速被抖动突破")

    def test_import_with_explicit_fetched_at_does_not_override_newer(self):
        """导入旧快照时显式带真实抓取时间，不得盖掉库内更新的在线数据。"""
        payload = {"data": {"result": []}}
        fields = [""] * 60
        fields[parsers.LT["train_no"]] = "240000G1234"
        fields[parsers.LT["station_train_code"]] = "G1234"
        fields[parsers.LT["from_station_telecode"]] = "XMS"
        fields[parsers.LT["to_station_telecode"]] = "PTF"
        fields[parsers.LT["from_station_no"]] = "01"
        fields[parsers.LT["to_station_no"]] = "02"
        fields[parsers.LT["start_time"]] = "08:00"
        fields[parsers.LT["arrive_time"]] = "09:00"
        fields[parsers.LT["duration"]] = "01:00"
        line = "|".join(fields)
        text = json.dumps({"data": {"result": [line]}}, ensure_ascii=False)
        ctx = {"date": "2026-12-10", "train_no": "240000G1234"}

        # 先入库一条「较新」的在线数据
        importer.ingest(text, "left_ticket", ctx, "crawl",
                        fetched_at="2026-12-06T10:00:00")
        # 再导入一份「较旧」的历史样本
        importer.ingest(text, "left_ticket", ctx, "import",
                        fetched_at="2026-11-01T10:00:00")
        row = db.rows("SELECT fetched_at FROM tickets WHERE train_no='240000G1234'")[0]
        self.assertEqual(row["fetched_at"], "2026-12-06T10:00:00",
                         "旧快照不得覆盖更新的在线数据")

    def test_import_explicit_fetched_at_can_override_older(self):
        """显式带更新的时间时，导入应当覆盖库内更旧的记录。"""
        fields = [""] * 60
        fields[parsers.LT["train_no"]] = "240000G9999"
        fields[parsers.LT["station_train_code"]] = "G9999"
        fields[parsers.LT["from_station_telecode"]] = "XMS"
        fields[parsers.LT["to_station_telecode"]] = "PTF"
        fields[parsers.LT["from_station_no"]] = "01"
        fields[parsers.LT["to_station_no"]] = "02"
        fields[parsers.LT["start_time"]] = "08:00"
        fields[parsers.LT["arrive_time"]] = "09:00"
        fields[parsers.LT["duration"]] = "01:00"
        text = json.dumps({"data": {"result": ["|".join(fields)]}}, ensure_ascii=False)
        ctx = {"date": "2026-12-10", "train_no": "240000G9999"}
        importer.ingest(text, "left_ticket", ctx, "crawl", fetched_at="2026-11-01T10:00:00")
        importer.ingest(text, "left_ticket", ctx, "import", fetched_at="2026-12-06T10:00:00")
        row = db.rows("SELECT fetched_at FROM tickets WHERE train_no='240000G9999'")[0]
        self.assertEqual(row["fetched_at"], "2026-12-06T10:00:00")

    def test_import_fetched_at_validation_rejects_garbage(self):
        from app import main as main_mod
        with self.assertRaises(Exception) as ctx:
            main_mod._check_fetched_at("昨天")
        self.assertIn("ISO 8601", str(ctx.exception))
        self.assertIsNone(main_mod._check_fetched_at(None))
        self.assertIsNone(main_mod._check_fetched_at("  "))
        self.assertEqual(main_mod._check_fetched_at("2026-11-20T08:30:00"),
                         "2026-11-20T08:30:00")


if __name__ == "__main__":
    unittest.main()
