"""解析 12306 各接口的原始返回，格式与官方 API 完全一致。"""
import json
import re
from functools import lru_cache
from datetime import date

# leftTicket 竖线分隔字段索引（2026-11 实测）
LT = {
    "train_no": 2, "station_train_code": 3,
    "start_station_telecode": 4, "end_station_telecode": 5,
    "from_station_telecode": 6, "to_station_telecode": 7,
    "start_time": 8, "arrive_time": 9, "duration": 10,
    "can_web_buy": 11, "start_train_date": 13,
    "from_station_no": 16, "to_station_no": 17,
    "seat_types": 35,
    "exchange_train_flag": 36,
    "dw_flag": 46,
    "train_flag": 57,
}
SEAT_FIELDS = {
    20: "yxyz", 21: "gr", 22: "qt", 23: "rw", 24: "rz", 25: "tz", 26: "wz",
    27: "yb", 28: "yw", 29: "yz", 30: "ze", 31: "zy", 32: "swz", 33: "srrb",
}
SEAT_NAMES = {
    "swz": "商务座", "tz": "特等座", "yxyz": "优选一等", "zy": "一等座", "ze": "二等座",
    "gr": "高级软卧", "rw": "软卧", "yw": "硬卧", "rz": "软座",
    "yz": "硬座", "wz": "无座", "srrb": "动卧", "qt": "其他", "yb": "预留",
    "dwo": "动卧", "fwo": "高级动卧", "ydw": "一等卧", "edw": "二等卧",
}
# queryTicketPrice / yp_info_new 返回键 -> 席别
PRICE_KEYS = {
    "A9": "swz", "9": "swz", "P": "tz", "M": "zy", "O": "ze",
    "A6": "gr", "6": "gr", "F": "fwo", "D": "dwo",
    "I": "ydw", "J": "edw",
    "A4": "rw", "4": "rw", "A3": "yw", "3": "yw",
    "A2": "rz", "2": "rz", "A1": "yz", "1": "yz", "WZ": "wz",
}


def norm_date(s: str | None) -> str | None:
    if not s:
        return None
    s = str(s).strip()
    if re.fullmatch(r"\d{8}", s):
        return f"{s[:4]}-{s[4:6]}-{s[6:]}"
    return s


# 2026-11-25 起普速车次调整：Z→Z, T→N, K/纯数字→V；未来 T/K 预留给高速动车组，需靠车底区分
_EMU_STYLE_RE = re.compile(r"^(?:CRH|CR\d|ZL\d)", re.I)
_FX_STYLE_RE = re.compile(r"^(?:CR\d|ZL200J)", re.I)
_SMART_STYLE_RE = re.compile(r"^CR\d{3}[A-Z]*-[A-Z]*(?:Z|S)$", re.I)
_PART_LETTER_RE = re.compile(r"^([A-Za-z]*)(\d+)$")
_TRAIN_DIGITS_RE = re.compile(r"\d+")


def is_emu_style(style: str | None) -> bool:
    """判定车底车型是否为动车组（CRH/CR/ZL），避免将未来动车 T/K 误当普速别名。"""
    if not style:
        return False
    first = str(style).strip().split("_")[0].strip()
    return bool(_EMU_STYLE_RE.match(first))


def extract_train_features(
    train_style: str | None = None,
    dw_flag: str | None = None,
    exchange_train_flag: str | None = None,
    train_flag: str | None = None,
) -> dict:
    """从 12306 官方标志位与车底型号统一解析 智能动车/复兴号 与 静/馨/动感号/铺/敬/兑 标签。

    口径依据 kyfw queryLeftTicket_end_js.js 与 bigScreen queryTrainByStation：
    - dw_flag (leftTicket[46]): p[0]=='5' 智能动车, p[1]=='1' 复兴号, p[2][:1] Q=静/R=馨,
      p[5]=='D' 动感号, p[6]!='z' 支持选铺(铺), p[7]!='z' 老年优惠(敬)
    - exchange_train_flag (leftTicket[36]): '1' 支持积分兑换(兑)
    - train_flag (bigScreen / leftTicket[57]): tf[0][:1] Q=静/R=馨, 'Z' in tf[1] 智能动车, tf[2]=='1' 复兴号
    - 车型字符串仅作兜底：CR4xx-Z/-AZ/-BZ/-S/-AS/-BS 判智能动车；CR*/ZL200J 判复兴号
    """
    disp = str(train_style).strip().split("_")[0].strip() if train_style else ""
    dw = [x.strip() for x in str(dw_flag or "").split("#")] if dw_flag else []
    tf = [x.strip() for x in str(train_flag or "").split("#")] if train_flag else []

    is_smart = bool(
        (len(dw) > 0 and dw[0] == "5")
        or (len(tf) > 1 and "Z" in tf[1].upper())
        or (disp and _SMART_STYLE_RE.match(disp))
    )
    is_fuxing = bool(
        is_smart
        or (len(dw) > 1 and dw[1] == "1")
        or (len(tf) > 2 and tf[2] == "1")
        or (disp and _FX_STYLE_RE.match(disp))
    )

    tags: list[str] = []

    def _add(tag: str):
        if tag not in tags:
            tags.append(tag)

    q_head = (dw[2][:1] if len(dw) > 2 and dw[2] else "") or (tf[0][:1] if len(tf) > 0 and tf[0] else "")
    if q_head == "Q":
        _add("静")
    elif q_head == "R":
        _add("馨")
    if len(dw) > 5 and dw[5] == "D":
        _add("动感号")
    if len(dw) > 6 and dw[6] not in ("", "z", "0"):
        _add("铺")
    if len(dw) > 7 and dw[7] not in ("", "z", "0"):
        _add("敬")
    if str(exchange_train_flag or "").strip() == "1":
        _add("兑")

    return {
        "style": disp,
        "is_smart": is_smart,
        "is_fuxing": is_fuxing,
        "tags": tags,
    }


def train_digits(code: str | None) -> str:
    """提取车次号中的首段数字（去掉字母头）。"""
    m = _TRAIN_DIGITS_RE.search((code or "").upper())
    return m.group(0) if m else ""


_TRAIN_NO_12_RE = re.compile(r"^[0-9A-Za-z]{2}0*([A-Z]?\d{1,5})[0-9A-Za-z]{2}$")


def train_no_root_code(train_no: str | None) -> str:
    """从 12 位 12306 train_no 中提取主车次码（如 270000V88400 → V884），用于折角车前后段同根匹配。"""
    s = (train_no or "").strip().upper()
    if len(s) != 12:
        return ""
    body = s[2:10].lstrip("0")
    if re.fullmatch(r"[A-Z]?\d{1,5}", body):
        return body
    m = _TRAIN_NO_12_RE.fullmatch(s)
    return m.group(1) if m else ""


def train_class_family(code: str | None, is_emu: bool = False) -> str:
    """车次大类分组：同组内允许按数字做新旧车次兼容匹配，不同大类互不串车。

    WHY: Z 保持 Z，T↔N 互转，K/纯数字↔V 互转；G/C/D/X/S/Y 与动车底下的 T/K 各自独立。
    """
    raw = (code or "").strip().upper()
    if not raw:
        return ""
    part = raw.split("/")[0].strip()
    m = _PART_LETTER_RE.match(part)
    if not m:
        p = part[:1]
        return p if p.isalpha() else ""
    pfx = m.group(1)
    if is_emu or pfx in ("G", "C", "D", "X", "S", "Y", "Z"):
        return pfx
    if pfx in ("T", "N"):
        return "TN"
    if pfx in ("K", "V", ""):
        return "KV"
    return pfx


def is_conv_code(code: str | None, is_emu: bool = False) -> bool:
    """是否为普速列车体系（Z/T/N/K/V/纯数字，且非动车组）。"""
    return train_class_family(code, is_emu=is_emu) in ("Z", "TN", "KV")


# ---------- 车次头改号兼容（2026 起） ----------
# WHY: 国铁正在重编车次号段。普速先改（K↔V、T↔N，见 _convert_part），动车组随后也要改，
# 而且**不是一一对应**——同一个物理车次在旧数据里写作 D1234，新数据里可能变成 T1234 或
# K1234（字母不再严格表示动车/普速）。因此字母只能用来圈定“候选”，是否真的是同一趟车
# 必须由数字段、发到时刻、始发终到站这些物理证据确认（见 transfer._resolve_live_ticket）。
_BRIDGE_PAIRS: tuple[tuple[str, str], ...] = (
    ("D", "TN"),   # 动车组 D ↔ 普速 T/N
    ("D", "KV"),   # 动车组 D ↔ 普速 K/纯数字
)


def bridge_family(code: str | None, is_emu: bool = False) -> str:
    """改号兼容用的车次大类：D / TN / KV / Z / 其余字母。

    与 train_class_family 的差别：这里**不看 is_emu**。改号后会出现“车底是动车、车次头却是
    T/K”的数据，若按 is_emu 直接取字母就会落到 "T" 这个独立大类里，桥接永远匹配不上。
    同理 G/C/X/S/Y 不做桥接（目前没有改号证据），仍保持各自独立。
    """
    raw = (code or "").strip().upper()
    if not raw:
        return ""
    part = raw.split("/")[0].strip()
    m = _PART_LETTER_RE.match(part)
    if not m:
        p = part[:1]
        return p if p.isalpha() else ""
    pfx = m.group(1)
    if pfx == "D":
        return "D"
    if pfx in ("T", "N"):
        return "TN"
    if pfx in ("K", "V", ""):
        return "KV"
    return pfx


def bridge_compatible(code_a: str | None, is_emu_a: bool,
                      code_b: str | None, is_emu_b: bool) -> bool:
    """两个车次头是否属于“可能因改号而互转”的同一候选族（不代表一定是同一趟车）。"""
    fa = bridge_family(code_a, is_emu=is_emu_a)
    fb = bridge_family(code_b, is_emu=is_emu_b)
    if not fa or not fb:
        return False
    if fa == fb:
        return True
    return (fa, fb) in _BRIDGE_PAIRS or (fb, fa) in _BRIDGE_PAIRS


def bridge_families(code: str | None, is_emu: bool = False) -> frozenset[str]:
    """该车次可桥接的候选族集合（含自身）。"""
    fam = bridge_family(code, is_emu=is_emu)
    if not fam:
        return frozenset()
    out = {fam}
    for a, b in _BRIDGE_PAIRS:
        if fam == a:
            out.add(b)
        elif fam == b:
            out.add(a)
    return frozenset(out)


def bridge_group(code: str | None, is_emu: bool = False) -> str:
    """桥接族的统一分组 id：D / TN / KV 同属一个改号通道，其余仍按字母独立。

    用于“同区间 + 同族”索引 key：D1234 与 T1234 必须落进同一个桶才能对上，
    但桶里可能有多趟车，最终仍需靠时刻证据筛选（见 transfer._tt_matches_screen）。
    """
    fam = bridge_family(code, is_emu=is_emu)
    return "D-TN-KV" if fam in ("D", "TN", "KV") else fam


@lru_cache(maxsize=16384)
def code_bridge_variants(code: str | None) -> frozenset[str]:
    """车次号在改号候选族内的全部写法（D1234 → D/T/N/K/V + 1234）。

    仅用于“是否同一趟车/同一车次”的判重与关联，**不得**用于用户的车次头筛选：
    否则筛选 D 会带出 T/K 车次，用户无法只保留动车组。
    """
    raw = (code or "").strip().upper()
    if not raw:
        return frozenset()
    out: set[str] = set()
    for part in raw.split("/"):
        p = part.strip()
        if not p:
            continue
        out.add(p)
        m = _PART_LETTER_RE.match(p)
        if not m:
            continue
        pfx, num = m.group(1), m.group(2)
        fam = bridge_family(p)
        if fam == "D":
            out.update({"T" + num, "N" + num, "K" + num, "V" + num})
        elif fam == "TN":
            out.update({"D" + num, ("N" if pfx == "T" else "T") + num})
        elif fam == "KV":
            out.update({"D" + num, ("V" if pfx == "K" else "K") + num})
    return frozenset(out)


def _convert_part(part: str, mode: str, is_emu: bool = False) -> str:
    m = _PART_LETTER_RE.match(part)
    if not m or is_emu:
        return part
    pfx, num = m.group(1), m.group(2)
    if mode == "znv":
        if pfx == "T":
            return "N" + num
        if pfx == "K" or pfx == "":
            return "V" + num
        return part
    if mode == "ztk":
        if pfx == "N":
            return "T" + num
        if pfx == "V":
            return "K" + num
        return part
    return part


def convert_train_code(code: str | None, mode: str = "raw", is_emu: bool = False) -> str:
    """将车次号在 raw / znv(新版 ZNV) / ztk(旧版 ZTK) 间转换，保留复合斜杠车次。"""
    s = (code or "").strip()
    if not s or mode not in ("znv", "ztk") or is_emu:
        return s
    parts = [p.strip() for p in s.upper().split("/") if p.strip()]
    if not parts:
        return s
    return "/".join(_convert_part(p, mode, is_emu=is_emu) for p in parts)


@lru_cache(maxsize=16384)
def train_code_variants(code: str | None, is_emu: bool = False) -> frozenset[str]:
    """返回车次在原值、新版(ZNV)与旧版(ZTK)口径下的全部大写分段集合。"""
    raw = (code or "").strip().upper()
    if not raw:
        return frozenset()
    out = set()
    for part in raw.split("/"):
        p = part.strip()
        if not p:
            continue
        out.add(p)
        if not is_emu:
            out.add(_convert_part(p, "znv", False))
            out.add(_convert_part(p, "ztk", False))
    return frozenset(out)


def parse_stations(text: str) -> list[dict]:
    m = re.search(r"station_names\s*=\s*'(.*)'", text, re.S)
    if not m:
        raise ValueError("不是有效的 station_name.js 内容")
    out = []
    for item in m.group(1).split("@"):
        if not item.strip():
            continue
        p = item.split("|")
        if len(p) < 5:
            continue
        out.append({
            "telecode": p[2], "name": p[1], "pinyin": p[3], "short": p[4],
            "city": p[7] if len(p) > 7 else None,
        })
    return out


def parse_left_ticket(payload: dict, ctx: dict | None = None) -> list[dict]:
    ctx = ctx or {}
    data = payload.get("data") or {}
    result = data.get("result") or []
    out = []
    for line in result:
        if isinstance(line, dict):  # 部分接口变体 result 内嵌 {"queryLeftNewDTO": ...}
            line = line.get("queryLeftNewDTO", "")
        f = line.split("|")
        if len(f) < 34:
            continue
        # WHY: train_no 是 tickets 表唯一键的一部分。字段布局变更导致 f[2] 变空串时，
        # 空 train_no 会让同一区间不同车次的记录互相 ON CONFLICT DO UPDATE 覆盖，
        # 票务数据被静默串改。同文件的 parse_left_ticket_prices 已有同类非空校验。
        if not f[LT["train_no"]].strip() or not f[LT["station_train_code"]].strip():
            continue
        seats = {code: f[i] for i, code in SEAT_FIELDS.items() if f[i] != ""}
        out.append({
            "train_no": f[LT["train_no"]],
            "station_train_code": f[LT["station_train_code"]],
            # 乘车日期以查询日期为准；start_train_date 是始发站发车日，长途车会早一两天
            "train_date": norm_date(ctx.get("date") or f[LT["start_train_date"]]),
            "from_telecode": f[LT["from_station_telecode"]],
            "to_telecode": f[LT["to_station_telecode"]],
            "from_station_no": f[LT["from_station_no"]],
            "to_station_no": f[LT["to_station_no"]],
            "start_time": f[LT["start_time"]],
            "arrive_time": f[LT["arrive_time"]],
            "duration": f[LT["duration"]],
            "can_web_buy": f[LT["can_web_buy"]],
            "seat_types": f[LT["seat_types"]] if len(f) > LT["seat_types"] else "",
            "exchange_train_flag": f[LT["exchange_train_flag"]] if len(f) > LT["exchange_train_flag"] else "",
            "dw_flag": f[LT["dw_flag"]] if len(f) > LT["dw_flag"] else "",
            "train_flag": f[LT["train_flag"]] if len(f) > LT["train_flag"] else "",
            "seats": seats,
        })
    return out


def parse_left_ticket_prices(payload: dict, ctx: dict | None = None) -> list[dict]:
    """从 leftTicket 字段[39]（yp_info_new，每10字符=席别1+角价5+余票4）提取实时票价。"""
    ctx = ctx or {}
    data = payload.get("data") or {}
    result = data.get("result") or []
    out = []
    for line in result:
        if isinstance(line, dict):
            line = line.get("queryLeftNewDTO", "")
        f = line.split("|")
        if len(f) <= 39 or not f[39]:
            continue
        yp = f[39].strip()
        if len(yp) < 10 or len(yp) % 10 != 0:
            continue
        train_no = f[LT["train_no"]]
        code = f[LT["station_train_code"]]
        train_date = norm_date(ctx.get("date") or f[LT["start_train_date"]])
        fno, tno = f[LT["from_station_no"]], f[LT["to_station_no"]]
        if not (train_no and train_date and fno and tno):
            continue
        dedup = {}
        for i in range(0, len(yp), 10):
            chunk = yp[i:i + 10]
            key, price_s, cnt_s = chunk[0], chunk[1:6], chunk[6:10]
            if not (price_s.isdigit() and cnt_s.isdigit()):
                continue
            price = int(price_s) / 10.0
            if price <= 0:
                continue
            if int(cnt_s) >= 3000:
                seat = "wz"
            elif key == "D" and not (code or "").upper().startswith("D"):
                seat = "yxyz"
            else:
                seat = PRICE_KEYS.get(key)
            if not seat:
                continue
            dedup[seat] = {
                "train_no": train_no, "station_train_code": code,
                "train_date": train_date, "from_station_no": fno, "to_station_no": tno,
                "seat_type": seat, "seat_name": SEAT_NAMES.get(seat, key), "price": price,
            }
        out.extend(dedup.values())
    return out


def _price_value(v) -> float | None:
    if v is None:
        return None
    s = str(v).replace("¥", "").replace("元", "").strip()
    if not s or s in ("--", "无"):
        return None
    try:
        x = float(s)
    except ValueError:
        return None
    # 纯整数（如 "17440"）单位为角；带小数点的为元
    if re.fullmatch(r"\d+", s):
        return x / 10
    return x


def parse_price(payload: dict, ctx: dict) -> list[dict]:
    data = payload.get("data") or {}
    train_no = data.get("train_no") or ctx.get("train_no")
    if not train_no:
        raise ValueError("票价数据缺少 train_no，请在导入时补充车次编号")
    code = data.get("station_train_code") or ctx.get("station_train_code") or ""
    out = []
    for k, v in data.items():
        if k not in PRICE_KEYS or isinstance(v, (list, dict)):
            continue
        price = _price_value(v)
        if price is None:
            continue
        seat = "yxyz" if (k == "D" and code and not str(code).upper().startswith("D")) else PRICE_KEYS[k]
        out.append({
            "train_no": train_no,
            "station_train_code": code or None,
            "train_date": norm_date(data.get("train_date") or ctx.get("date")),
            "from_station_no": data.get("from_station_no") or ctx.get("from_station_no"),
            "to_station_no": data.get("to_station_no") or ctx.get("to_station_no"),
            "seat_type": seat, "seat_name": SEAT_NAMES.get(seat, k), "price": price,
        })
    # 同一席别可能同时出现 "A9" 与 "9"，去重
    dedup = {}
    for r in out:
        dedup[r["seat_type"]] = r
    return list(dedup.values())


def _find_stop_list(payload: dict) -> list[dict]:
    data = payload.get("data")
    candidates = []
    if isinstance(data, list):
        candidates.append(data)
    elif isinstance(data, dict):
        for key in ("data", "stop_stations", "stations", "result"):
            if isinstance(data.get(key), list):
                candidates.append(data[key])
    for lst in candidates:
        if lst and isinstance(lst[0], dict) and "station_name" in lst[0] \
                and ("arrive_time" in lst[0] or "start_time" in lst[0]):
            return lst
    # WHY: 原响应里的 messages 才是区分“当日确实无停站”和“解析失败”的唯一线索；
    # 丢掉它会让真正空结果永远计入 failed 并反复重试。文案保持短小，便于权威空判定。
    hint = str(payload.get("errorMsg") or payload.get("messages") or "").strip()[:40]
    raise ValueError(f"未能在返回中找到停站列表：{hint}" if hint else
                     "未能在返回中找到停站列表（期望 data.data 数组）")


def parse_train_stops(payload: dict, ctx: dict, name2code: dict) -> list[dict]:
    stops = _find_stop_list(payload)
    first = stops[0]
    train_no = ctx.get("train_no") or payload.get("train_no")
    if not train_no:
        raise ValueError("时刻表数据缺少 train_no，请在导入时补充车次编号")
    code = ctx.get("station_train_code") or first.get("station_train_code")
    date = norm_date(ctx.get("date"))
    out = []
    for s in stops:
        try:
            no = int(s.get("station_no"))
        except (TypeError, ValueError):
            continue
        name = s.get("station_name", "")
        out.append({
            "train_no": train_no, "station_train_code": code, "train_date": date,
            "station_no": no, "station_name": name,
            "telecode": s.get("station_telecode") or name2code.get(name),
            "arrive_time": s.get("arrive_time"), "start_time": s.get("start_time"),
            "stopover_time": s.get("stopover_time"),
            "enabled": 1 if s.get("isEnabled", True) in (True, "true", "Y", "1") else 0,
        })
    return out


# 车站大屏“空结果”必须是权威判定：它会删除该站当日全部车次并把经停车次标记为停运，
# 因此临时性失败（限流、维护、超时）即使文案里带“暂无/无数据”也绝不能当成权威空结果。
_SCREEN_NO_DATA_MARKERS = ("无数据", "暂无", "没有车次", "未查询到", "不存在")
_SCREEN_TRANSIENT_MARKERS = (
    "繁忙", "稍后", "稍候", "重试", "超时", "网络", "失败", "异常", "验证",
    "排队", "人数过多", "系统", "维护", "限制", "频繁", "错误", "非法", "参数",
)


def is_authoritative_empty_message(msg) -> bool:
    """错误文案能否被视为权威“确实没有数据”。

    WHY: 各处（大屏、时刻表）都靠文案判断“这趟车/这个站当天没有数据”，
    若只匹配“暂无/无数据”，限流与维护响应（“系统繁忙，请稍后重试：暂无数据”）
    会被当成权威空结果，导致该站/该车次被永久标记为已完成而不再重试。
    """
    text = str(msg or "").strip()
    if not text or len(text) > 60:
        return False
    if any(k in text for k in _SCREEN_TRANSIENT_MARKERS):
        return False
    return any(k in text for k in _SCREEN_NO_DATA_MARKERS)


def station_screen_empty_is_authoritative(payload: dict) -> bool:
    """判断非数组响应的车站大屏是否为权威“该站该日无车”。

    WHY: 只有明确的“无数据”提示、且不含任何临时性失败特征时才允许清库；
    其余情况一律按抓取失败处理（保留旧数据、留档原响应、可重试）。
    """
    if not isinstance(payload, dict):
        return False
    return is_authoritative_empty_message(payload.get("errorMsg") or payload.get("messages"))


def parse_station_screen(payload: dict, ctx: dict) -> list[dict]:
    data = payload.get("data")
    if not isinstance(data, list):
        if station_screen_empty_is_authoritative(payload):
            return []
        msg = str(payload.get("errorMsg") or payload.get("messages") or "")
        raise ValueError(f"车站大屏返回应为 data 数组（非权威空结果）：{msg[:120]}")
    out = []
    skipped = 0
    for t in data:
        if not isinstance(t, dict) or "station_train_code" not in t:
            skipped += 1
            continue
        out.append({
            "station_telecode": t.get("station_telecode") or ctx.get("station"),
            "station_name": t.get("station_name"),
            "query_date": norm_date(ctx.get("date")),
            "station_train_code": t["station_train_code"],
            "train_no": t.get("train_no"),
            # WHY: station_train_date 是唯一键的一部分，留 NULL 会让 UNIQUE 失效（SQLite 认为
            # NULL 互不相等）并让“最后抓取为准”的 DELETE 匹配不到，导致重复行无限累积；
            # 缺字段时退到始发日，再退到查询日，保证一定写入可比较的日期。
            "station_train_date": (norm_date(t.get("station_train_date"))
                                   or norm_date(t.get("start_train_date"))
                                   or norm_date(ctx.get("date")) or ""),
            "start_train_date": norm_date(t.get("start_train_date")),
            "station_no": int(t["station_no"]) if str(t.get("station_no", "")).isdigit() else None,
            "arrive_time": t.get("arrive_time"), "start_time": t.get("start_time"),
            "stopover_time": t.get("stopover_time"),
            "arrive_day_diff": int(t["arrive_day_diff"]) if str(t.get("arrive_day_diff", "")).isdigit() else None,
            "start_day_diff": int(t["start_day_diff"]) if str(t.get("start_day_diff", "")).isdigit() else None,
            "start_station_name": t.get("start_station_name"),
            "start_station_telecode": t.get("start_station_telecode"),
            "end_station_name": t.get("end_station_name"),
            "end_station_telecode": t.get("end_station_telecode"),
            "train_class_name": t.get("train_class_name"),
            "seat_types": t.get("seat_types"),
            "running_fig": t.get("running_fig"),
            "train_style": t.get("train_style"),
            "jiaolu_train_style": t.get("jiaolu_train_style"),
            "train_flag": t.get("train_flag"),
            "start_start_time": t.get("start_start_time"),
            "end_arrive_time": t.get("end_arrive_time"),
            "running_time": t.get("running_time"),
            "distance": int(t["distance"]) if str(t.get("distance", "")).isdigit() else None,
        })
    if data and not out:
        # WHY: 有数据但一条都解析不出来，几乎只能是接口字段结构变化；此时必须按失败处理。
        # 若照常返回空列表，importer 会把“该站当日全部车次”删掉并标记为空站，
        # 相当于用一次解析失败把整站数据清空（旧数据无法恢复）。
        raise ValueError(
            f"车站大屏返回 {len(data)} 条但均缺少 station_train_code，疑似字段结构变化；"
            "本次按失败处理以保留已有数据"
        )
    if data and skipped / len(data) >= 0.5:
        # 过半行解析不出核心字段：同样按结构变化处理，避免用残缺快照整体替换已有数据
        raise ValueError(
            f"车站大屏返回 {len(data)} 条中有 {skipped} 条缺少 station_train_code（超过一半），"
            "疑似字段结构变化；本次按失败处理以保留已有数据"
        )
    return out


def running_fig_allows(fig: str | None, query_date: str) -> bool | None:
    """按始发日解析 running_fig：起始日#开行位掩码#周期天数#截止日。"""
    if not fig or not query_date:
        return None
    m = re.fullmatch(r"(\d{8})#(\d+)#(\d+)#(\d{8})", str(fig).strip())
    if not m:
        return None
    try:
        start = date(int(m.group(1)[:4]), int(m.group(1)[4:6]), int(m.group(1)[6:]))
        end = date(int(m.group(4)[:4]), int(m.group(4)[4:6]), int(m.group(4)[6:]))
        qd = date.fromisoformat(str(query_date)[:10])
    except ValueError:
        return None
    mask, step = int(m.group(2)), int(m.group(3))
    if mask <= 0 or step <= 0 or step > 3660:
        return None
    if not start <= qd <= end:
        return False
    # 第二段是周期内开行位掩码，第三段是周期天数；长途车必须按始发日而非中间站查询日判断。
    return bool((mask >> ((qd - start).days % step)) & 1)


def detect_type(text: str) -> str:
    t = text.strip()
    if t.startswith("var station_names"):
        return "stations"
    try:
        payload = json.loads(t)
    except json.JSONDecodeError:
        raise ValueError("无法识别：既不是 station_name.js 也不是合法 JSON")
    data = payload.get("data") if isinstance(payload, dict) else None
    if isinstance(data, dict) and isinstance(data.get("result"), list) \
            and data["result"] and isinstance(data["result"][0], str) and "|" in data["result"][0]:
        return "left_ticket"
    if isinstance(data, dict) and "train_no" in data \
            and any(k in data for k in PRICE_KEYS):
        return "price"
    if isinstance(data, list) and data and isinstance(data[0], dict):
        if "station_train_date" in data[0] or "bureau_code" in data[0]:
            return "station_screen"
    try:
        _find_stop_list(payload)
        return "train_stops"
    except ValueError:
        pass
    raise ValueError("无法自动识别数据类型，请手动指定 api_type")
