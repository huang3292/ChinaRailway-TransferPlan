"""省市与五档选站范围解析，供 CLI 和网页爬取任务共用。"""
import hashlib
import json
import re

from . import china_geo, db

SCOPES = ("nationwide", "province", "city", "custom")
STATION_MODES = ("single", "name", "string", "mixed", "all")


def normalize_scope(scope: str | None) -> str:
    value = (scope or "nationwide").strip().lower()
    return value if value in SCOPES else "nationwide"


def normalize_mode(mode: str | None) -> str:
    value = (mode or "all").strip().lower()
    return value if value in STATION_MODES else "all"


def normalize_province(province: str | None) -> str:
    return china_geo.normalize_province(province)


def normalize_city(city: str | None) -> str:
    return re.sub(r"\s+", "", str(city or "")).removesuffix("市")


def scope_fingerprint(*, scope: str, province: str = "", city: str = "",
                      station_mode: str = "all", query: str = "",
                      telecodes: list[str] | None = None) -> str:
    scope = normalize_scope(scope)
    province = normalize_province(province)
    city = normalize_city(city)
    mode = normalize_mode(station_mode)
    if scope == "nationwide" and not province and not city and mode == "all" and not query and not telecodes:
        return "nationwide"
    payload = {
        "scope": scope,
        "province": province,
        "city": city,
        "station_mode": mode,
        "query": (query or "").strip(),
        "telecodes": sorted({str(x).strip().upper() for x in (telecodes or []) if str(x).strip()}),
    }
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def _all_stations() -> list[dict]:
    return db.rows("SELECT telecode,name,city,lat,lon FROM stations ORDER BY telecode")


def _station_province(st: dict) -> str:
    return china_geo.infer_station_province(st.get("name"), st.get("city"), st.get("lat"), st.get("lon"))


def _city_base(city: str) -> list[dict]:
    base = normalize_city(city)
    if not base:
        return []
    rows = db.city_all_stations(city)
    if rows:
        return rows
    return [r for r in _all_stations() if normalize_city(r.get("city")) == base]


def resolve_scope_stations(*, scope: str = "nationwide", province: str = "",
                           city: str = "", station_mode: str = "all",
                           query: str = "", telecodes: list[str] | None = None) -> list[dict]:
    scope = normalize_scope(scope)
    mode = normalize_mode(station_mode)
    province = normalize_province(province)
    city = normalize_city(city)
    query = (query or "").strip()
    explicit_codes = {str(x).strip().upper() for x in (telecodes or []) if str(x).strip()}

    if scope == "custom" and not explicit_codes and not query:
        return []
    if scope == "custom" and explicit_codes:
        by_code = {r["telecode"]: r for r in _all_stations()}
        return [by_code[tc] for tc in sorted(explicit_codes) if tc in by_code]

    all_rows = _all_stations()
    if scope == "nationwide":
        base = all_rows
    elif scope == "province":
        if not province:
            return []
        base = [r for r in all_rows if _station_province(r) == province]
        if city:
            city_codes = {r["telecode"] for r in _city_base(city)}
            base = [r for r in base if r["telecode"] in city_codes]
    elif scope == "city":
        if not city:
            return []
        base = _city_base(city)
        if province:
            base = [r for r in base if _station_province(r) == province]
    else:
        base = all_rows

    if mode == "all" and not query:
        return sorted(base, key=lambda r: r["telecode"])
    if not query:
        return []

    if mode == "mixed":
        candidates = db.resolve_stations(query, expand_city=False, city_mode="mixed")
    else:
        candidates = db.resolve_stations(query, expand_city=True, city_mode=mode)
    allowed = {r["telecode"] for r in base}
    out = [r for r in candidates if r["telecode"] in allowed]
    return sorted(out, key=lambda r: r["telecode"])


def scope_metadata(province: str = "") -> dict:
    rows = _all_stations()
    normalized = normalize_province(province)
    province_counts = {name: 0 for name in china_geo.ALL_PROVINCES}
    city_counts = {}
    for r in rows:
        name = _station_province(r)
        if name in province_counts:
            province_counts[name] += 1
        if normalized and name == normalized:
            city = normalize_city(r.get("city"))
            if city:
                city_counts[city] = city_counts.get(city, 0) + 1
    provinces = [{"name": name, "station_count": count} for name, count in province_counts.items()]
    cities = [{"name": name, "station_count": count}
              for name, count in sorted(city_counts.items(), key=lambda x: (-x[1], x[0]))]
    return {"provinces": provinces, "cities": cities}
