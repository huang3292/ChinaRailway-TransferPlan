#!/usr/bin/env python
"""全国/省市范围爬取兼容入口，实际逻辑统一复用 crawl_all_timetables.run_crawl。"""
import sys
from pathlib import Path

try:
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
except Exception:
    pass

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from crawl_all_timetables import default_tomorrow, main as crawl_main


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args and not args[0].startswith("-"):
        args.insert(0, "--date")
    if not any(a == "--date" or a == "-d" or a.startswith("--date=") for a in args):
        # WHY: 与 crawl_all_timetables 共用同一默认日期（明天）。两个入口默认日期不同会共用
        # DEFAULT_STATE，彼此的日期校验互相作废断点，导致每次全量重爬；且“今天”的大屏
        # 只含尚未发车的车次，本身就不完整。
        args[:0] = ["--date", default_tomorrow()]
    return crawl_main(args)


if __name__ == "__main__":
    raise SystemExit(main())
