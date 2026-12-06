"""车次改号映射维护脚本：从库内大屏/时刻表数据里学习新旧车次号的对应关系。

用法：
    python learn_train_aliases.py            # 只预览（默认 dry-run）
    python learn_train_aliases.py --apply    # 写入 train_code_aliases
    python learn_train_aliases.py --apply --limit 5000
    python learn_train_aliases.py --json     # 机器可读输出

背景：国铁重编车次号后，同一物理车次会以两套身份留在库里（旧批次时刻表/票价 vs 新批次
大屏/余票）。数字段不一定对应、字母头也可能从 D 变成 T/K。本脚本用“同站 + 同到发时刻 +
同始发终到站 + 双向唯一”找出候选，只有确认过的 1:1 映射才会被搜索时自动套用。
"""
from __future__ import annotations

import argparse
import json
import sys

from app import db, train_alias


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="学习 12306 车次改号映射")
    p.add_argument("--apply", action="store_true", help="写入数据库（默认只预览）")
    p.add_argument("--limit", type=int, default=2000, help="最多扫描的候选行数，默认 2000")
    p.add_argument("--json", action="store_true", help="输出 JSON")
    args = p.parse_args(argv)

    # WHY: 旧库/空库可能还没建 train_code_aliases 表；先跑迁移，避免裸 OperationalError
    db.init_db()
    res = train_alias.learn(dry_run=not args.apply, limit=args.limit)
    if args.json:
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    print(f"扫描候选 {res['scanned']} 条 | 通过物理校验 {res['matched']} 条 | "
          f"有歧义跳过 {res['ambiguous']} 条 | 1:1 可用 {res['proposal_count']} 条")
    for it in res["proposals"]:
        print(f"  {it['old_code']:<10} ({it['old_train_no']})  ->  "
              f"{it['new_code']:<10} ({it['new_train_no']})  证据 x{it['hits']}")
    if not args.apply:
        print("\n仅预览。确认无误后加 --apply 写入。")
    else:
        print(f"\n已写入 {res['saved']} 条（source=auto）。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
