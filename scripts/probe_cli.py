#!/usr/bin/env python3
"""命令行核对：不启动网页，直接对一对 WAL 做复原与撞号比对。"""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.reconstruct import analyze  # noqa: E402
from app.wal import WALFormatError  # noqa: E402
from app.reconstruct import ReconstructError  # noqa: E402


def main() -> int:
    p = argparse.ArgumentParser(description="命令行核对两台终端的 WAL 日志")
    p.add_argument("--label-a", default="终端A")
    p.add_argument("--label-b", default="终端B")
    p.add_argument("wal_a")
    p.add_argument("wal_b")
    args = p.parse_args()

    try:
        with analyze([(args.label_a, args.wal_a),
                      (args.label_b, args.wal_b)]) as a:
            for t in a.terminals:
                tail = (f"残批起始偏移 0x{t.torn_offset:x} ({t.torn_offset})"
                        if t.torn else "完整")
                print(f"[{t.label}] 文件 {t.file_size} B，完整提交 {t.committed_batches} 个，"
                      f"复原报告 {t.applied_issues} 份，尾部：{tail}")
            print("汇总:", a.counts())
            print("\n同号异内容报告：")
            for rid in a.conflict_rids():
                print(f"  {rid}")
                for r in a.rows_for_rid(rid):
                    print(f"    - {r['terminal']} 样品{r['sid']} "
                          f"{r['client']} 读数{r['resistance']:.2f} MΩ")
    except (WALFormatError, ReconstructError) as exc:
        print(f"核对失败: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
