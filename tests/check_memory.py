"""同一进程反复核对的内存与复用测试。

场景：先连续 3 次核对带半写尾批的日志对，再在同一进程里核对完整日志对，
全程用 /proc/self/status 的 VmHWM 记录峰值 RSS，并断言相对空闲基线的增量
不超过 32 MiB（Linux 单进程）。
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.reconstruct import analyze  # noqa: E402

LIMIT_MIB = 32


def rss_mib() -> tuple[float, float]:
    """返回 (当前 RSS, 峰值 RSS VmHWM)，单位 MiB。"""
    cur = peak = 0.0
    with open("/proc/self/status", encoding="ascii") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                cur = int(line.split()[1]) / 1024.0
            elif line.startswith("VmHWM:"):
                peak = int(line.split()[1]) / 1024.0
    return cur, peak


def run_pair(path_a: str, path_b: str, expect_torn: bool) -> dict:
    with analyze([("终端A", path_a), ("终端B", path_b)]) as a:
        for t in a.terminals:
            assert t.torn is expect_torn, (t.label, t.torn)
        counts = a.counts()
        return {
            "counts": counts,
            "torn_offsets": [t.torn_offset for t in a.terminals],
            "committed_batches": [t.committed_batches for t in a.terminals],
        }


def main() -> int:
    p = argparse.ArgumentParser(description="单进程内存与反复核对测试")
    p.add_argument("--torn-a", required=True)
    p.add_argument("--torn-b", required=True)
    p.add_argument("--complete-a", required=True)
    p.add_argument("--complete-b", required=True)
    p.add_argument("--limit-mib", type=float, default=LIMIT_MIB)
    args = p.parse_args()

    base_cur, base_peak = rss_mib()
    print(f"空闲基线: 当前 RSS={base_cur:.2f} MiB, VmHWM={base_peak:.2f} MiB")

    for i in range(1, 4):
        info = run_pair(args.torn_a, args.torn_b, expect_torn=True)
        cur, peak = rss_mib()
        print(f"第 {i} 次核对断尾日志: {info['counts']} "
              f"残批偏移={[hex(x) for x in info['torn_offsets']]} "
              f"RSS={cur:.2f} MiB VmHWM={peak:.2f} MiB")

    info = run_pair(args.complete_a, args.complete_b, expect_torn=False)
    cur, peak = rss_mib()
    print(f"第 4 次核对完整日志: {info['counts']} "
          f"完整提交={info['committed_batches']} "
          f"RSS={cur:.2f} MiB VmHWM={peak:.2f} MiB")

    delta_peak = peak - base_peak
    delta_cur = cur - base_cur
    print(f"峰值 RSS 增量(VmHWM): {delta_peak:.2f} MiB；"
          f"结束时 RSS 增量: {delta_cur:.2f} MiB；限额: {args.limit_mib} MiB")
    if delta_peak > args.limit_mib:
        print("FAIL: 峰值 RSS 增量超过限额")
        return 1
    print("PASS: 连续 3 次断尾核对后，同进程仍可核对完整日志，且内存达标")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
