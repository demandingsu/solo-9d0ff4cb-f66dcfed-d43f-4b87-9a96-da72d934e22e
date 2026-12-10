#!/usr/bin/env python3
"""生成两台检定终端的自定义 WAL 日志（默认各 64 MiB）。

两台终端从同一份空台账开始，样品号、批次、记录位置完全对齐；payload 定
宽，因此两份日志逐字节等长。样品号取自一个有界的在档样品池，之后的更正
都复用既有样品号（真实台账里在档样品数量有限，日志再长也只是反复更正
同一批样品），使复原端需要持有的台账大小有界。

另外注入少量撞号报告：

* 约一半撞号是「同号同内容」：两侧同一批次对同样品签发同一报告号，内容
  （送检方 + 读数）完全一致；
* 另一半是「同号异内容」：B 端在签发前对样品做了不同的更正，两侧报告号
  相同但送检方/读数不同；签发之后两侧再对该样品写入新值，验证后续更正
  不会改变已经复原出的原报告。

默认模式下两份日志都在目标大小处截断，末尾保留一个没有提交标记的半写
尾批；``--complete`` 则生成完整日志（无残批），用于同进程反复核对测试。
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.wal import (  # noqa: E402
    build_record, pack_sample, pack_issue,
    TYPE_SAMPLE, TYPE_ISSUE, TYPE_COMMIT,
)

CLIENTS = ["华能计量所", "南方电科院", "东方电器厂", "中桥检测站", "恒力变压器公司"]


def _sample_payload(sid: int, client: str, resistance: float) -> bytes:
    return pack_sample(sid, client, resistance)


def _issue_payload(rid: str, sid: int) -> bytes:
    return pack_issue(rid, sid)


class WALWriter:
    FLUSH_AT = 4 << 20  # 4 MiB 批量落盘，避免每条记录一次系统调用

    def __init__(self, path: str):
        self.path = path
        self._f = open(path, "wb")
        self._buf = bytearray()
        self.size = 0
        self.seq = 0
        self.txn = 0

    def write(self, rtype: int, payload: bytes, txn: int) -> None:
        self._buf += build_record(rtype, payload, self.seq, txn)
        self.seq += 1
        self.size += len(payload) + 24
        if len(self._buf) >= self.FLUSH_AT:
            self.flush()

    def flush(self) -> None:
        if self._buf:
            self._f.write(self._buf)
            self._buf.clear()

    def close(self) -> None:
        self.flush()
        self._f.close()

    def truncate_to(self, size: int) -> None:
        self.flush()
        self._f.flush()
        os.fsync(self._f.fileno())
        os.truncate(self.path, size)
        self.size = size


def generate(out_dir: str, target: int, seed: int, n_collisions: int,
             complete: bool, pool: int = 2000) -> dict:
    os.makedirs(out_dir, exist_ok=True)
    path_a = os.path.join(out_dir, "terminal-A.jwal")
    path_b = os.path.join(out_dir, "terminal-B.jwal")
    wa, wb = WALWriter(path_a), WALWriter(path_b)

    rng_common = random.Random(seed)          # 两侧共享的结构决策
    rng_a = random.Random(seed + 101)         # A 的台账取值
    rng_b = random.Random(seed + 101)         # 同种子 => 基础台账与 A 一致
    rng_bx = random.Random(seed + 202)        # B 端异内容更正专用

    state_a: dict[int, tuple[str, float]] = {}
    state_b: dict[int, tuple[str, float]] = {}

    def uniform(rng: random.Random) -> float:
        # 比 rng.uniform 少一次 getrandbits 路径开销
        return round(0.5 + rng.random() * 9998.5, 2)

    def emit_sample(writer: WALWriter, sid: int, client: str, res: float) -> None:
        writer.write(TYPE_SAMPLE, _sample_payload(sid, client, res), writer.txn)

    def emit_issue(writer: WALWriter, rid: str, sid: int) -> None:
        writer.write(TYPE_ISSUE, _issue_payload(rid, sid), writer.txn)

    def emit_commit(writer: WALWriter) -> None:
        writer.write(TYPE_COMMIT, b"", writer.txn)

    # 固定样品池：在档样品号有界，之后的更正全部复用既有样品号
    pool_size = max(n_collisions + 4, pool)
    pool_sids = list(range(1, pool_size + 1))
    for sid in pool_sids:
        state_a[sid] = (rng_a.choice(CLIENTS), uniform(rng_a))
        state_b[sid] = (rng_b.choice(CLIENTS), uniform(rng_b))

    # 撞号计划：报告号 / 样品号 / 是否异内容（用池内前 n_collisions 个样品）
    collisions = []
    for i in range(n_collisions):
        rid = f"R{9000000000 + i:010d}"
        collisions.append({
            "rid": rid,
            "sid": pool_sids[i],
            "different": (i % 2 == 1),
            "corrected_after_issue": False,
        })

    # 初始提交：把样品池（及其初始台账）写入两侧日志，保证后续签发引用合法
    wa.txn = wb.txn = 1
    for sid in pool_sids:
        emit_sample(wa, sid, state_a[sid][0], state_a[sid][1])
        emit_sample(wb, sid, state_b[sid][0], state_b[sid][1])
    emit_commit(wa)
    emit_commit(wb)
    assert wa.size == wb.size

    base_size = wa.size   # 最后一个完整提交结束时的偏移（残批起点）
    next_collision = 0
    plan_after: list[int] = []  # 已签发、等待后续更正的异内容样品

    def shared_update() -> None:
        """一条普通样品记录：复用池内样品号，两侧各自独立取新读数。"""
        sid = rng_common.choice(pool_sids)
        client_a = state_a[sid][0]
        client_b = state_b[sid][0]
        res_a = uniform(rng_a)
        res_b = uniform(rng_b)
        emit_sample(wa, sid, client_a, res_a)
        emit_sample(wb, sid, client_b, res_b)
        state_a[sid] = (client_a, res_a)
        state_b[sid] = (client_b, res_b)

    # 两侧循环必须保持相同的批次/记录数量（payload 定宽 => 字节对齐）
    while wa.size < target:
        wa.txn += 1
        wb.txn = wa.txn
        batch_records = rng_common.randint(1, 6)

        # 签发后的后续更正：两侧都改，但改成不同值，已复原的原报告不变
        if plan_after and rng_common.random() < 0.4:
            sid = plan_after.pop(0)
            client_a, client_b = state_a[sid][0], state_b[sid][0]
            res_a = round(rng_a.uniform(0.5, 9999.0), 2)
            res_b = round(rng_bx.uniform(0.5, 9999.0), 2)
            emit_sample(wa, sid, client_a, res_a)
            emit_sample(wb, sid, client_b, res_b)
            state_a[sid] = (client_a, res_a)
            state_b[sid] = (client_b, res_b)
            batch_records = max(0, batch_records - 1)

        for _ in range(batch_records):
            shared_update()

        # 安排一个撞号（若有），放在本批末尾，落在完整提交里
        if next_collision < len(collisions):
            c = collisions[next_collision]
            sid = c["sid"]
            if c["different"]:
                # B 端同批次内先做异内容更正；A 端写同位置的普通更新保持对齐
                client_b = rng_bx.choice(CLIENTS)
                res_b = round(rng_bx.uniform(0.5, 9999.0), 2)
                res_a = round(rng_a.uniform(0.5, 9999.0), 2)
                emit_sample(wa, sid, state_a[sid][0], res_a)
                emit_sample(wb, sid, client_b, res_b)
                state_a[sid] = (state_a[sid][0], res_a)
                state_b[sid] = (client_b, res_b)
            emit_issue(wa, c["rid"], sid)
            emit_issue(wb, c["rid"], sid)
            if c["different"]:
                plan_after.append(sid)
            next_collision += 1

        emit_commit(wa)
        emit_commit(wb)
        if wa.size >= target:
            break
        base_size = wa.size

    if not complete:
        # 半写尾批：构建一个足够大的新批次，不写提交标记，截到目标长度
        assert wa.size == wb.size, (wa.size, wb.size)
        base_size = wa.size
        wa.txn += 1
        wb.txn = wa.txn
        while wa.size < target + 256 * 1024:
            sid = rng_common.choice(pool_sids)
            client = rng_common.choice(CLIENTS)
            res_a = round(rng_a.uniform(0.5, 9999.0), 2)
            res_b = round(rng_b.uniform(0.5, 9999.0), 2)
            emit_sample(wa, sid, client, res_a)
            emit_sample(wb, sid, client, res_b)
        wa.truncate_to(target)
        wb.truncate_to(target)
        torn_offset = base_size
    else:
        torn_offset = None

    wa.close()
    wb.close()

    plan_path = os.path.join(out_dir, "collision-plan.json")
    with open(plan_path, "w", encoding="utf-8") as f:
        json.dump({
            "seed": seed,
            "target_size": target,
            "complete": complete,
            "pool_size": pool_size,
            "torn_offset": torn_offset,
            "collisions": collisions,
        }, f, ensure_ascii=False, indent=2)

    return {
        "path_a": path_a,
        "path_b": path_b,
        "size_a": os.path.getsize(path_a),
        "size_b": os.path.getsize(path_b),
        "torn_offset": torn_offset,
        "collisions": collisions,
        "plan_path": plan_path,
    }


def main() -> None:
    p = argparse.ArgumentParser(description="生成两台终端的自定义 WAL 日志")
    p.add_argument("--out-dir", required=True)
    p.add_argument("--size-mib", type=int, default=64, help="单份日志目标大小，默认 64")
    p.add_argument("--seed", type=int, default=20261208)
    p.add_argument("--collisions", type=int, default=40, help="撞号报告数量")
    p.add_argument("--pool", type=int, default=2000,
                   help="在档样品池大小（有界，默认 2000）")
    p.add_argument("--complete", action="store_true", help="生成无残批的完整日志")
    args = p.parse_args()

    info = generate(
        args.out_dir,
        target=args.size_mib * 1024 * 1024,
        seed=args.seed,
        n_collisions=args.collisions,
        complete=args.complete,
        pool=args.pool,
    )
    print(json.dumps(info, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
