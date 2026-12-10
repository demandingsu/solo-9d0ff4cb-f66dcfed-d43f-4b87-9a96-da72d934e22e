"""按「签发所在提交结束时」的台账快照复原报告并跨终端比对。

设计要点
--------
* 每个终端独立从空台账开始回放；样品台账 ``sid -> (client, resistance)``
  只保留最新值，样品号被复用时旧值立刻丢弃，因此该字典规模受限于在档
  样品数而非日志体积。
* 只恢复完整提交：解析回调先把当前批次的记录缓存在小列表里，收到提交
  标记后才一次性应用；残批里的记录永不生效。
* 报告总量很小（每个终端只在签发时产出一行），比对库放在内存临时 SQLite
  （``file:`` 匿名库，关闭即消失），不随 64 MiB 日志增长；解析缓冲固定
  64 KiB，整个进程不保留日志内容，峰值 RSS 增量有界。
"""

from __future__ import annotations

import math
import os
import sqlite3
import struct
from dataclasses import dataclass, field
from typing import BinaryIO

from . import wal

struct_error = struct.error


class ReconstructError(Exception):
    """payload 内容与业务约束不符（结构损坏仍由 WALFormatError 表示）。"""


@dataclass
class TerminalResult:
    label: str
    path: str
    file_size: int
    sample_records: int = 0
    issue_records: int = 0
    committed_batches: int = 0
    bytes_read: int = 0
    torn: bool = False
    torn_offset: int | None = None
    applied_issues: int = 0


@dataclass
class Analysis:
    db_path: str
    conn: sqlite3.Connection
    terminals: list[TerminalResult] = field(default_factory=list)
    delete_on_close: bool = True

    # ---- 生命周期 -------------------------------------------------------
    def close(self) -> None:
        self.conn.close()
        if self.delete_on_close:
            try:
                os.unlink(self.db_path)
            except FileNotFoundError:
                pass

    def __enter__(self) -> "Analysis":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ---- 汇总查询 -------------------------------------------------------
    def counts(self) -> dict:
        cur = self.conn.execute(
            """
            SELECT COUNT(*),
                   COUNT(DISTINCT rid),
                   SUM(CASE WHEN sig_kinds > 1 THEN 1 ELSE 0 END),
                   SUM(CASE WHEN n_rows > 1 AND sig_kinds = 1 THEN 1 ELSE 0 END)
            FROM (
                SELECT rid,
                       COUNT(*) AS n_rows,
                       COUNT(DISTINCT sid || '|' || client || '|'
                                              || CAST(resistance AS TEXT)) AS sig_kinds
                FROM reports GROUP BY rid
            )
            """
        )
        total, distinct, conflicts, identical = cur.fetchone()
        return {
            "total_reports": total or 0,
            "distinct_rids": distinct or 0,
            "conflict_rids": conflicts or 0,
            "identical_rids": identical or 0,
        }

    def conflict_rids(self) -> list[str]:
        return [
            r[0]
            for r in self.conn.execute(
                """
                SELECT rid FROM (
                    SELECT rid,
                           COUNT(DISTINCT sid || '|' || client || '|'
                                                  || CAST(resistance AS TEXT)) AS k
                    FROM reports GROUP BY rid
                ) WHERE k > 1 ORDER BY rid
                """
            )
        ]

    def identical_rids_page(self, page: int, page_size: int = 50):
        """同号同内容报告号分页：返回 (rows, page, total_pages)。"""
        cur = self.conn.execute(
            """
            SELECT rid FROM (
                SELECT rid, COUNT(*) AS n,
                       COUNT(DISTINCT sid || '|' || client || '|'
                                                  || CAST(resistance AS TEXT)) AS k
                FROM reports GROUP BY rid
            ) WHERE n > 1 AND k = 1 ORDER BY rid
            """
        )
        rids = [r[0] for r in cur]
        total_pages = max(1, (len(rids) + page_size - 1) // page_size)
        page = min(max(1, page), total_pages)
        chunk = rids[(page - 1) * page_size:page * page_size]
        rows = [self._rows_for_rid(rid)[0] | {"rid": rid, "sources": self._sources(rid)}
                for rid in chunk]
        return rows, page, total_pages

    def rows_for_rid(self, rid: str) -> list[dict]:
        return [dict(r) for r in self.conn.execute(
            "SELECT rid, terminal, sid, client, resistance "
            "FROM reports WHERE rid = ? ORDER BY terminal", (rid,))]

    def _rows_for_rid(self, rid: str):
        return [dict(r) for r in self.conn.execute(
            "SELECT sid, client, resistance FROM reports WHERE rid = ?", (rid,))]

    def _sources(self, rid: str) -> list[str]:
        return [r[0] for r in self.conn.execute(
            "SELECT DISTINCT terminal FROM reports WHERE rid = ? ORDER BY terminal",
            (rid,))]


def _decode_sample(payload: bytes, seq: int) -> tuple[int, str, float]:
    try:
        sid, client, resistance = wal.unpack_sample(payload)
    except (ValueError, struct_error, UnicodeDecodeError) as exc:
        raise ReconstructError(f"记录 #{seq} 样品 payload 无法解码: {exc}") from exc
    if sid <= 0:
        raise ReconstructError(f"记录 #{seq} 样品号 sid 必须是正整数")
    if not client.strip():
        raise ReconstructError(f"记录 #{seq} 送检方 client 必须是非空字符串")
    if not math.isfinite(resistance):
        raise ReconstructError(f"记录 #{seq} 绝缘电阻 resistance 不是有限数")
    if resistance <= 0:
        raise ReconstructError(f"记录 #{seq} 绝缘电阻 resistance 必须为正数")
    return sid, client, float(resistance)


def _decode_issue(payload: bytes, seq: int) -> tuple[str, int]:
    try:
        rid, sid = wal.unpack_issue(payload)
    except (ValueError, struct_error, UnicodeDecodeError) as exc:
        raise ReconstructError(f"记录 #{seq} 签发 payload 无法解码: {exc}") from exc
    if not rid.strip():
        raise ReconstructError(f"记录 #{seq} 报告号 rid 必须是非空字符串")
    if sid <= 0:
        raise ReconstructError(f"记录 #{seq} 样品号 sid 必须是正整数")
    return rid, sid


def _replay_one(stream: BinaryIO, result: TerminalResult, conn: sqlite3.Connection) -> None:
    """回放单台终端的日志；只在提交时应用批次。"""
    samples: dict[int, tuple[str, float]] = {}
    batch: list[tuple[int, object]] = []

    def on_record(rtype: int, payload: bytes, txn_id: int, seq: int) -> None:
        if rtype == wal.TYPE_SAMPLE:
            batch.append((rtype, _decode_sample(payload, seq)))
        elif rtype == wal.TYPE_ISSUE:
            batch.append((rtype, _decode_issue(payload, seq)))

    def on_commit(txn_id: int) -> None:
        for rtype, data in batch:
            if rtype == wal.TYPE_SAMPLE:
                sid, client, resistance = data
                samples[sid] = (client, resistance)  # 复号即覆盖，旧值立即释放
            else:
                rid, sid = data
                if sid not in samples:
                    raise ReconstructError(
                        f"批次 {txn_id} 的签发记录 {rid!r} 引用了不存在的样品 {sid}"
                    )
                client, resistance = samples[sid]
                conn.execute(
                    "INSERT INTO reports(rid, terminal, sid, client, resistance)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (rid, result.label, sid, client, resistance),
                )
                result.applied_issues += 1
        # 单事务累积、终端结束时统一提交，避免每批 commit 带来的内存生命周期
        batch.clear()

    stats = wal.parse_wal(stream, on_record, on_commit, read_size=64 * 1024)
    conn.commit()
    result.sample_records = stats["sample_records"]
    result.issue_records = stats["issue_records"]
    result.committed_batches = stats["committed_batches"]
    result.bytes_read = stats["bytes_read"]
    result.torn = stats["torn"]
    result.torn_offset = stats["torn_offset"]
    # 函数返回后 samples / batch 随即释放，峰值只取决于在档样品数与单批大小。


def analyze(inputs: list[tuple[str, str]], *, persist_path: str | None = None) -> Analysis:
    """分析多台终端的 WAL。

    ``inputs`` 为 ``(终端标签, 文件路径)`` 列表；每台终端从独立的空台账
    开始回放，互不影响。

    * 默认使用内存匿名 SQLite（``file:`` 库），关闭即释放，不产生磁盘文件；
    * 传入 ``persist_path`` 时改用该路径的文件库并在关闭后保留，供 Web
      详情页跨请求复用。
    """
    if not inputs:
        raise ValueError("至少需要一份 WAL")

    persistent = persist_path is not None
    if persistent:
        db_path = persist_path
        conn = sqlite3.connect(db_path)
    else:
        # 匿名内存库：关闭即消失，进程内只此一份，不随日志体积增长
        db_path = "file:walprobe-mem?mode=memory&cache=shared"
        conn = sqlite3.connect(db_path, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=MEMORY")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA cache_size=-2048")  # 页缓存约 2 MiB 上限
        conn.execute(
            "CREATE TABLE reports ("
            "rid TEXT NOT NULL, terminal TEXT NOT NULL, sid INTEGER NOT NULL,"
            " client TEXT NOT NULL, resistance REAL NOT NULL)"
        )
        conn.execute("CREATE INDEX idx_reports_rid ON reports(rid)")
        conn.commit()

        terminals: list[TerminalResult] = []
        for label, path in inputs:
            result = TerminalResult(label=label, path=path, file_size=os.path.getsize(path))
            with open(path, "rb") as stream:
                _replay_one(stream, result, conn)
            terminals.append(result)
    except BaseException:
        conn.close()
        if persistent:
            try:
                os.unlink(db_path)
            except FileNotFoundError:
                pass
        raise

    return Analysis(db_path=db_path, conn=conn, terminals=terminals,
                    delete_on_close=not persistent)
