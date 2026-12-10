"""核心逻辑自测：WAL 解析、仅完整提交复原、撞号与残批（仅用标准库）。"""

import io
import os
import sys
import tempfile
import unittest
import zlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import wal  # noqa: E402
from app.reconstruct import ReconstructError, analyze  # noqa: E402


def sample(sid, client="送检方", resistance=100.0):
    return wal.pack_sample(sid, client, resistance)


def issue(rid, sid):
    return wal.pack_issue(rid, sid)


class WALBuilder:
    """逐记录拼日志，可控制在任意字节处截断以模拟半写。"""

    def __init__(self):
        self.buf = b""
        self.seq = 0
        self.txn = 0

    def begin(self):
        self.txn += 1

    def add(self, rtype, payload=b""):
        self.buf += wal.build_record(rtype, payload, self.seq, self.txn)
        self.seq += 1

    def sample(self, sid, **kw):
        self.add(wal.TYPE_SAMPLE, sample(sid, **kw))

    def issue(self, rid, sid):
        self.add(wal.TYPE_ISSUE, issue(rid, sid))

    def commit(self):
        self.add(wal.TYPE_COMMIT)

    def parse(self, read_size=4096):
        def decode(t, p, tx, s):
            if t == wal.TYPE_SAMPLE:
                return t, wal.unpack_sample(p)
            return t, wal.unpack_issue(p)

        records, commits = [], []
        stats = wal.parse_wal(
            io.BytesIO(self.buf),
            lambda t, p, tx, s: records.append(decode(t, p, tx, s)),
            lambda tx: commits.append(tx),
            read_size=read_size,
        )
        return records, commits, stats


class TestWALParser(unittest.TestCase):
    def test_committed_and_torn_batches(self):
        b = WALBuilder()
        b.begin(); b.sample(1); b.issue("R1", 1); b.commit()
        first_batch_end = len(b.buf)          # 第二批次（残批）的起始偏移
        b.begin(); b.sample(2, resistance=200.0); b.issue("R2", 2)
        full = bytes(b.buf)
        seen_offsets = set()
        # 残批从各种截断点发生：头部半截 / payload 半截 / 记录后但无提交
        for cut in range(first_batch_end + 1, len(full)):
            b2 = WALBuilder()
            b2.buf = full[:cut]
            _records, commits, stats = b2.parse(read_size=7)  # 故意小于头部
            self.assertTrue(stats["torn"], cut)
            self.assertEqual(stats["torn_offset"], first_batch_end)
            seen_offsets.add(stats["torn_offset"])
            # 残批前的完整批次始终可见，残批记录不可见
            self.assertEqual(commits, [1])
        # 恰好在批次边界截断：只剩完整批次，不算残批
        b2 = WALBuilder(); b2.buf = full[:first_batch_end]
        _r, commits, stats = b2.parse()
        self.assertFalse(stats["torn"])
        self.assertEqual(commits, [1])
        self.assertEqual(seen_offsets, {first_batch_end})

    def test_clean_eof_and_replay(self):
        b = WALBuilder()
        b.begin(); b.sample(1); b.commit()
        records, commits, stats = b.parse()
        self.assertFalse(stats["torn"])
        self.assertEqual(stats["torn_offset"], None)
        self.assertEqual(commits, [1])
        self.assertEqual(records[0][1][0], 1)  # sid

    def test_corrupt_magic_and_crc(self):
        b = WALBuilder()
        b.begin(); b.sample(1); b.commit()
        data = bytearray(b.buf)
        data[0] = ord("X")
        bb = WALBuilder(); bb.buf = bytes(data)
        with self.assertRaises(wal.WALFormatError):
            bb.parse()
        # 翻转 payload 区一位 -> CRC 失败
        data = bytearray(b.buf)
        data[wal.HEADER_SIZE + 2] ^= 0x01
        bb = WALBuilder(); bb.buf = bytes(data)
        with self.assertRaises(wal.WALFormatError):
            bb.parse()

    def test_seq_gap_and_orphan_commit(self):
        good = wal.build_record(wal.TYPE_SAMPLE, sample(1), 0, 1)
        bad = wal.build_record(wal.TYPE_SAMPLE, sample(2), 5, 1)
        with self.assertRaises(wal.WALFormatError):
            wal.parse_wal(io.BytesIO(good + bad), lambda *a: None, lambda *a: None)
        orphan = wal.build_record(wal.TYPE_COMMIT, b"", 0, 1)
        with self.assertRaises(wal.WALFormatError):
            wal.parse_wal(io.BytesIO(orphan), lambda *a: None, lambda *a: None)

    def test_crc_algorithm(self):
        rec = wal.build_record(wal.TYPE_SAMPLE, sample(7), 3, 9)
        magic, crc, rtype, rsv, plen, seq, txn = wal.HEADER.unpack(rec[:wal.HEADER_SIZE])
        self.assertEqual(magic, wal.MAGIC)
        self.assertEqual(zlib.crc32(rec[8:]) & 0xFFFFFFFF, crc)
        self.assertEqual((rtype, rsv, plen, seq, txn), (wal.TYPE_SAMPLE, 0,
                                                        len(rec) - 24, 3, 9))


class TestReconstruct(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def _write(self, name, builder):
        path = os.path.join(self.tmp, name)
        with open(path, "wb") as f:
            f.write(builder.buf)
        return path

    def test_snapshot_at_issue_commit_then_correction_ignored(self):
        b = WALBuilder()
        b.begin(); b.sample(1, client="华能", resistance=111.0); b.commit()
        b.begin(); b.issue("R1", 1); b.commit()                       # 原报告 111
        b.begin(); b.sample(1, client="华能", resistance=999.0); b.commit()  # 后续更正
        b.begin(); b.issue("R9", 1); b.commit()                       # 新报告 999
        path = self._write("a.jwal", b)
        with analyze([("终端A", path)]) as a:
            rows = {r[0]: r for r in a.conn.execute(
                "SELECT rid, resistance FROM reports ORDER BY rid")}
            self.assertAlmostEqual(rows["R1"][1], 111.0)
            self.assertAlmostEqual(rows["R9"][1], 999.0)

    def test_torn_batch_never_applied(self):
        b = WALBuilder()
        b.begin(); b.sample(1, resistance=10.0); b.issue("R1", 1); b.commit()
        b.begin(); b.sample(1, resistance=20.0); b.issue("R2", 1)     # 无提交
        path = self._write("torn.jwal", b)
        with analyze([("终端A", path)]) as a:
            self.assertTrue(a.terminals[0].torn)
            rids = [r[0] for r in a.conn.execute("SELECT rid FROM reports")]
            self.assertEqual(rids, ["R1"])
            res = a.conn.execute(
                "SELECT resistance FROM reports WHERE rid='R1'").fetchone()[0]
            self.assertAlmostEqual(res, 10.0)

    def test_collision_same_and_different_content(self):
        # 两侧同一台账：sid=1 初始 100 MΩ；B 端在 R2 批次先改成 250
        a = WALBuilder()
        a.begin(); a.sample(1, resistance=100.0); a.commit()
        a.begin(); a.issue("R1", 1); a.commit()                       # 同号同内容
        a.begin(); a.sample(1, resistance=120.0); a.issue("R2", 1); a.commit()

        bb = WALBuilder()
        bb.begin(); bb.sample(1, resistance=100.0); bb.commit()
        bb.begin(); bb.issue("R1", 1); bb.commit()
        bb.begin(); bb.sample(1, resistance=250.0); bb.issue("R2", 1); bb.commit()
        pa = self._write("a.jwal", a)
        pb = self._write("b.jwal", bb)
        with analyze([("终端A", pa), ("终端B", pb)]) as an:
            counts = an.counts()
            self.assertEqual(counts["conflict_rids"], 1)
            self.assertEqual(counts["identical_rids"], 1)
            conflict = an.conflict_rids()
            self.assertEqual(conflict, ["R2"])
            vals = {r["terminal"]: r["resistance"]
                    for r in an.rows_for_rid("R2")}
            self.assertAlmostEqual(vals["终端A"], 120.0)
            self.assertAlmostEqual(vals["终端B"], 250.0)

    def test_unknown_sid_rejected(self):
        b = WALBuilder()
        b.begin(); b.issue("RX", 42); b.commit()
        path = self._write("bad.jwal", b)
        with self.assertRaises(ReconstructError):
            analyze([("终端A", path)])

    def test_bad_payload_rejected(self):
        b = WALBuilder()
        b.begin()
        b.add(wal.TYPE_SAMPLE, b"\x00" * wal.SAMPLE_PAYLOAD_SIZE)  # 空送检方
        b.commit()
        path = self._write("bad2.jwal", b)
        with self.assertRaises(ReconstructError):
            analyze([("终端A", path)])

    def test_wrong_payload_length_rejected(self):
        b = WALBuilder()
        b.begin()
        b.add(wal.TYPE_SAMPLE, b"\x00" * 10)  # 长度与样品定长不符
        b.commit()
        path = self._write("bad3.jwal", b)
        with self.assertRaises(ReconstructError):
            analyze([("终端A", path)])

    def test_db_mode_and_lifecycle(self):
        b = WALBuilder()
        b.begin(); b.sample(1); b.issue("R1", 1); b.commit()
        path = self._write("a.jwal", b)
        # 默认内存库，关闭即释放，不产生文件
        analysis = analyze([("终端A", path)])
        self.assertTrue(analysis.db_path.startswith("file:"))
        self.assertEqual(analysis.delete_on_close, True)
        analysis.close()

        # 持久化模式落盘且关闭后保留
        persist = os.path.join(self.tmp, "keep.db")
        analysis = analyze([("终端A", path)], persist_path=persist)
        self.assertTrue(os.path.isfile(persist))
        self.assertFalse(analysis.delete_on_close)
        analysis.close()
        self.assertTrue(os.path.exists(persist))


if __name__ == "__main__":
    unittest.main(verbosity=2)
