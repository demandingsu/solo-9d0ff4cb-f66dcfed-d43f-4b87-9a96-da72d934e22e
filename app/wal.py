"""自定义 WAL（预写日志）格式与流式解析器。

日志文件由一串定长头记录组成，只允许顺序追加：

    +---------------- 头部 24 字节（大端） ----------------+---------+
    | magic(4) | crc32(4) | type(1) | rsv(1) | plen(2) | seq(4) | txn(8) | payload |
    +-----------------------------------------------------+---------+

* magic 固定为 ``JWAL``；crc32 覆盖「头部第 8 字节起的部分 + payload」。
* type：1 = 样品台账记录，2 = 报告签发记录，3 = 提交标记（payload 为空）。
* seq 从 0 开始逐记录递增；txn 为批次号，同一批次内记录共享 txn，批次以
  type=3 的提交标记结束。没有提交标记收尾的批次视为残批（半写尾批）。
* payload 为定长二进制（两台终端记录按字节对齐，便于对照与截断测试）：

  - 样品（46 字节）：sid(int32) | client_len(uint16) | client(UTF-8, 右补 0
    至 32 字节) | resistance(float64)，记录送检方与绝缘电阻读数(MΩ)。
  - 签发（26 字节）：rid_len(uint16) | rid(UTF-8, 右补 0 至 20 字节) |
    sid(int32)，只记报告号与样品号；样品信息在复原时按提交时刻快照取得。

解析器只做流式读取，不在内存里保留日志内容；遇到残批时返回残批起始偏移，
遇到结构性损坏（魔数/CRC/序号/批次错误）抛 :class:`WALFormatError`。
"""

from __future__ import annotations

import struct
import zlib
from typing import Callable, BinaryIO

MAGIC = b"JWAL"
HEADER_SIZE = 24
HEADER = struct.Struct(">4sIBBHIQ")  # magic, crc, type, rsv, plen, seq, txn

TYPE_SAMPLE = 1
TYPE_ISSUE = 2
TYPE_COMMIT = 3
VALID_TYPES = frozenset((TYPE_SAMPLE, TYPE_ISSUE, TYPE_COMMIT))

SAMPLE_PAYLOAD = struct.Struct(">iH32sd")          # sid, client_len, client, r
SAMPLE_PAYLOAD_SIZE = SAMPLE_PAYLOAD.size          # 46 字节
ISSUE_PAYLOAD = struct.Struct(">H20si")            # rid_len, rid, sid
ISSUE_PAYLOAD_SIZE = ISSUE_PAYLOAD.size            # 26 字节
MAX_CLIENT_BYTES = 32
MAX_RID_BYTES = 20

MAX_PAYLOAD = 1 << 16
DEFAULT_READ_SIZE = 1 << 20  # 1 MiB 缓冲

RecordCallback = Callable[[int, bytes, int, int], None]
CommitCallback = Callable[[int], None]


class WALFormatError(Exception):
    """日志结构损坏（区别于残批：残批是合法的半截写入，不抛异常）。"""

    def __init__(self, offset: int, message: str):
        super().__init__(f"偏移 0x{offset:x} ({offset}): {message}")
        self.offset = offset
        self.message = message


def pack_sample(sid: int, client: str, resistance: float) -> bytes:
    """编码一条定长样品 payload。"""
    raw = client.encode("utf-8")
    if len(raw) > MAX_CLIENT_BYTES:
        raise ValueError(f"送检方 UTF-8 字节数超过 {MAX_CLIENT_BYTES}: {client!r}")
    return SAMPLE_PAYLOAD.pack(sid, len(raw), raw.ljust(MAX_CLIENT_BYTES, b"\0"),
                               float(resistance))


def unpack_sample(payload: bytes) -> tuple[int, str, float]:
    if len(payload) != SAMPLE_PAYLOAD_SIZE:
        raise ValueError(f"样品 payload 长度应为 {SAMPLE_PAYLOAD_SIZE}，实际 {len(payload)}")
    sid, clen, raw, resistance = SAMPLE_PAYLOAD.unpack(payload)
    if not 0 < clen <= MAX_CLIENT_BYTES:
        raise ValueError(f"送检方长度字段非法: {clen}")
    client = raw[:clen].decode("utf-8")
    return sid, client, resistance


def pack_issue(rid: str, sid: int) -> bytes:
    """编码一条定长签发 payload。"""
    raw = rid.encode("utf-8")
    if len(raw) > MAX_RID_BYTES:
        raise ValueError(f"报告号 UTF-8 字节数超过 {MAX_RID_BYTES}: {rid!r}")
    return ISSUE_PAYLOAD.pack(len(raw), raw.ljust(MAX_RID_BYTES, b"\0"), sid)


def unpack_issue(payload: bytes) -> tuple[str, int]:
    if len(payload) != ISSUE_PAYLOAD_SIZE:
        raise ValueError(f"签发 payload 长度应为 {ISSUE_PAYLOAD_SIZE}，实际 {len(payload)}")
    rlen, raw, sid = ISSUE_PAYLOAD.unpack(payload)
    if not 0 < rlen <= MAX_RID_BYTES:
        raise ValueError(f"报告号长度字段非法: {rlen}")
    rid = raw[:rlen].decode("utf-8")
    return rid, sid


def build_record(rtype: int, payload: bytes, seq: int, txn_id: int) -> bytes:
    """按格式编码一条记录（供日志生成脚本使用）。"""
    if rtype not in VALID_TYPES:
        raise ValueError(f"未知记录类型 {rtype}")
    if len(payload) > 0xFFFF:
        raise ValueError("payload 超过 65535 字节")
    head_wo_crc = HEADER.pack(MAGIC, 0, rtype, 0, len(payload), seq, txn_id)
    crc = zlib.crc32(head_wo_crc[8:] + payload) & 0xFFFFFFFF
    return HEADER.pack(MAGIC, crc, rtype, 0, len(payload), seq, txn_id) + payload


def parse_wal(
    stream: BinaryIO,
    on_record: RecordCallback,
    on_commit: CommitCallback,
    *,
    read_size: int = DEFAULT_READ_SIZE,
) -> dict:
    """流式解析一份 WAL。

    每读到样品/签发记录调用 ``on_record(rtype, payload, txn_id, seq)``，
    读到完整批次的提交标记调用 ``on_commit(txn_id)``。

    返回统计字典；文件以未提交批次结尾时 ``torn`` 为 True，并给出
    ``torn_offset``（残批第一条记录的起始字节偏移）。
    """
    buf = bytearray()
    base = 0          # buf[0] 对应文件中的绝对偏移
    pos = 0           # 当前读取位置（相对 buf）
    seq_expected = 0
    open_txn: int | None = None
    txn_start = 0
    record_start = 0
    stats = {
        "sample_records": 0,
        "issue_records": 0,
        "commit_records": 0,
        "committed_batches": 0,
        "bytes_read": 0,
        "torn": False,
        "torn_offset": None,
    }

    def fill(need: int) -> bool:
        """确保 buf[pos:pos+need] 有足够字节，EOF 返回 False。"""
        while len(buf) - pos < need:
            chunk = stream.read(read_size)
            if not chunk:
                return False
            buf.extend(chunk)
        return True

    def compact() -> None:
        nonlocal base, pos
        if pos:
            del buf[:pos]
            base += pos
            pos = 0

    while True:
        compact()
        record_start = base + pos
        if not fill(HEADER_SIZE):
            if len(buf) == pos:  # 恰好在记录边界结束
                if open_txn is not None:
                    # 批次已开始但一条完整记录都没落下的极端情况
                    stats["torn"] = True
                    stats["torn_offset"] = txn_start
                break
            # 头部截断
            stats["torn"] = True
            stats["torn_offset"] = txn_start if open_txn is not None else record_start
            break

        hdr = bytes(buf[pos:pos + HEADER_SIZE])
        magic, crc, rtype, rsv, plen, seq, txn_id = HEADER.unpack(hdr)
        if magic != MAGIC:
            raise WALFormatError(record_start, f"魔数错误: {magic!r}")
        if rsv != 0:
            raise WALFormatError(record_start, f"保留字节非 0: {rsv}")
        if rtype not in VALID_TYPES:
            raise WALFormatError(record_start, f"未知记录类型: {rtype}")
        if plen > MAX_PAYLOAD:
            raise WALFormatError(record_start, f"payload 长度超限: {plen}")
        if seq != seq_expected:
            raise WALFormatError(
                record_start, f"序号不连续: 期望 {seq_expected}，实际 {seq}"
            )

        total = HEADER_SIZE + plen
        if not fill(total):
            stats["torn"] = True
            stats["torn_offset"] = txn_start if open_txn is not None else record_start
            break
        payload = bytes(buf[pos + HEADER_SIZE:pos + total])
        if (zlib.crc32(hdr[8:] + payload) & 0xFFFFFFFF) != crc:
            raise WALFormatError(record_start, "CRC32 校验失败")

        pos += total
        seq_expected += 1
        stats["bytes_read"] = record_start + total  # 最后一条完整记录的末尾偏移

        if rtype == TYPE_COMMIT:
            if plen != 0:
                raise WALFormatError(record_start, "提交标记携带了 payload")
            if open_txn is None:
                raise WALFormatError(record_start, "提交标记不属于任何批次")
            if txn_id != open_txn:
                raise WALFormatError(record_start, "提交标记批次号与开启批次不一致")
            on_commit(txn_id)
            open_txn = None
            stats["commit_records"] += 1
            stats["committed_batches"] += 1
            continue

        if open_txn is None:
            open_txn = txn_id
            txn_start = record_start
        elif txn_id != open_txn:
            raise WALFormatError(
                record_start,
                f"批次 {open_txn} 未提交就出现了批次 {txn_id} 的记录",
            )

        if rtype == TYPE_SAMPLE:
            stats["sample_records"] += 1
        else:
            stats["issue_records"] += 1
        on_record(rtype, payload, txn_id, seq)

    return stats
