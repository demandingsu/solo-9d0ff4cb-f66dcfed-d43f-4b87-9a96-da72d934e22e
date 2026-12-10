"""补签台账引擎：以单台终端的一份 JWAL 副本开账，追加复测与补签提交。

持久化模型
----------
每个补签会话（``<root>/<lid>/``）包含：

* ``original.jwal`` —— 上传的原始日志副本，逐字节留档，永不修改；
* ``ledger.jwal`` —— 补签账的权威规范日志。开头逐字节复制原日志的
  **完整提交前缀**（原日志末尾的半写残批在此作废截去），之后只追加
  本服务确认的「复测样品批」与「补签签发批」，每批都以 JWAL 提交
  标记收尾并 ``fsync``；
* ``state.db`` —— SQLite 物化状态：在档样品最新值与每样品版本号、
  账内已用报告号（含原日志签发与补签签发）、查看凭证、拒签审计。
  JWAL 是权威日志，重开账时回放重建物化表。

关键语义
--------
* 查看样品时签发一个绑定 ``(sid, version)`` 的查看凭证；任何针对该
  样品的已提交复测都会使 version +1（即使数值完全相同），旧凭证
  签发时被拒绝，必须重新查看。其他样品的复测只影响各自的 version。
* 报告号唯一性由 ``used_rids`` 主键 + 进程内锁 + ``fcntl`` 文件锁
  共同保证：两人同时用同一新号给不同样品签发，只有一人成功。
* 拒签只写审计表，不写 JWAL、不占报告号。
* 重开/重启时回放 ``ledger.jwal``；若末尾存在半写残批则截断作废，
  残批中尚未签成的号从未进入 ``used_rids``，可继续用于补签。
"""

from __future__ import annotations

import fcntl
import math
import os
import re
import shutil
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, BinaryIO

from . import wal
from .reconstruct import _decode_issue, _decode_sample

LID_RE = re.compile(r"^[0-9a-f]{32}$")
BACKFILL_DIRNAME = "backfill"

SCHEMA = """
CREATE TABLE IF NOT EXISTS samples (
    sid        INTEGER PRIMARY KEY,
    client     TEXT NOT NULL,
    resistance REAL NOT NULL,
    version    INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS reports (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    rid        TEXT NOT NULL,
    sid        INTEGER NOT NULL,
    client     TEXT NOT NULL,
    resistance REAL NOT NULL,
    origin     TEXT NOT NULL DEFAULT 'original',
    seq        INTEGER NOT NULL,
    txn        INTEGER NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_reports_rid ON reports(rid);
CREATE TABLE IF NOT EXISTS used_rids (
    rid      TEXT PRIMARY KEY,
    report_id INTEGER
);
CREATE TABLE IF NOT EXISTS views (
    token      TEXT PRIMARY KEY,
    sid        INTEGER NOT NULL,
    version    INTEGER NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_views_sid ON views(sid);
CREATE TABLE IF NOT EXISTS rejections (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    sid        INTEGER,
    rid        TEXT,
    reason     TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
"""


class BackfillError(Exception):
    """补签业务错误；``code`` 用于 JSON 响应，``status`` 为 HTTP 状态。"""

    code = "backfill_error"
    status = 400

    def __init__(self, message: str, *, code: str | None = None,
                 status: int | None = None):
        super().__init__(message)
        if code:
            self.code = code
        if status:
            self.status = status


class LedgerNotFound(BackfillError):
    code = "ledger_not_found"
    status = 404


class UnknownSample(BackfillError):
    code = "unknown_sid"
    status = 404


class StaleView(BackfillError):
    code = "stale_view"
    status = 409


class RidAlreadyUsed(BackfillError):
    code = "rid_used"
    status = 409


class InvalidInput(BackfillError):
    code = "invalid_input"
    status = 400


def valid_lid(lid: str) -> str:
    if not isinstance(lid, str) or not LID_RE.match(lid):
        raise LedgerNotFound(f"补签会话不存在: {lid!r}")
    return lid


def parse_sid(value: Any) -> int:
    """严格解析样品号：正整数，拒绝 ``1.5`` 之类。"""
    if isinstance(value, bool):
        raise InvalidInput("样品号必须是正整数")
    if isinstance(value, int):
        sid = value
    elif isinstance(value, str):
        s = value.strip()
        if not s or not s.isdigit():
            raise InvalidInput(f"样品号必须是正整数: {value!r}")
        sid = int(s)
    else:
        raise InvalidInput("样品号必须是正整数")
    if sid <= 0:
        raise InvalidInput(f"样品号必须是正整数: {sid}")
    return sid


def parse_reading(value: Any) -> float:
    if isinstance(value, bool):
        raise InvalidInput("读数必须是正数")
    if isinstance(value, (int, float)):
        r = float(value)
    elif isinstance(value, str):
        s = value.strip()
        if not s:
            raise InvalidInput("请填写复测读数")
        try:
            r = float(s)
        except ValueError as exc:
            raise InvalidInput(f"读数无法解析: {value!r}") from exc
    else:
        raise InvalidInput("读数必须是数值")
    if not math.isfinite(r):
        raise InvalidInput("读数必须是有限数")
    if r <= 0:
        raise InvalidInput("绝缘电阻读数必须为正数")
    return r


def normalize_rid(value: Any) -> str:
    if value is None:
        raise InvalidInput("请填写报告号")
    if not isinstance(value, str):
        raise InvalidInput("报告号必须是字符串")
    rid = value.strip()
    if not rid:
        raise InvalidInput("请填写报告号")
    raw = rid.encode("utf-8")
    if len(raw) > wal.MAX_RID_BYTES:
        raise InvalidInput(
            f"报告号 UTF-8 字节数超过 {wal.MAX_RID_BYTES}: {rid!r}")
    return rid


def normalize_client(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise InvalidInput("送检方必须是字符串")
    client = value.strip()
    if not client:
        return None
    if len(client.encode("utf-8")) > wal.MAX_CLIENT_BYTES:
        raise InvalidInput(
            f"送检方 UTF-8 字节数超过 {wal.MAX_CLIENT_BYTES}: {client!r}")
    return client


# ---------------------------------------------------------------------------
# 日志回放
# ---------------------------------------------------------------------------

def replay_committed(path: str | BinaryIO) -> dict[str, Any]:
    """回放一份 JWAL，只应用完整提交批次。

    返回物化结果：

    * ``samples``: ``sid -> (client, resistance)`` 最新在档值；
    * ``versions``: ``sid ->`` 该样品在完整提交中出现的样品记录条数
      （即稳定的版本号，每次复测 +1）；
    * ``reports``: 每条已提交签发在其提交结束时刻的快照行；
    * ``total_records`` / ``max_txn`` / ``torn`` / ``torn_offset`` /
      ``committed_len``（完整提交前缀的字节长度）。
    """
    samples: dict[int, tuple[str, float]] = {}
    versions: dict[int, int] = {}
    reports: list[dict[str, Any]] = []
    batch: list[tuple] = []
    max_txn = 0
    committed_records = 0

    def on_record(rtype: int, payload: bytes, txn_id: int, seq: int) -> None:
        if rtype == wal.TYPE_SAMPLE:
            sid, client, resistance = _decode_sample(payload, seq)
            batch.append((wal.TYPE_SAMPLE, sid, client, resistance, seq))
        elif rtype == wal.TYPE_ISSUE:
            rid, sid = _decode_issue(payload, seq)
            batch.append((wal.TYPE_ISSUE, rid, sid, seq))

    def on_commit(txn_id: int) -> None:
        nonlocal max_txn, committed_records
        max_txn = max(max_txn, txn_id)
        committed_records += len(batch) + 1  # 批次业务记录 + 提交标记
        for rec in batch:
            if rec[0] == wal.TYPE_SAMPLE:
                _t, sid, client, resistance, _seq = rec
                samples[sid] = (client, resistance)
                versions[sid] = versions.get(sid, 0) + 1
            else:
                _t, rid, sid, seq = rec
                if sid not in samples:
                    raise BackfillError(
                        f"签发记录 {rid!r} 引用了不存在的样品 {sid}",
                        code="bad_jwal")
                client, resistance = samples[sid]
                reports.append({
                    "rid": rid, "sid": sid, "client": client,
                    "resistance": float(resistance), "txn": txn_id,
                    "seq": seq,
                })
        batch.clear()

    if hasattr(path, "read"):
        stream = path
        file_size = None
    else:
        stream = open(path, "rb")
        file_size = os.path.getsize(path)
    try:
        stats = wal.parse_wal(stream, on_record, on_commit,
                              read_size=64 * 1024)
    finally:
        if file_size is not None:
            stream.close()

    total_records = (stats["sample_records"] + stats["issue_records"]
                     + stats["commit_records"])
    size = file_size if file_size is not None else stats["bytes_read"]
    if stats["torn"]:
        committed_len = stats["torn_offset"]
    else:
        committed_len = size
    return {
        "samples": samples,
        "versions": versions,
        "reports": reports,
        "total_records": total_records,
        "committed_records": committed_records,
        "max_txn": max_txn,
        "torn": bool(stats["torn"]),
        "torn_offset": stats["torn_offset"],
        "committed_len": committed_len,
        "file_size": size,
    }


def copy_prefix(src: str, dst: str, length: int,
                chunk_size: int = 64 * 1024) -> None:
    """把 ``src`` 的前 ``length`` 字节逐字节复制到 ``dst``（流式）。"""
    with open(src, "rb") as fi, open(dst, "wb") as fo:
        remaining = length
        while remaining > 0:
            chunk = fi.read(min(chunk_size, remaining))
            if not chunk:
                break
            fo.write(chunk)
            remaining -= len(chunk)
        fo.flush()
        os.fsync(fo.fileno())


def new_session_id() -> str:
    return uuid.uuid4().hex


# ---------------------------------------------------------------------------
# 补签台账会话
# ---------------------------------------------------------------------------

class Ledger:
    """一个补签会话的台账句柄（进程内按目录缓存，见 ``get_ledger``）。"""

    def __init__(self, session_dir: str, lid: str):
        self.session_dir = os.path.abspath(session_dir)
        self.lid = lid
        self.original_path = os.path.join(self.session_dir, "original.jwal")
        self.wal_path = os.path.join(self.session_dir, "ledger.jwal")
        self.db_path = os.path.join(self.session_dir, "state.db")
        self.lock_path = os.path.join(self.session_dir, "ledger.lock")
        self.manifest_path = os.path.join(self.session_dir, "session.json")
        self._thread_lock = threading.RLock()
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False,
                                    isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA busy_timeout=8000")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.manifest: dict[str, Any] = {}
        self.base_records = 0
        self.next_seq = 0
        self.next_txn = 1
        self.recovered_torn_offset: int | None = None
        self.closed = False

    # ---- 生命周期 -------------------------------------------------------
    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        with self._thread_lock:
            self.conn.close()

    def _init_schema(self) -> None:
        with self._thread_lock:
            self.conn.executescript(SCHEMA)

    def _write_manifest(self) -> None:
        import json
        tmp = self.manifest_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.manifest, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.manifest_path)

    def _load_manifest(self) -> None:
        import json
        try:
            with open(self.manifest_path, encoding="utf-8") as f:
                self.manifest = json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            self.manifest = {}
        self.base_records = int(self.manifest.get("base_records", 0))

    @classmethod
    def bootstrap(cls, session_dir: str, lid: str,
                  label: str | None) -> dict[str, Any]:
        """从已落盘的 ``original.jwal`` 建账：截出完整提交前缀、建库。"""
        os.makedirs(session_dir, exist_ok=True)
        original = os.path.join(session_dir, "original.jwal")
        if not os.path.isfile(original):
            raise BackfillError("缺少上传的单台终端 JWAL 副本",
                                code="no_original")
        # 先完整回放原始副本：结构/内容损坏在此抛出，开账失败不留会话。
        orig = replay_committed(original)
        copy_prefix(original, os.path.join(session_dir, "ledger.jwal"),
                    orig["committed_len"])

        led = cls(session_dir, lid)
        try:
            led._init_schema()
            # 前缀文件与 orig 的完整提交前缀逐字节相同，直接用这一次回放
            # 的提交结果物化，避免对 64MiB 日志重复解析。
            led.base_records = orig["committed_records"]
            led._rebuild_state(orig)
            led.next_seq = led.base_records
            led.next_txn = orig["max_txn"] + 1
            now = time.time()
            led.manifest = {
                "lid": lid,
                "label": (label.strip() if label and label.strip()
                          else f"补签终端-{lid[:8]}"),
                "created_at": now,
                "original_file": "original.jwal",
                "ledger_file": "ledger.jwal",
                "original_size": orig["file_size"],
                "original_torn": orig["torn"],
                "original_torn_offset": orig["torn_offset"],
                "committed_len": orig["committed_len"],
                "voided_tail_bytes": orig["file_size"] - orig["committed_len"],
                "base_records": led.base_records,
                "max_txn": orig["max_txn"],
            }
            led._write_manifest()
            with led._thread_lock:
                led.conn.execute(
                    "INSERT OR REPLACE INTO meta(k,v) VALUES('label',?)",
                    (led.manifest["label"],))
                led.conn.execute(
                    "INSERT OR REPLACE INTO meta(k,v) VALUES('created_at',?)",
                    (str(now),))
        finally:
            led.close()
        return led.manifest

    def recover(self) -> int | None:
        """重开账：回放规范日志，截断半写尾批并重建物化状态。

        返回本次恢复时作废的残批起始偏移（没有残批则为 ``None``）。
        """
        if not os.path.isfile(self.wal_path):
            if os.path.isfile(self.original_path):
                orig = replay_committed(self.original_path)
                copy_prefix(self.original_path, self.wal_path,
                            orig["committed_len"])
            else:
                raise LedgerNotFound("补签会话数据不完整")

        replay = replay_committed(self.wal_path)
        if replay["torn"]:
            off = replay["torn_offset"]
            with open(self.wal_path, "r+b") as f:
                f.truncate(off)
                f.flush()
                os.fsync(f.fileno())
            self.recovered_torn_offset = off
            replay = replay_committed(self.wal_path)
        else:
            self.recovered_torn_offset = None

        self._load_manifest()
        if not self.base_records:
            # 没有 manifest 的兜底：当前全部记录都视为原日志前缀。
            self.base_records = replay["total_records"]
        self._init_schema()
        self._rebuild_state(replay)
        self.next_seq = replay["total_records"]
        self.next_txn = replay["max_txn"] + 1
        return self.recovered_torn_offset

    def _rebuild_state(self, replay: dict[str, Any]) -> None:
        """用回放结果重建 samples/reports/used_rids（幂等）。"""
        now = time.time()
        with self._thread_lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute("DELETE FROM samples")
                conn.execute("DELETE FROM reports")
                conn.execute("DELETE FROM used_rids")
                conn.executemany(
                    "INSERT INTO samples(sid,client,resistance,version)"
                    " VALUES(?,?,?,?)",
                    [(sid, client, resistance,
                      replay["versions"].get(sid, 1))
                     for sid, (client, resistance)
                     in replay["samples"].items()])
                for r in replay["reports"]:
                    origin = ("original" if r["seq"] < self.base_records
                              else "backfill")
                    cur = conn.execute(
                        "INSERT INTO reports(rid,sid,client,resistance,"
                        "origin,seq,txn,created_at) VALUES(?,?,?,?,?,?,?,?)",
                        (r["rid"], r["sid"], r["client"], r["resistance"],
                         origin, r["seq"], r["txn"], now))
                    conn.execute(
                        "INSERT OR IGNORE INTO used_rids(rid,report_id)"
                        " VALUES(?,?)", (r["rid"], cur.lastrowid))
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    # ---- 并发与追加 -----------------------------------------------------
    @contextmanager
    def _mutation(self):
        """序列化一次「校验 + 追加 WAL + 物化提交」的关键段。

        进程内用可重入锁，跨进程用 ``flock``；SQLite 的主键/唯一约束
        是最后一道防线。
        """
        self._thread_lock.acquire()
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
                self._thread_lock.release()

    def _append_committed_batch(self, records: list[tuple[int, bytes]]
                                ) -> tuple[int, int]:
        """把一个完整批次（业务记录 + 提交标记）追加到 ledger.jwal 并落盘。

        返回首条业务记录的 ``(seq, txn)``。批次要么完整落盘，要么在
        崩溃后被重开放恢复识别为残批截断。
        """
        txn = self.next_txn
        seq = self.next_seq
        chunks: list[bytes] = []
        first_seq = seq
        for rtype, payload in records:
            chunks.append(wal.build_record(rtype, payload, seq, txn))
            seq += 1
        chunks.append(wal.build_record(wal.TYPE_COMMIT, b"", seq, txn))
        seq += 1
        batch = b"".join(chunks)
        with open(self.wal_path, "ab") as f:
            view = memoryview(batch)
            while view:
                written = f.write(view)
                if not written:
                    raise OSError("JWAL 追加写入返回 0")
                view = view[written:]
            f.flush()
            os.fsync(f.fileno())
        self.next_seq = seq
        self.next_txn = txn + 1
        return first_seq, txn

    # ---- 查询与查看凭证 -------------------------------------------------
    def list_samples(self) -> list[dict[str, Any]]:
        with self._thread_lock:
            rows = self.conn.execute(
                "SELECT sid, client, resistance, version FROM samples"
                " ORDER BY sid").fetchall()
        return [dict(r) for r in rows]

    def get_sample(self, sid: int) -> dict[str, Any] | None:
        with self._thread_lock:
            row = self.conn.execute(
                "SELECT sid, client, resistance, version FROM samples"
                " WHERE sid=?", (sid,)).fetchone()
        return dict(row) if row else None

    def view_sample(self, sid_value: Any) -> dict[str, Any]:
        """查看样品：返回当前送检方/读数并签发绑定当前版本的查看凭证。"""
        sid = parse_sid(sid_value)
        sample = self.get_sample(sid)
        if sample is None:
            raise UnknownSample(f"账内没有样品号 {sid}，请先确认样品已入账")
        token = uuid.uuid4().hex
        with self._thread_lock:
            self.conn.execute(
                "INSERT INTO views(token,sid,version,created_at)"
                " VALUES(?,?,?,?)",
                (token, sid, sample["version"], time.time()))
        return {
            "sid": sid,
            "client": sample["client"],
            "resistance": sample["resistance"],
            "version": sample["version"],
            "view_token": token,
        }

    def list_reports(self, limit: int = 300) -> list[dict[str, Any]]:
        with self._thread_lock:
            rows = self.conn.execute(
                "SELECT rid, sid, client, resistance, origin, seq, txn,"
                " created_at FROM reports ORDER BY id DESC LIMIT ?",
                (limit,)).fetchall()
        return [dict(r) for r in rows]

    def counts(self) -> dict[str, int]:
        with self._thread_lock:
            s = self.conn.execute("SELECT COUNT(*) c FROM samples").fetchone()["c"]
            r = self.conn.execute("SELECT COUNT(*) c FROM reports").fetchone()["c"]
            b = self.conn.execute(
                "SELECT COUNT(*) c FROM reports WHERE origin='backfill'"
            ).fetchone()["c"]
            u = self.conn.execute("SELECT COUNT(*) c FROM used_rids").fetchone()["c"]
        return {"samples": s, "reports": r, "backfill_reports": b,
                "used_rids": u}

    def summary(self) -> dict[str, Any]:
        info = dict(self.manifest)
        info.update(self.counts())
        info["lid"] = self.lid
        info["recovered_torn_offset"] = self.recovered_torn_offset
        info["download_name"] = f"backfill-{self.lid[:8]}.jwal"
        return info

    # ---- 业务操作 -------------------------------------------------------
    def submit_retest(self, sid_value: Any, reading_value: Any,
                       client_value: Any = None) -> dict[str, Any]:
        """同事录入复测读数：追加一个已提交的样品批次，样品版本 +1。"""
        sid = parse_sid(sid_value)
        resistance = parse_reading(reading_value)
        client_override = normalize_client(client_value)

        with self._mutation() as conn:
            row = conn.execute(
                "SELECT client, version FROM samples WHERE sid=?",
                (sid,)).fetchone()
            if row is None:
                raise UnknownSample(
                    f"账内没有样品号 {sid}，不能为其录入复测读数")
            client = client_override or row["client"]
            try:
                payload = wal.pack_sample(sid, client, resistance)
            except ValueError as exc:
                raise InvalidInput(str(exc)) from exc
            self._append_committed_batch([(wal.TYPE_SAMPLE, payload)])
            new_version = row["version"] + 1
            conn.execute(
                "UPDATE samples SET client=?, resistance=?, version=?"
                " WHERE sid=?", (client, resistance, new_version, sid))
        return {"sid": sid, "client": client, "resistance": resistance,
                "version": new_version, "committed": True}

    def reject_signing(self, sid_value: Any = None, rid: Any = None,
                       reason: str = "") -> dict[str, Any]:
        """拒签：只留审计记录，不写 JWAL、不占用报告号。"""
        sid = None
        if sid_value not in (None, ""):
            sid = parse_sid(sid_value)
        rid_text = normalize_rid(rid) if rid not in (None, "") else None
        with self._thread_lock:
            cur = self.conn.execute(
                "INSERT INTO rejections(sid,rid,reason,created_at)"
                " VALUES(?,?,?,?)",
                (sid, rid_text, (reason or "").strip()[:200], time.time()))
            rej_id = cur.lastrowid
        return {"rejected": True, "id": rej_id, "sid": sid, "rid": rid_text}



    def sign(self, sid_value: Any, rid_value: Any,
             view_token: Any) -> dict[str, Any]:
        """检定员凭查看凭证签发补签报告。

        三道校验依次为：凭证有效且匹配样品、样品版本未变（查看后无
        复测提交，数值相同也不行）、报告号未在账内签过。
        """
        sid = parse_sid(sid_value)
        rid = normalize_rid(rid_value)
        if not isinstance(view_token, str) or not view_token.strip():
            raise BackfillError("缺少查看凭证：请先按样品号查看后再签发",
                                code="view_required", status=409)
        token = view_token.strip()

        with self._mutation() as conn:
            vrow = conn.execute(
                "SELECT version FROM views WHERE token=? AND sid=?",
                (token, sid)).fetchone()
            if vrow is None:
                raise BackfillError(
                    "查看凭证无效或已使用，请重新按样品号查看后再签发",
                    code="view_required", status=409)
            srow = conn.execute(
                "SELECT client, resistance, version FROM samples"
                " WHERE sid=?", (sid,)).fetchone()
            if srow is None:
                raise UnknownSample(f"账内没有样品号 {sid}")
            if vrow["version"] != srow["version"]:
                raise StaleView(
                    f"样品 {sid} 在您查看之后有新的复测读数提交"
                    "（即使数值相同也必须重新查看），请重新查看后再签发")
            dup = conn.execute(
                "SELECT 1 FROM used_rids WHERE rid=?", (rid,)).fetchone()
            if dup is not None:
                raise RidAlreadyUsed(
                    f"报告号 {rid} 已在账内签发过，不能重复使用")

            try:
                payload = wal.pack_issue(rid, sid)
            except ValueError as exc:
                raise InvalidInput(str(exc)) from exc
            issue_seq, txn = self._append_committed_batch(
                [(wal.TYPE_ISSUE, payload)])

            now = time.time()
            try:
                cur = conn.execute(
                    "INSERT INTO reports(rid,sid,client,resistance,origin,"
                    "seq,txn,created_at) VALUES(?,?,?,?,?,?,?,?)",
                    (rid, sid, srow["client"], srow["resistance"],
                     "backfill", issue_seq, txn, now))
                conn.execute(
                    "INSERT INTO used_rids(rid,report_id) VALUES(?,?)",
                    (rid, cur.lastrowid))
            except sqlite3.IntegrityError as exc:
                # 并发下另一签发已占号（SQLite 主键兜底）。
                raise RidAlreadyUsed(
                    f"报告号 {rid} 刚被另一签发占用，只能有一人签成"
                ) from exc
            # 凭证一次性使用，防止同一查看结果重复提交。
            conn.execute("DELETE FROM views WHERE token=?", (token,))

        return {
            "ok": True, "rid": rid, "sid": sid,
            "client": srow["client"],
            "resistance": srow["resistance"],
            "origin": "backfill", "seq": issue_seq, "txn": txn,
            "committed": True,
        }


# ---------------------------------------------------------------------------
# 进程内会话注册表（单进程服务；注册表保证同一目录只有一个 Ledger 句柄，
# 其内存中的 seq/txn 计数器与文件追加严格一致）
# ---------------------------------------------------------------------------

_REGISTRY: dict[str, Ledger] = {}
_REGISTRY_LOCK = threading.Lock()


def backfill_root(upload_root: str) -> str:
    root = os.path.join(upload_root, BACKFILL_DIRNAME)
    os.makedirs(root, exist_ok=True)
    return root


def _key(root: str, lid: str) -> str:
    return os.path.realpath(os.path.join(root, lid))


def get_ledger(root: str, lid: str) -> Ledger:
    """打开（或复用）一个补签会话，并执行崩溃恢复回放。"""
    valid_lid(lid)
    key = _key(root, lid)
    with _REGISTRY_LOCK:
        led = _REGISTRY.get(key)
        if led is None or led.closed:
            if not os.path.isdir(key):
                raise LedgerNotFound(f"补签会话不存在: {lid}")
            led = Ledger(key, lid)
            led.recover()
            _REGISTRY[key] = led
        return led


def evict_ledger(root: str, lid: str) -> None:
    """关闭并移除缓存句柄（删除会话或测试模拟重启时使用）。"""
    valid_lid(lid)
    key = _key(root, lid)
    with _REGISTRY_LOCK:
        led = _REGISTRY.pop(key, None)
    if led is not None:
        led.close()


def adopt_session(root: str, lid: str) -> Ledger:
    """登记一个刚由 ``Ledger.bootstrap`` 建好的会话（不再回放）。

    建账时已对原始日志做过完整回放与物化，文件与状态库一致，因此开账
    请求后直接把句柄放入注册表；后续请求复用，重启后的首次访问才走
    :meth:`Ledger.recover` 崩溃恢复。
    """
    valid_lid(lid)
    key = _key(root, lid)
    with _REGISTRY_LOCK:
        led = _REGISTRY.get(key)
        if led is None or led.closed:
            if not os.path.isdir(key):
                raise LedgerNotFound(f"补签会话不存在: {lid}")
            led = Ledger(key, lid)
            led._load_manifest()
            led._init_schema()
            led.base_records = int(led.manifest.get("base_records", 0))
            led.next_seq = led.base_records
            led.next_txn = int(led.manifest.get("max_txn", 0)) + 1
            led.recovered_torn_offset = None
            _REGISTRY[key] = led
        return led


def close_all_ledgers() -> None:
    with _REGISTRY_LOCK:
        ledgers = list(_REGISTRY.values())
        _REGISTRY.clear()
    for led in ledgers:
        led.close()


def list_ledgers(root: str) -> list[dict[str, Any]]:
    """列出 root 下已开账的补签会话（跳过暂存目录与无关目录）。"""
    if not os.path.isdir(root):
        return []
    out: list[dict[str, Any]] = []
    for name in os.listdir(root):
        if not LID_RE.match(name):
            continue
        manifest_path = os.path.join(root, name, "session.json")
        if not os.path.isfile(manifest_path):
            continue
        try:
            import json
            with open(manifest_path, encoding="utf-8") as f:
                info = json.load(f)
            db_path = os.path.join(root, name, "state.db")
            if os.path.isfile(db_path):
                conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
                try:
                    info["samples"] = conn.execute(
                        "SELECT COUNT(*) FROM samples").fetchone()[0]
                    info["reports"] = conn.execute(
                        "SELECT COUNT(*) FROM reports").fetchone()[0]
                    info["backfill_reports"] = conn.execute(
                        "SELECT COUNT(*) FROM reports WHERE origin='backfill'"
                    ).fetchone()[0]
                except sqlite3.Error:
                    pass
                finally:
                    conn.close()
            info["lid"] = name
            out.append(info)
        except (OSError, ValueError):
            continue
    out.sort(key=lambda x: x.get("created_at", 0), reverse=True)
    return out


def delete_ledger_dir(root: str, lid: str) -> None:
    valid_lid(lid)
    evict_ledger(root, lid)
    shutil.rmtree(os.path.join(root, lid), ignore_errors=True)
