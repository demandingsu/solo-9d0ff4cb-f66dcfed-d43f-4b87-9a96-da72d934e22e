"""补签页端到端自测（Flask 测试客户端，标准库 + Flask）。

覆盖任务的全部关键语义：

* 单台终端 JWAL 副本开账，原日志完整提交前缀逐字节保留、残批作废；
* 按样品号查看送检方/读数并签发；查看后该样品有复测（即使同值）必须
  重新查看；其他样品复测不影响本次补签；
* 拒签不占号；账内已签报告号不能复用；
* 两人同时用同一新号给不同样品签发，只有一人成功（多线程竞争）；
* 下载 JWAL 可被既有 reconstruct 复原出补签时确认的报告；
* 强停后重开：已确认复测/签发有效，半写尾批作废且其中号可继续使用；
* 与既有追查页/清理逻辑共存。
"""

import io
import json
import os
import re
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import wal  # noqa: E402
from app import backfill as bf  # noqa: E402
from app.reconstruct import analyze  # noqa: E402
from app.web import create_app  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SHIPPED_TORN_A = os.path.join(REPO_ROOT, "data", "torn", "terminal-A.jwal")


class WALBuilder:
    """逐记录拼一份 JWAL，可在任意批次处不提交形成残批。"""

    def __init__(self):
        self.buf = b""
        self.seq = 0
        self.txn = 0

    def begin(self):
        self.txn += 1

    def add(self, rtype, payload=b""):
        self.buf += wal.build_record(rtype, payload, self.seq, self.txn)
        self.seq += 1

    def sample(self, sid, client="华能计量所", resistance=100.0):
        self.add(wal.TYPE_SAMPLE, wal.pack_sample(sid, client, resistance))

    def issue(self, rid, sid):
        self.add(wal.TYPE_ISSUE, wal.pack_issue(rid, sid))

    def commit(self):
        self.add(wal.TYPE_COMMIT)

    def torn_offset(self):
        stats = wal.parse_wal(io.BytesIO(self.buf), lambda *a: None,
                              lambda *a: None)
        return stats["torn_offset"] if stats["torn"] else len(self.buf)


def parse_ledger_counters(path):
    """返回 (next_seq, max_txn)，用于在残批注入时使用正确序号。"""
    seen_txn = []

    def on_record(rtype, payload, txn_id, seq):
        seen_txn.append(txn_id)

    with open(path, "rb") as f:
        stats = wal.parse_wal(f, on_record, lambda tx: None)
    next_seq = (stats["sample_records"] + stats["issue_records"]
                + stats["commit_records"])
    return next_seq, max(seen_txn, default=0)


class TestBackfill(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="bf-test-")
        self.upload_root = os.path.join(self.tmp, "uploads")
        os.makedirs(self.upload_root, exist_ok=True)
        os.environ["WALPROBE_UPLOAD_DIR"] = self.upload_root
        self.app = create_app()
        self.client = self.app.test_client()
        self.root = os.path.join(self.upload_root, bf.BACKFILL_DIRNAME)

    def tearDown(self):
        bf.close_all_ledgers()
        os.environ.pop("WALPROBE_UPLOAD_DIR", None)

    # ---- 辅助 -----------------------------------------------------------
    def upload(self, builder, label="终端A副本", filename="terminal-A.jwal"):
        data = builder.buf if isinstance(builder, WALBuilder) else builder
        resp = self.client.post(
            "/backfill/ledgers",
            data={"label": label,
                  "wal_file": (io.BytesIO(data), filename)},
            content_type="multipart/form-data")
        self.assertEqual(resp.status_code, 302, resp.data.decode("utf-8", "replace"))
        lid = resp.headers["Location"].rstrip("/").split("/")[-1]
        self.assertRegex(lid, r"^[0-9a-f]{32}$")
        return lid, data

    def view_api(self, lid, sid):
        resp = self.client.get(f"/backfill/api/{lid}/samples/{sid}")
        self.assertEqual(resp.status_code, 200, resp.data)
        return resp.get_json()

    def sign_api(self, lid, sid, rid, token):
        return self.client.post(
            f"/backfill/api/{lid}/sign",
            json={"sid": sid, "rid": rid, "view_token": token})

    def reconstruct_download(self, lid):
        resp = self.client.get(f"/backfill/{lid}/download")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("attachment", resp.headers.get("Content-Disposition", ""))
        data = resp.data
        resp.close()
        out = os.path.join(self.tmp, f"download-{lid[:8]}.jwal")
        with open(out, "wb") as f:
            f.write(data)
        return data, out

    # ---- 页面与开账 -----------------------------------------------------
    def test_entry_pages_and_nav(self):
        resp = self.client.get("/backfill")
        self.assertEqual(resp.status_code, 200)
        html = resp.data.decode("utf-8")
        self.assertIn("补签页", html)
        self.assertIn('action="/backfill/ledgers"', html)

        home = self.client.get("/")
        self.assertEqual(home.status_code, 200)
        self.assertIn("/backfill", home.data.decode("utf-8"))

    def test_open_from_single_terminal_and_void_torn_tail(self):
        b = WALBuilder()
        b.begin(); b.sample(1, "华能计量所", 100.0); b.commit()
        b.begin(); b.issue("OLD-1", 1); b.commit()
        b.begin(); b.sample(2, "东方电器厂", 50.0); b.issue("TORN-RID", 2)
        torn_off = b.torn_offset()

        lid, data = self.upload(b)
        self.assertEqual(torn_off, len(data) - 120)  # 残批 120 字节

        resp = self.client.get(f"/backfill/{lid}")
        self.assertEqual(resp.status_code, 200)
        html = resp.data.decode("utf-8")
        self.assertIn("终端A副本", html)
        self.assertIn("半写尾批已作废", html)
        self.assertIn(str(torn_off), html)
        self.assertIn("OLD-1", html)

        state = self.client.get(f"/backfill/api/{lid}/state").get_json()["info"]
        self.assertTrue(state["original_torn"])
        self.assertEqual(state["original_torn_offset"], torn_off)
        self.assertEqual(state["voided_tail_bytes"], len(data) - torn_off)
        self.assertEqual(state["samples"], 1)  # 残批里的 sid=2 不入账
        self.assertEqual(state["reports"], 1)

        samples = self.client.get(f"/backfill/api/{lid}/samples").get_json()["samples"]
        self.assertEqual([s["sid"] for s in samples], [1])

    def test_empty_and_corrupt_uploads_rejected(self):
        resp = self.client.post("/backfill/ledgers", data={})
        self.assertEqual(resp.status_code, 400)

        corrupt = b"XXXX" + wal.build_record(wal.TYPE_COMMIT, b"", 0, 1)[4:]
        resp = self.client.post(
            "/backfill/ledgers",
            data={"wal_file": (io.BytesIO(corrupt), "bad.jwal")},
            content_type="multipart/form-data")
        self.assertEqual(resp.status_code, 400)
        self.assertIn("魔数错误", resp.data.decode("utf-8"))

    def test_unknown_lid_and_sid(self):
        self.assertEqual(self.client.get("/backfill/zzzz").status_code, 404)
        self.assertEqual(
            self.client.get("/backfill/api/zzzz/state").status_code, 404)

        b = WALBuilder()
        b.begin(); b.sample(1); b.commit()
        lid, _ = self.upload(b)
        resp = self.client.get(f"/backfill/api/{lid}/samples/999")
        self.assertEqual(resp.status_code, 404)
        self.assertEqual(resp.get_json()["code"], "unknown_sid")

        # HTML 查看未知样品：页面仍 200 并给出提示，不泄露签发表单
        page = self.client.get(f"/backfill/{lid}?sid=999")
        self.assertEqual(page.status_code, 200)
        self.assertIn("账内没有样品号 999", page.data.decode("utf-8"))
        self.assertNotIn('name="view_token"', page.data.decode("utf-8"))

    # ---- 查看版本守卫 ---------------------------------------------------
    def test_stale_view_after_same_value_retest_must_review(self):
        b = WALBuilder()
        b.begin(); b.sample(1, "华能计量所", 100.0); b.commit()
        lid, _ = self.upload(b)

        view = self.view_api(lid, 1)
        self.assertEqual(view["resistance"], 100.0)
        self.assertEqual(view["version"], 1)

        # 同事在另一窗口录入复测：数值与原来完全相同，版本仍 +1
        resp = self.client.post(f"/backfill/api/{lid}/retest",
                                json={"sid": 1, "resistance": 100.0})
        self.assertEqual(resp.status_code, 200, resp.data)
        self.assertEqual(resp.get_json()["version"], 2)

        # 旧凭证签发被拒（stale_view），且号未被占用
        resp = self.sign_api(lid, 1, "BF-STALE", view["view_token"])
        self.assertEqual(resp.status_code, 409)
        self.assertEqual(resp.get_json()["code"], "stale_view")
        state = self.client.get(f"/backfill/api/{lid}/state").get_json()["info"]
        self.assertEqual(state["backfill_reports"], 0)

        # 重新查看后用同一新号签发成功
        view2 = self.view_api(lid, 1)
        self.assertEqual(view2["version"], 2)
        resp = self.sign_api(lid, 1, "BF-STALE", view2["view_token"])
        self.assertEqual(resp.status_code, 200, resp.data)
        self.assertTrue(resp.get_json()["committed"])

        # 下载并复原：补签确认的报告内容为重新查看时的读数
        _raw, path = self.reconstruct_download(lid)
        with analyze([("补签账", path)]) as an:
            row = an.conn.execute(
                "SELECT client, resistance FROM reports WHERE rid='BF-STALE'"
            ).fetchone()
            self.assertIsNotNone(row)
            self.assertAlmostEqual(row[1], 100.0)

    def test_other_sample_retest_does_not_block_signing(self):
        b = WALBuilder()
        b.begin(); b.sample(1, "甲所", 100.0); b.commit()
        b.begin(); b.sample(2, "乙院", 200.0); b.commit()
        lid, _ = self.upload(b)

        view1 = self.view_api(lid, 1)
        resp = self.client.post(f"/backfill/api/{lid}/retest",
                                json={"sid": 2, "resistance": 205.0})
        self.assertEqual(resp.status_code, 200)
        # 样品 1 的版本未变，旧凭证仍可签发
        resp = self.sign_api(lid, 1, "BF-S1", view1["view_token"])
        self.assertEqual(resp.status_code, 200, resp.data)
        # 样品 2 的新值已入账
        s2 = self.view_api(lid, 2)
        self.assertAlmostEqual(s2["resistance"], 205.0)
        self.assertEqual(s2["version"], 2)

    def test_retest_requires_existing_sample_and_positive_reading(self):
        b = WALBuilder()
        b.begin(); b.sample(1); b.commit()
        lid, _ = self.upload(b)
        resp = self.client.post(f"/backfill/api/{lid}/retest",
                               json={"sid": 7, "resistance": 10})
        self.assertEqual(resp.status_code, 404)
        resp = self.client.post(f"/backfill/api/{lid}/retest",
                               json={"sid": 1, "resistance": -3})
        self.assertEqual(resp.status_code, 400)
        resp = self.client.post(f"/backfill/api/{lid}/retest",
                               json={"sid": "1", "resistance": "abc"})
        self.assertEqual(resp.status_code, 400)

    # ---- 报告号规则 -----------------------------------------------------
    def test_base_rid_cannot_be_reused(self):
        b = WALBuilder()
        b.begin(); b.sample(1, "华能计量所", 100.0); b.commit()
        b.begin(); b.issue("OLD-RID", 1); b.commit()
        lid, _ = self.upload(b)

        view = self.view_api(lid, 1)
        resp = self.sign_api(lid, 1, "OLD-RID", view["view_token"])
        self.assertEqual(resp.status_code, 409)
        self.assertEqual(resp.get_json()["code"], "rid_used")

    def test_reject_does_not_consume_rid(self):
        b = WALBuilder()
        b.begin(); b.sample(1); b.commit()
        lid, _ = self.upload(b)

        resp = self.client.post(f"/backfill/api/{lid}/reject",
                                json={"sid": 1, "rid": "REJ-RID",
                                      "reason": "数据待核"})
        self.assertEqual(resp.status_code, 200, resp.data)
        self.assertTrue(resp.get_json()["rejected"])

        state = self.client.get(f"/backfill/api/{lid}/state").get_json()["info"]
        self.assertEqual(state["reports"], 0)
        self.assertEqual(state["used_rids"], 0)

        view = self.view_api(lid, 1)
        resp = self.sign_api(lid, 1, "REJ-RID", view["view_token"])
        self.assertEqual(resp.status_code, 200, resp.data)

        # HTML 拒签按钮走表单也不占号（另一个新号）
        page = self.client.get(f"/backfill/{lid}?sid=1")
        token = re.search(r'name="view_token" value="([0-9a-f]{32})"',
                          page.data.decode()).group(1)
        resp = self.client.post(
            f"/backfill/{lid}/reject",
            data={"sid": "1", "rid": "REJ-HTML", "view_token": token},
            follow_redirects=False)
        self.assertEqual(resp.status_code, 302)
        self.assertIn("rejected=REJ-HTML", resp.headers["Location"])
        view2 = self.view_api(lid, 1)
        resp = self.sign_api(lid, 1, "REJ-HTML", view2["view_token"])
        self.assertEqual(resp.status_code, 200, resp.data)

    def test_invalid_rid_rejected(self):
        b = WALBuilder()
        b.begin(); b.sample(1); b.commit()
        lid, _ = self.upload(b)
        view = self.view_api(lid, 1)
        resp = self.sign_api(lid, 1, "   ", view["view_token"])
        self.assertEqual(resp.status_code, 400)
        long_rid = "报" * 20  # 60 UTF-8 字节，超过 20 字节上限
        resp = self.sign_api(lid, 1, long_rid, view["view_token"])
        self.assertEqual(resp.status_code, 400)

    # ---- 并发撞号 -------------------------------------------------------
    def test_concurrent_same_new_rid_different_samples_one_wins(self):
        b = WALBuilder()
        b.begin(); b.sample(1, "甲所", 100.0); b.commit()
        b.begin(); b.sample(2, "乙院", 200.0); b.commit()
        lid, _ = self.upload(b)

        barrier = threading.Barrier(8)
        outcomes = []
        olock = threading.Lock()

        def worker(i):
            client = self.app.test_client()  # 每线程独立客户端
            sid = (i % 2) + 1
            view = client.get(f"/backfill/api/{lid}/samples/{sid}").get_json()
            barrier.wait()
            resp = client.post(
                f"/backfill/api/{lid}/sign",
                json={"sid": sid, "rid": "RACE-NEW",
                      "view_token": view["view_token"]})
            with olock:
                outcomes.append((sid, resp.status_code,
                                 resp.get_json().get("code") if resp.is_json else None))

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(worker, range(8)))

        winners = [o for o in outcomes if o[1] == 200]
        losers = [o for o in outcomes if o[1] == 409]
        self.assertEqual(len(winners), 1, outcomes)
        self.assertEqual(len(losers), 7, outcomes)
        self.assertTrue(all(code == "rid_used" for _, _, code in losers))

        led = bf.get_ledger(self.root, lid)
        rows = led.conn.execute(
            "SELECT sid FROM reports WHERE rid='RACE-NEW'").fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(
            led.conn.execute("SELECT COUNT(*) c FROM used_rids WHERE rid='RACE-NEW'"
                             ).fetchone()["c"], 1)

    # ---- HTML 表单 + 下载 + 复原 ---------------------------------------
    def test_html_form_sign_download_and_reconstruct(self):
        b = WALBuilder()
        b.begin(); b.sample(1, "华能计量所", 100.0); b.commit()
        b.begin(); b.issue("OLD-1", 1); b.commit()
        b.begin(); b.sample(1, "华能计量所", 120.0); b.commit()
        b.begin(); b.sample(2, "东方电器厂", 50.0); b.issue("TORN-RID", 2)
        torn_off = b.torn_offset()
        lid, data = self.upload(b)

        page = self.client.get(f"/backfill/{lid}?sid=1")
        self.assertEqual(page.status_code, 200)
        html = page.data.decode("utf-8")
        self.assertIn("华能计量所", html)
        self.assertIn("120.00", html)
        token = re.search(r'name="view_token" value="([0-9a-f]{32})"', html).group(1)

        resp = self.client.post(
            f"/backfill/{lid}/sign",
            data={"sid": "1", "rid": "BF-HTML-1", "view_token": token},
            follow_redirects=False)
        self.assertEqual(resp.status_code, 302)
        self.assertIn("signed=BF-HTML-1", resp.headers["Location"])

        raw, path = self.reconstruct_download(lid)
        # 下载日志开头逐字节保留原日志的完整提交前缀
        self.assertEqual(raw[:torn_off], data[:torn_off])
        # 残批字节不在前缀内，且残批签发从未生效
        self.assertNotIn(b"TORN-RID", raw[:torn_off])

        with analyze([("补签账", path)]) as an:
            rids = {r[0] for r in an.conn.execute("SELECT rid FROM reports")}
            self.assertEqual(rids, {"OLD-1", "BF-HTML-1"})
            old = an.conn.execute(
                "SELECT client,resistance FROM reports WHERE rid='OLD-1'"
            ).fetchone()
            new = an.conn.execute(
                "SELECT client,resistance FROM reports WHERE rid='BF-HTML-1'"
            ).fetchone()
            # OLD-1 取自其签发提交时刻（读数 100），不受后续更正影响
            self.assertAlmostEqual(old[1], 100.0)
            # 补签确认时的台账读数是最近一次完整更正后的 120
            self.assertAlmostEqual(new[1], 120.0)
            self.assertEqual(new[0], "华能计量所")

    def test_download_after_multiple_sessions_and_listing(self):
        b1 = WALBuilder(); b1.begin(); b1.sample(1); b1.commit()
        lid1, _ = self.upload(b1, label="会话一")
        b2 = WALBuilder(); b2.begin(); b2.sample(1, "另一家", 9.0); b2.commit()
        lid2, _ = self.upload(b2, label="会话二")
        listing = self.client.get("/backfill").data.decode("utf-8")
        self.assertIn("会话一", listing)
        self.assertIn("会话二", listing)
        self.assertIn(lid1[:8], listing)
        self.assertIn(lid2[:8], listing)

    def test_delete_session(self):
        b = WALBuilder(); b.begin(); b.sample(1); b.commit()
        lid, _ = self.upload(b)
        resp = self.client.post(f"/backfill/{lid}/delete",
                                follow_redirects=False)
        self.assertEqual(resp.status_code, 302)
        self.assertFalse(os.path.isdir(os.path.join(self.root, lid)))
        self.assertEqual(self.client.get(f"/backfill/{lid}").status_code, 404)

    # ---- 强停 / 半写尾批恢复 -------------------------------------------
    def test_kill_restart_recovery_voids_half_tail_and_frees_rid(self):
        b = WALBuilder()
        b.begin(); b.sample(1, "华能计量所", 100.0); b.commit()
        lid, _ = self.upload(b)

        # 已确认的复测与签发
        self.client.post(f"/backfill/api/{lid}/retest",
                         json={"sid": 1, "resistance": 130.0})
        view = self.view_api(lid, 1)
        resp = self.sign_api(lid, 1, "CONF-1", view["view_token"])
        self.assertEqual(resp.status_code, 200, resp.data)

        # 模拟服务强停：丢弃进程内句柄（等价于重启后首次访问）
        bf.evict_ledger(self.root, lid)

        # 写入途中强停留下的半写尾批：一条序号正确但 payload 半截的签发记录
        wal_path = os.path.join(self.root, lid, "ledger.jwal")
        next_seq, max_txn = parse_ledger_counters(wal_path)
        partial = wal.build_record(
            wal.TYPE_ISSUE, wal.pack_issue("HALF-RID", 1),
            next_seq, max_txn + 1)
        size_before = os.path.getsize(wal_path)
        with open(wal_path, "ab") as f:
            f.write(partial[:31])
            f.flush()
            os.fsync(f.fileno())

        # 重启后访问：自动截断残批并重建状态
        state = self.client.get(f"/backfill/api/{lid}/state").get_json()["info"]
        self.assertEqual(state["recovered_torn_offset"], size_before)
        rids = [r["rid"] for r in
                self.client.get(f"/backfill/api/{lid}/state").get_json()["reports"]]
        self.assertIn("CONF-1", rids)          # 已确认签发仍有效
        self.assertNotIn("HALF-RID", rids)    # 半写尾批作废
        self.assertNotIn("HALF-RID", rids)

        # 残批中尚未签成的号可以继续用于补签
        view = self.view_api(lid, 1)
        self.assertEqual(view["version"], 2)  # 初始 1 + 一次复测
        resp = self.sign_api(lid, 1, "HALF-RID", view["view_token"])
        self.assertEqual(resp.status_code, 200, resp.data)

        # 再次“重启”：无残批，全部确认结果持久
        bf.evict_ledger(self.root, lid)
        state = self.client.get(f"/backfill/api/{lid}/state").get_json()["info"]
        self.assertIsNone(state["recovered_torn_offset"])
        rids = [r["rid"] for r in
                self.client.get(f"/backfill/api/{lid}/state").get_json()["reports"]]
        self.assertIn("CONF-1", rids)
        self.assertIn("HALF-RID", rids)

        _raw, path = self.reconstruct_download(lid)
        with analyze([("恢复账", path)]) as an:
            got = {r[0]: r[1] for r in an.conn.execute(
                "SELECT rid, resistance FROM reports")}
            self.assertAlmostEqual(got["CONF-1"], 130.0)
            self.assertAlmostEqual(got["HALF-RID"], 130.0)

    # ---- 与追查页共存 ---------------------------------------------------
    def test_purge_of_old_cases_does_not_touch_backfill(self):
        b = WALBuilder()
        b.begin(); b.sample(1); b.commit()
        lid, _ = self.upload(b)

        # 走一次追查页开案（会触发 _purge_old_cases），用最小合法对
        a = WALBuilder(); a.begin(); a.sample(1); a.commit()
        cpath = os.path.join(self.tmp, "a.jwal")
        with open(cpath, "wb") as f:
            f.write(a.buf)
        with open(cpath, "rb") as fa:
            resp = self.client.post(
                "/cases",
                data={"labels": ["A", "B"],
                      "wal_files": [(fa, "a.jwal"),
                                    (io.BytesIO(a.buf), "b.jwal")]},
                content_type="multipart/form-data")
        self.assertEqual(resp.status_code, 302, resp.data.decode("utf-8", "replace"))
        self.assertTrue(os.path.isdir(os.path.join(self.root, lid)))
        self.assertEqual(self.client.get(f"/backfill/{lid}").status_code, 200)

    # ---- 随仓 64MiB 真实日志 -------------------------------------------
    @unittest.skipUnless(os.path.isfile(SHIPPED_TORN_A),
                         "随仓 data/torn/terminal-A.jwal 不存在")
    def test_shipped_64m_torn_log_open_sign_download(self):
        with open(SHIPPED_TORN_A, "rb") as f:
            original = f.read()
        stats = wal.parse_wal(io.BytesIO(original), lambda *a: None,
                              lambda *a: None)
        torn_off = stats["torn_offset"]
        self.assertIsNotNone(torn_off)

        resp = self.client.post(
            "/backfill/ledgers",
            data={"label": "随仓断尾终端",
                  "wal_file": (io.BytesIO(original), "terminal-A.jwal")},
            content_type="multipart/form-data")
        self.assertEqual(resp.status_code, 302, resp.data.decode("utf-8", "replace"))
        lid = resp.headers["Location"].rstrip("/").split("/")[-1]

        state = self.client.get(f"/backfill/api/{lid}/state").get_json()["info"]
        self.assertEqual(state["samples"], 2000)
        self.assertEqual(state["reports"], 40)
        self.assertEqual(state["original_torn_offset"], torn_off)

        view = self.view_api(lid, 1)
        resp = self.sign_api(lid, 1, "BF-SHIPPED-1", view["view_token"])
        self.assertEqual(resp.status_code, 200, resp.data)

        raw, path = self.reconstruct_download(lid)
        self.assertEqual(raw[:torn_off], original[:torn_off])
        with analyze([("随仓账", path)]) as an:
            total = an.conn.execute("SELECT COUNT(*) FROM reports").fetchone()[0]
            self.assertEqual(total, 41)
            row = an.conn.execute(
                "SELECT client,resistance FROM reports WHERE rid='BF-SHIPPED-1'"
            ).fetchone()
            self.assertIsNotNone(row)
            self.assertAlmostEqual(row[1], view["resistance"])
            self.assertEqual(row[0], view["client"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
