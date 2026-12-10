"""Flask 端到端自测：上传 -> 复原 -> 页面展示 -> 删除。"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import wal  # noqa: E402
from app.web import create_app  # noqa: E402


class WALBuilder:
    def __init__(self):
        self.buf = b""
        self.seq = 0
        self.txn = 0

    def begin(self):
        self.txn += 1

    def add(self, rtype, payload=b""):
        self.buf += wal.build_record(rtype, payload, self.seq, self.txn)
        self.seq += 1

    def sample(self, sid, client="送检方", resistance=100.0):
        self.add(wal.TYPE_SAMPLE, wal.pack_sample(sid, client, resistance))

    def issue(self, rid, sid):
        self.add(wal.TYPE_ISSUE, wal.pack_issue(rid, sid))

    def commit(self):
        self.add(wal.TYPE_COMMIT)


def build_pair(tmp: str):
    a = WALBuilder()
    a.begin(); a.sample(1, "华能计量所", 100.0); a.commit()
    a.begin(); a.issue("R1", 1); a.commit()                          # 同号同内容
    a.begin(); a.sample(1, "华能计量所", 120.0); a.issue("R2", 1); a.commit()
    a.begin(); a.sample(2, resistance=50.0); a.issue("R3", 2)       # 残批

    b = WALBuilder()
    b.begin(); b.sample(1, "华能计量所", 100.0); b.commit()
    b.begin(); b.issue("R1", 1); b.commit()
    b.begin(); b.sample(1, "南方电科院", 250.0); b.issue("R2", 1); b.commit()
    b.begin(); b.sample(2, resistance=77.0); b.issue("R3", 2)

    pa, pb = os.path.join(tmp, "a.jwal"), os.path.join(tmp, "b.jwal")
    open(pa, "wb").write(a.buf)
    open(pb, "wb").write(b.buf)
    return pa, pb


class TestWeb(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.upload_root = os.path.join(self.tmp, "uploads")
        os.environ["WALPROBE_UPLOAD_DIR"] = self.upload_root
        self.app = create_app()
        self.client = self.app.test_client()

    def tearDown(self):
        os.environ.pop("WALPROBE_UPLOAD_DIR", None)

    def test_index_renders(self):
        resp = self.client.get("/")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("上传两台终端".encode(), resp.data)

    def test_full_flow(self):
        pa, pb = build_pair(self.tmp)
        with open(pa, "rb") as fa, open(pb, "rb") as fb:
            resp = self.client.post(
                "/cases",
                data={
                    "labels": ["终端A", "终端B"],
                    "wal_files": [(fa, "a.jwal"), (fb, "b.jwal")],
                },
                content_type="multipart/form-data",
                follow_redirects=True,
            )
        self.assertEqual(resp.status_code, 200)
        html = resp.data.decode("utf-8")
        # 同号异内容：R2 的两侧读数都出现
        self.assertIn("R2", html)
        self.assertIn("120.00", html)
        self.assertIn("250.00", html)
        self.assertIn("南方电科院", html)
        # 同号同内容：R1 只出现一次且注明双来源
        self.assertEqual(html.count(">R1<"), 1)
        self.assertIn("终端A、终端B", html)
        # 残批偏移展示
        self.assertIn("残批，起始偏移", html)
        # 残批的 R3 不应被复原
        self.assertNotIn("R3", html)

        # 分页接口可用（数据量小，只有 1 页）
        self.assertIn("第 1 / 1 页", html)

        # 删除
        case_id = [n for n in os.listdir(self.upload_root) if len(n) == 32][0]
        resp = self.client.post(f"/cases/{case_id}/delete", follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        self.assertFalse(os.path.exists(os.path.join(self.upload_root, case_id)))

    def test_rejects_single_file(self):
        pa, _ = build_pair(self.tmp)
        with open(pa, "rb") as fa:
            resp = self.client.post(
                "/cases",
                data={"labels": ["终端A"],
                      "wal_files": [(fa, "a.jwal")]},
                content_type="multipart/form-data",
            )
        self.assertEqual(resp.status_code, 400)

    def test_rejects_corrupt_wal(self):
        good = wal.build_record(wal.TYPE_COMMIT, b"", 0, 1)
        corrupt = os.path.join(self.tmp, "c.jwal")
        open(corrupt, "wb").write(b"XXXX" + good[4:])
        pa, _ = build_pair(self.tmp)
        with open(pa, "rb") as fa, open(corrupt, "rb") as fc:
            resp = self.client.post(
                "/cases",
                data={"labels": ["终端A", "终端B"],
                      "wal_files": [(fa, "a.jwal"), (fc, "c.jwal")]},
                content_type="multipart/form-data",
            )
        self.assertEqual(resp.status_code, 400)
        self.assertIn("魔数错误".encode(), resp.data)

    def test_unknown_case_404_and_path_guarded(self):
        resp = self.client.get("/cases/zzzz")
        self.assertEqual(resp.status_code, 404)
        resp = self.client.get("/cases/../etc")
        self.assertIn(resp.status_code, (404, 308))


if __name__ == "__main__":
    unittest.main(verbosity=2)
