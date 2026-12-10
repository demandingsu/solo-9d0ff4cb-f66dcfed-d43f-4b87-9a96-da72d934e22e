"""Flask 追查页：上传两台终端的 WAL，复原并比对撞号报告。"""

from __future__ import annotations

import os
import re
import shutil
import time
import uuid

from flask import (
    Flask, abort, redirect, render_template, request, url_for,
)

from .reconstruct import ReconstructError, analyze
from .wal import WALFormatError
from .backfill_web import bp as backfill_bp

MAX_CONTENT_LENGTH = 200 * 1024 * 1024  # 单文件上限 200 MiB
CASE_TTL_SECONDS = 24 * 3600
CASE_ID_RE = re.compile(r"^[0-9a-f]{32}$")


def create_app() -> Flask:
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = MAX_CONTENT_LENGTH

    @app.template_filter("dt")
    def _format_epoch(value):
        import datetime as _dt
        try:
            return _dt.datetime.fromtimestamp(float(value)).strftime(
                "%Y-%m-%d %H:%M:%S")
        except (TypeError, ValueError, OSError):
            return "—"

    upload_root = os.environ.get(
        "WALPROBE_UPLOAD_DIR", os.path.join(os.getcwd(), "uploads")
    )
    os.makedirs(upload_root, exist_ok=True)
    app.config["UPLOAD_ROOT"] = upload_root
    app.register_blueprint(backfill_bp)

    @app.get("/buqian")
    @app.get("/supplement")
    def backfill_alias():
        return redirect(url_for("backfill.index"))

    def _case_dir(case_id: str) -> str:
        # uuid4 hex 只含十六进制字符，杜绝路径穿越
        if not case_id or not all(ch in "0123456789abcdef" for ch in case_id):
            abort(404)
        path = os.path.join(upload_root, case_id)
        if not os.path.isdir(path):
            abort(404)
        return path

    def _purge_old_cases() -> None:
        now = time.time()
        for name in os.listdir(upload_root):
            # 只清理追查页的 32 位 hex 会话目录；补签根目录 backfill/
            # 及其会话由补签蓝图自行管理，绝不在此删除。
            if not CASE_ID_RE.match(name):
                continue
            path = os.path.join(upload_root, name)
            if os.path.isdir(path) and now - os.path.getmtime(path) > CASE_TTL_SECONDS:
                shutil.rmtree(path, ignore_errors=True)

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.post("/cases")
    def create_case():
        _purge_old_cases()
        files = request.files.getlist("wal_files")
        labels = request.form.getlist("labels")
        if len(files) < 2:
            return render_template(
                "error.html",
                message="请至少选择两台终端的 WAL 文件（两份日志）。",
            ), 400

        case_id = uuid.uuid4().hex
        case_dir = os.path.join(upload_root, case_id)
        work_dir = os.path.join(case_dir, "work")
        os.makedirs(work_dir)

        saved = []
        seen_labels = set()
        try:
            for idx, f in enumerate(files[:2]):  # 需求固定为一对日志
                if not f.filename:
                    raise ValueError("存在未选择的文件。")
                label = (labels[idx].strip() if idx < len(labels) and labels[idx]
                         else f"终端{chr(65 + idx)}")
                if label in seen_labels:
                    label = f"{label}-{idx + 1}"
                seen_labels.add(label)
                safe_name = f"input-{idx + 1}.jwal"
                dest = os.path.join(case_dir, safe_name)
                f.save(dest)
                saved.append((label, dest))

            db_path = os.path.join(work_dir, "reports.db")
            result = analyze(saved, persist_path=db_path)
        except (WALFormatError, ReconstructError, ValueError, OSError) as exc:
            shutil.rmtree(case_dir, ignore_errors=True)
            return render_template("error.html", message=str(exc)), 400
        except Exception:  # pragma: no cover - 兜底，避免半成品目录残留
            shutil.rmtree(case_dir, ignore_errors=True)
            raise

        # 分析结果句柄只在单次请求内使用；详情页读取落盘的库与元数据
        import json as _json
        manifest = {
            "created_at": time.time(),
            "terminals": [
                {
                    "label": t.label,
                    "file": f"input-{idx + 1}.jwal",
                    "file_size": t.file_size,
                    "sample_records": t.sample_records,
                    "issue_records": t.issue_records,
                    "applied_issues": t.applied_issues,
                    "committed_batches": t.committed_batches,
                    "bytes_read": t.bytes_read,
                    "torn": t.torn,
                    "torn_offset": t.torn_offset,
                }
                for idx, t in enumerate(result.terminals)
            ],
        }
        with open(os.path.join(case_dir, "manifest.json"), "w",
                  encoding="utf-8") as f:
            _json.dump(manifest, f, ensure_ascii=False, indent=2)
        result.close()
        return redirect(url_for("view_case", case_id=case_id))

    @app.get("/cases/<case_id>")
    def view_case(case_id: str):
        import json as _json
        import sqlite3

        case_dir = _case_dir(case_id)
        work_dir = os.path.join(case_dir, "work")
        db_files = [n for n in os.listdir(work_dir) if n.endswith(".db")]
        manifest_path = os.path.join(case_dir, "manifest.json")
        if len(db_files) != 1 or not os.path.isfile(manifest_path):
            abort(404)
        with open(manifest_path, encoding="utf-8") as f:
            manifest = _json.load(f)
        conn = sqlite3.connect(os.path.join(work_dir, db_files[0]))
        try:
            conn.row_factory = sqlite3.Row
            totals = conn.execute(
                """
                SELECT COUNT(*) AS total, COUNT(DISTINCT rid) AS distinct_rids,
                       SUM(CASE WHEN k > 1 THEN 1 ELSE 0 END) AS conflict_rids,
                       SUM(CASE WHEN n > 1 AND k = 1 THEN 1 ELSE 0 END) AS same_rids
                FROM (
                    SELECT rid, COUNT(*) AS n,
                           COUNT(DISTINCT sid || '|' || client || '|'
                                              || CAST(resistance AS TEXT)) AS k
                    FROM reports GROUP BY rid
                )
                """
            ).fetchone()
            conflict_rids = [r[0] for r in conn.execute(
                """
                SELECT rid FROM (
                    SELECT rid,
                           COUNT(DISTINCT sid || '|' || client || '|'
                                                  || CAST(resistance AS TEXT)) AS k
                    FROM reports GROUP BY rid
                ) WHERE k > 1 ORDER BY rid
                """
            )]
            conflicts = []
            for rid in conflict_rids:
                rows = [dict(r) for r in conn.execute(
                    "SELECT terminal, sid, client, resistance FROM reports "
                    "WHERE rid = ? ORDER BY terminal", (rid,))]
                conflicts.append({"rid": rid, "rows": rows})

            page = max(1, request.args.get("page", 1, type=int))
            page_size = 50
            same_rids = [r[0] for r in conn.execute(
                """
                SELECT rid FROM (
                    SELECT rid, COUNT(*) AS n,
                           COUNT(DISTINCT sid || '|' || client || '|'
                                                  || CAST(resistance AS TEXT)) AS k
                    FROM reports GROUP BY rid
                ) WHERE n > 1 AND k = 1 ORDER BY rid
                """
            )]
            total_pages = max(1, (len(same_rids) + page_size - 1) // page_size)
            page = min(page, total_pages)
            identical = []
            for rid in same_rids[(page - 1) * page_size:page * page_size]:
                row = conn.execute(
                    "SELECT sid, client, resistance FROM reports WHERE rid = ? LIMIT 1",
                    (rid,)).fetchone()
                sources = [r[0] for r in conn.execute(
                    "SELECT DISTINCT terminal FROM reports WHERE rid = ? "
                    "ORDER BY terminal", (rid,))]
                identical.append({
                    "rid": rid, "row": dict(row), "sources": sources,
                })
        finally:
            conn.close()

        return render_template(
            "case.html",
            totals=dict(totals),
            conflicts=conflicts,
            identical=identical,
            page=page,
            total_pages=total_pages,
            terminals=manifest["terminals"],
        )

    @app.post("/cases/<case_id>/delete")
    def delete_case(case_id: str):
        case_dir = _case_dir(case_id)
        shutil.rmtree(case_dir, ignore_errors=True)
        return redirect(url_for("index"))

    @app.errorhandler(413)
    def too_large(_exc):
        return render_template(
            "error.html",
            message=f"上传文件超过上限 {MAX_CONTENT_LENGTH // (1024 * 1024)} MiB。",
        ), 413

    return app
