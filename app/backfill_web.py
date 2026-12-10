"""补签页 Flask 蓝图：单台终端 JWAL 副本开账、查看、复测、签发、下载。

页面路由（表单 + PRG）与 JSON API 共用 :mod:`app.backfill` 引擎：

* ``GET  /backfill``                       补签入口与已有会话列表
* ``POST /backfill/ledgers``               上传单份 JWAL 开账
* ``GET  /backfill/<lid>``                 补签工作台（``?sid=`` 即查看）
* ``POST /backfill/<lid>/retest``          录入复测读数（表单）
* ``POST /backfill/<lid>/sign``            填报告号签发（表单）
* ``POST /backfill/<lid>/reject``          拒签（不占号）
* ``GET  /backfill/<lid>/download``        下载追加后的 JWAL
* ``POST /backfill/<lid>/delete``          删除会话
* ``GET  /backfill/api/<lid>/state``       会话状态 JSON
* ``GET  /backfill/api/<lid>/samples``     全部在档样品 JSON
* ``GET  /backfill/api/<lid>/samples/<sid>`` 查看样品（签发凭证）JSON
* ``POST /backfill/api/<lid>/retest``      复测 JSON
* ``POST /backfill/api/<lid>/sign``        签发 JSON
* ``POST /backfill/api/<lid>/reject``      拒签 JSON
"""

from __future__ import annotations

import os
import shutil

from flask import (
    Blueprint, current_app, jsonify, redirect, render_template, request,
    send_file, url_for,
)

from . import backfill as bf
from .reconstruct import ReconstructError
from .wal import WALFormatError

bp = Blueprint("backfill", __name__, url_prefix="/backfill")


def _root() -> str:
    return bf.backfill_root(current_app.config["UPLOAD_ROOT"])


def _ledger(lid: str) -> bf.Ledger:
    return bf.get_ledger(_root(), lid)


def _want_json() -> bool:
    if request.path.startswith("/backfill/api/"):
        return True
    if request.is_json:
        return True
    accept = request.headers.get("Accept", "")
    return "application/json" in accept and "text/html" not in accept


def _payload() -> dict:
    data = request.get_json(silent=True)
    if isinstance(data, dict):
        return data
    return request.form


def _error_response(exc: Exception):
    if isinstance(exc, bf.BackfillError):
        if _want_json():
            return jsonify({"ok": False, "code": exc.code,
                            "message": str(exc)}), exc.status
        return render_template("error.html", message=str(exc)), exc.status
    if isinstance(exc, (WALFormatError, ReconstructError, ValueError, OSError)):
        message = f"JWAL 无法开账/处理：{exc}"
        if _want_json():
            return jsonify({"ok": False, "code": "bad_jwal",
                            "message": message}), 400
        return render_template("error.html", message=message), 400
    raise exc


@bp.errorhandler(bf.BackfillError)
def _handle_backfill_error(exc: bf.BackfillError):
    if _want_json():
        return jsonify({"ok": False, "code": exc.code,
                        "message": str(exc)}), exc.status
    return render_template("error.html", message=str(exc)), exc.status


@bp.errorhandler(WALFormatError)
@bp.errorhandler(ReconstructError)
def _handle_wal_error(exc):
    message = f"JWAL 结构或内容损坏：{exc}"
    if _want_json():
        return jsonify({"ok": False, "code": "bad_jwal",
                        "message": message}), 400
    return render_template("error.html", message=message), 400


# ---------------------------------------------------------------------------
# 入口与开账
# ---------------------------------------------------------------------------

@bp.get("")
@bp.get("/")
def index():
    root = _root()
    ledgers = bf.list_ledgers(root)
    return render_template("backfill/index.html", ledgers=ledgers)


@bp.post("/ledgers")
def create_ledger():
    # 兼容表单字段名 wal_file / wal_files，以及任意单文件字段。
    f = (request.files.get("wal_file")
         or request.files.get("wal_files"))
    if f is None and request.files:
        f = next(iter(request.files.values()))
    if f is None or not f.filename:
        return render_template(
            "error.html",
            message="请选择单台检定终端的一份 JWAL 副本（只能上传一份）。"), 400

    label = (request.form.get("label") or "").strip()
    root = _root()
    lid = bf.new_session_id()
    staging = os.path.join(root, f".staging-{lid}")
    os.makedirs(staging, exist_ok=True)
    original_dest = os.path.join(staging, "original.jwal")
    try:
        f.save(original_dest)
        bf.Ledger.bootstrap(staging, lid, label)
        final_dir = os.path.join(root, lid)
        os.rename(staging, final_dir)
        # 预热进程内句柄：建账回放的结果与文件一致，无需再跑一次恢复。
        bf.adopt_session(root, lid)
    except (WALFormatError, ReconstructError, bf.BackfillError,
            ValueError, OSError) as exc:
        shutil.rmtree(staging, ignore_errors=True)
        return _error_response(exc)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise

    return redirect(url_for("backfill.workbench", lid=lid))


# ---------------------------------------------------------------------------
# 工作台（HTML）
# ---------------------------------------------------------------------------

def _render_workbench(led: bf.Ledger, *, sample=None, view_error=None,
                      notice=None, notice_kind="ok", error=None,
                      form_sid="", form_rid="", stale_sid=None,
                      status=200):
    return render_template(
        "backfill/workbench.html",
        led=led,
        info=led.summary(),
        reports=led.list_reports(300),
        sample=sample,
        view_error=view_error,
        notice=notice,
        notice_kind=notice_kind,
        error=error,
        form_sid=form_sid,
        form_rid=form_rid,
        stale_sid=stale_sid,
        status=status,
    ), status


@bp.get("/<lid>")
def workbench(lid: str):
    led = _ledger(lid)
    sid_raw = (request.args.get("sid") or "").strip()
    sample = None
    view_error = None
    if sid_raw:
        try:
            sample = led.view_sample(sid_raw)
        except bf.BackfillError as exc:
            view_error = str(exc)
            if exc.code == "unknown_sid":
                sample = None

    notice = None
    kind = "ok"
    if request.args.get("updated"):
        notice = f"样品 {request.args.get('updated')} 的复测读数已提交并写入 JWAL，台账版本已更新。"
        kind = "ok"
    elif request.args.get("signed"):
        notice = f"报告号 {request.args.get('signed')} 补签成功，已写入 JWAL 提交批次。"
        kind = "ok"
    elif request.args.get("rejected"):
        notice = (f"已拒签报告号 {request.args.get('rejected') or ''}；"
                  "拒签不占号，该报告号仍可用于补签。")
        kind = "warn"
    return _render_workbench(led, sample=sample, view_error=view_error,
                             notice=notice, notice_kind=kind)


@bp.post("/<lid>/retest")
def retest(lid: str):
    led = _ledger(lid)
    data = _payload()
    try:
        result = led.submit_retest(
            data.get("sid"), data.get("resistance"), data.get("client"))
    except bf.BackfillError as exc:
        if _want_json():
            return jsonify({"ok": False, "code": exc.code,
                            "message": str(exc)}), exc.status
        return _render_workbench(led, error=str(exc),
                                 form_sid=str(data.get("sid") or ""),
                                 status=exc.status)
    if _want_json():
        return jsonify({"ok": True, **result})
    return redirect(url_for("backfill.workbench", lid=lid,
                            sid=result["sid"], updated=result["sid"]))


@bp.post("/<lid>/sign")
def sign(lid: str):
    led = _ledger(lid)
    data = _payload()
    try:
        result = led.sign(data.get("sid"), data.get("rid"),
                          data.get("view_token"))
    except bf.BackfillError as exc:
        if _want_json():
            return jsonify({"ok": False, "code": exc.code,
                            "message": str(exc)}), exc.status
        stale_sid = (str(data.get("sid") or "")
                     if exc.code == "stale_view" else None)
        return _render_workbench(
            led, error=str(exc),
            form_sid=str(data.get("sid") or ""),
            form_rid=str(data.get("rid") or ""),
            stale_sid=stale_sid, status=exc.status)
    if _want_json():
        return jsonify({"ok": True, **result})
    return redirect(url_for("backfill.workbench", lid=lid,
                             signed=result["rid"]))


@bp.post("/<lid>/reject")
def reject(lid: str):
    led = _ledger(lid)
    data = _payload()
    try:
        result = led.reject_signing(data.get("sid"), data.get("rid"),
                                    data.get("reason") or "")
    except bf.BackfillError as exc:
        if _want_json():
            return jsonify({"ok": False, "code": exc.code,
                            "message": str(exc)}), exc.status
        return _render_workbench(led, error=str(exc),
                                 form_sid=str(data.get("sid") or ""),
                                 form_rid=str(data.get("rid") or ""),
                                 status=exc.status)
    if _want_json():
        return jsonify({"ok": True, **result})
    rid = result.get("rid") or ""
    return redirect(url_for("backfill.workbench", lid=lid, rejected=rid))


@bp.get("/<lid>/download")
def download(lid: str):
    led = _ledger(lid)
    return send_file(
        led.wal_path, as_attachment=True,
        download_name=led.summary()["download_name"],
        mimetype="application/octet-stream")


@bp.post("/<lid>/delete")
def delete(lid: str):
    root = _root()
    bf.delete_ledger_dir(root, lid)
    return redirect(url_for("backfill.index"))


# ---------------------------------------------------------------------------
# JSON API
# ---------------------------------------------------------------------------

@bp.get("/api/<lid>/state")
def api_state(lid: str):
    led = _ledger(lid)
    return jsonify({"ok": True, "info": led.summary(),
                    "reports": led.list_reports(500)})


@bp.get("/api/<lid>/samples")
def api_samples(lid: str):
    led = _ledger(lid)
    return jsonify({"ok": True, "samples": led.list_samples()})


@bp.get("/api/<lid>/samples/<int:sid>")
def api_view_sample(lid: str, sid: int):
    led = _ledger(lid)
    try:
        view = led.view_sample(sid)
    except bf.BackfillError as exc:
        return jsonify({"ok": False, "code": exc.code,
                        "message": str(exc)}), exc.status
    return jsonify({"ok": True, **view})


@bp.post("/api/<lid>/retest")
def api_retest(lid: str):
    return retest(lid)


@bp.post("/api/<lid>/sign")
def api_sign(lid: str):
    return sign(lid)


@bp.post("/api/<lid>/reject")
def api_reject(lid: str):
    return reject(lid)
