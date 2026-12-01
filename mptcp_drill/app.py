"""Flask web UI and JSON API for the MPTCP upload drill."""

from __future__ import annotations

import io
import math
import os

from flask import (
    Flask,
    Blueprint,
    jsonify,
    render_template,
    request,
    send_file,
)

from .core import (
    DEFAULT_MAX_FILE_BYTES,
    DEFAULT_PIECE_SIZE,
    DrillError,
    DrillStore,
    MAX_CACHE_LIMIT,
    MAX_PIECES,
    MIN_CACHE_LIMIT,
)

MAX_UPLOAD_BYTES = DEFAULT_MAX_FILE_BYTES
MAX_PIECES_FOR_UI = 128
MIN_PIECE_BYTES = 64
MAX_PIECE_BYTES = 65536


def _auto_piece_size(file_size: int) -> int:
    """Keep the drill grid manageable while never going below a sane size."""
    if file_size <= 0:
        return DEFAULT_PIECE_SIZE
    size = max(MIN_PIECE_BYTES, min(8192, -(-file_size // MAX_PIECES_FOR_UI)))
    return int(size)


def _parse_bool(value, field: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.strip().lower() in ("true", "1", "yes", "on",
                                                            "false", "0", "no", "off"):
        return value.strip().lower() in ("true", "1", "yes", "on")
    raise DrillError(f"{field} 必须是布尔值", 400)


def _parse_seq(value):
    if value in ("", None):
        return None
    if isinstance(value, bool):
        raise DrillError("片号必须是整数", 400)
    try:
        return int(value)
    except (TypeError, ValueError):
        raise DrillError("片号必须是整数", 400) from None


def create_app(store: DrillStore | None = None) -> Flask:
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = MAX_UPLOAD_BYTES + 64 * 1024
    app.json.sort_keys = False
    app.extensions["drill_store"] = store or DrillStore()

    bp = Blueprint("drill", __name__)

    def get_store() -> DrillStore:
        return app.extensions["drill_store"]

    @app.after_request
    def security_headers(response):
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; img-src 'self' data:; style-src 'self'; "
            "script-src 'self'; connect-src 'self'; base-uri 'none'; "
            "form-action 'self'; frame-ancestors 'none'",
        )
        return response

    @app.errorhandler(DrillError)
    def handle_drill_error(exc: DrillError):
        return jsonify({"ok": False, "error": exc.message}), exc.status

    @app.errorhandler(413)
    def handle_too_large(_exc):
        return jsonify({
            "ok": False,
            "error": f"文件超过上限 {MAX_UPLOAD_BYTES} 字节",
        }), 413

    @bp.get("/")
    def index():
        session = get_store().get()
        initial = session.snapshot() if session else None
        return render_template(
            "index.html",
            initial_state=initial,
            max_file_bytes=MAX_UPLOAD_BYTES,
            min_cache=MIN_CACHE_LIMIT,
            max_cache=MAX_CACHE_LIMIT,
            default_cache=8,
        )

    @bp.get("/healthz")
    def healthz():
        return jsonify({"ok": True})

    @bp.post("/api/session")
    def create_session():
        upload = request.files.get("file")
        if upload is None or not upload.filename:
            raise DrillError("请选择要上传的文件", 400)
        data = upload.read(MAX_UPLOAD_BYTES + 1)
        if not data:
            raise DrillError("文件为空，无法演练", 400)
        if len(data) > MAX_UPLOAD_BYTES:
            raise DrillError(f"文件超过上限 {MAX_UPLOAD_BYTES} 字节", 400)

        raw_cap = request.form.get("cache_cap", "8")
        try:
            cache_cap = int(raw_cap)
        except (TypeError, ValueError):
            raise DrillError("乱序缓存上限必须是整数", 400) from None
        if not MIN_CACHE_LIMIT <= cache_cap <= MAX_CACHE_LIMIT:
            raise DrillError(
                f"乱序缓存上限需在 {MIN_CACHE_LIMIT}–{MAX_CACHE_LIMIT} 片之间", 400
            )

        raw_piece = (request.form.get("piece_size") or "").strip()
        if raw_piece:
            try:
                piece_size = int(raw_piece)
            except ValueError:
                raise DrillError("每片字节必须是整数", 400) from None
            if not MIN_PIECE_BYTES <= piece_size <= MAX_PIECE_BYTES:
                raise DrillError(
                    f"每片字节需在 {MIN_PIECE_BYTES}–{MAX_PIECE_BYTES} 之间", 400
                )
            if -(-len(data) // piece_size) > MAX_PIECES:
                raise DrillError(
                    f"片数超过上限 {MAX_PIECES}，请增大每片字节", 400
                )
        else:
            piece_size = _auto_piece_size(len(data))

        session = get_store().create(upload.filename, data, cache_cap, piece_size)
        return jsonify({"ok": True, "state": session.snapshot()}), 201

    @bp.get("/api/state")
    def state():
        return jsonify({"ok": True, "state": get_store().require().snapshot()})

    @bp.post("/api/dispatch")
    def dispatch():
        body = request.get_json(silent=True) or {}
        session = get_store().require()
        link = body.get("link")
        if link not in ("A", "B"):
            raise DrillError("link 必须是 A 或 B", 400)
        seq = _parse_seq(body.get("seq"))
        return jsonify({"ok": True, "state": session.dispatch(link, seq)})

    @bp.post("/api/arrive")
    def arrive():
        body = request.get_json(silent=True) or {}
        session = get_store().require()
        link = body.get("link")
        if link not in ("A", "B"):
            raise DrillError("link 必须是 A 或 B", 400)
        seq = _parse_seq(body.get("seq"))
        return jsonify({"ok": True, "state": session.arrive(link, seq)})

    @bp.post("/api/arrive_all")
    def arrive_all():
        body = request.get_json(silent=True) or {}
        session = get_store().require()
        link = body.get("link")
        if link not in ("A", "B"):
            raise DrillError("link 必须是 A 或 B", 400)
        return jsonify({"ok": True, "state": session.arrive_all(link)})

    @bp.post("/api/link")
    def link_state():
        body = request.get_json(silent=True) or {}
        session = get_store().require()
        link = body.get("link")
        if link not in ("A", "B"):
            raise DrillError("link 必须是 A 或 B", 400)
        if "up" not in body:
            raise DrillError("缺少 up 字段", 400)
        up = _parse_bool(body["up"], "up")
        return jsonify({"ok": True, "state": session.set_link(link, up)})

    @bp.post("/api/retransmit")
    def retransmit():
        body = request.get_json(silent=True) or {}
        session = get_store().require()
        link = body.get("link", "both")
        if link not in ("A", "B", "both", None):
            raise DrillError("link 必须是 A、B 或 both", 400)
        return jsonify({"ok": True, "state": session.retransmit(link)})

    @bp.post("/api/release_inflight")
    def release_inflight():
        body = request.get_json(silent=True) or {}
        session = get_store().require()
        link = body.get("link")
        if link not in ("A", "B"):
            raise DrillError("link 必须是 A 或 B", 400)
        return jsonify({"ok": True, "state": session.release_inflight(link)})

    @bp.post("/api/plan_inflight_release")
    def plan_inflight_release():
        session = get_store().require()
        plan = session.plan_inflight_release()
        return jsonify({"ok": True, "plan": plan, "state": session.snapshot()})

    @bp.post("/api/apply_cache_plan")
    def apply_cache_plan():
        session = get_store().require()
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or not isinstance(body.get("plan"), dict):
            raise DrillError("缺少核算结果 plan 字段", 400)
        state = session.apply_release_plan(body["plan"])
        return jsonify({"ok": True, "state": state})

    @bp.get("/download")
    def download():
        session = get_store().require()
        payload = session.download_bytes()
        return send_file(
            io.BytesIO(payload),
            mimetype="application/octet-stream",
            as_attachment=True,
            download_name=session.file_name,
            etag=session.sha256,
            max_age=0,
        )

    app.register_blueprint(bp)
    return app


app = create_app()


if __name__ == "__main__":
    app.run(
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8000")),
        debug=False,
        threaded=True,
    )
