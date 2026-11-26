"""Flask 页面与 JSON API。

gunicorn 入口：app.web:app（模块底部按环境变量 DATA_DIR 创建）。
也可用 create_app(data_dir=...) 在测试中指向临时目录。

双库配对相关：
- GET  /                     首页服务端直出“启动核对”面板（不依赖 JS 也能看到原因）
- GET  /api/boot             双库启动核对完整报告（/api/state 里也带 boot）
- POST /api/drill/pair       值班员确认：两份无号完整旧库原地补同一个演练号
- POST /api/drill/reset      重置为一对同号新库（ blocked 时也允许的恢复入口）
其余所有 POST 演练写接口都有服务端闸门：双库未配成完整一对时统一 409。
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from flask import Flask, jsonify, render_template, request

from .coord import CoordBusy
from .engine import Engine, NotFound, ValidationError
from .pairing import PairActionError, PairNotReady


def create_app(data_dir: str | Path | None = None) -> Flask:
    app = Flask(__name__)

    if data_dir is not None:
        data_dir = Path(data_dir)
        engine = Engine(data_dir / "drill.db", data_dir / "cluster.db")
    else:
        # 默认路径在 config 中按 DATA_DIR 环境变量解析（容器内为 /data）
        engine = Engine()
    app.extensions["drill_engine"] = engine

    # 启动核对结果同时打到日志（docker logs 可见），便于值班员/运维确认
    b = engine.boot_report
    print(
        "[boot-check] "
        f"mode={b.get('mode')} reason={b.get('reason_code')} "
        f"drill_id={b.get('drill_id')} "
        f"control={b.get('control', {}).get('file_state')}/"
        f"schema={b.get('control', {}).get('schema_complete')} "
        f"cluster={b.get('cluster', {}).get('file_state')}/"
        f"schema={b.get('cluster', {}).get('schema_complete')} "
        f"data_dir={engine.control_path.parent}"
        + (f" | {engine.boot.startup_note}" if engine.boot.startup_note else ""),
        flush=True,
    )

    def eng() -> Engine:
        return app.extensions["drill_engine"]

    # 即使漏给某个 Engine 方法加闸门，这里也集中兜住所有 /api POST 写操作。
    # 真正无 TOCTOU 的权威闸门是 Engine.guarded_write 内的共享协调锁 + 体检。
    RECOVERY_PATHS = {
        "/api/drill/pair", "/api/drill/reset",
        "/api/pair", "/api/pair/confirm", "/api/reset",
    }

    @app.before_request
    def _gate_drill_writes() -> Any:
        if request.method != "POST":
            return None
        path = request.path or ""
        if not path.startswith("/api/"):
            return None
        if path in RECOVERY_PATHS:
            return None
        try:
            eng().require_ready()
        except PairNotReady as exc:
            return jsonify({
                "ok": False,
                "error": "pair_not_ready",
                "message": str(exc),
                "boot": exc.report,
            }), 409
        return None

    # ---------------------------------------------------------------- pages
    @app.get("/")
    def index() -> str:
        # 服务端直出启动核对：curl/无 JS 环境也能看到两库状态与原因
        boot = eng().boot.inspect()
        return render_template("index.html", boot=boot)

    @app.get("/api/health")
    def health() -> Any:
        # 进程存活即 200（兼容 Compose healthcheck 与等待脚本）；
        # 双库配对情况通过 pair_ready/mode/drill_id 额外表达。
        boot = eng().boot.inspect()
        sim_now = None
        if boot.get("ready"):
            try:
                sim_now = eng().store.get_sim_now()
            except Exception:  # noqa: BLE001
                sim_now = None
        return jsonify({
            "ok": True,
            "pair_ready": bool(boot.get("ready")),
            "mode": boot.get("mode"),
            "reason_code": boot.get("reason_code"),
            "drill_id": boot.get("drill_id"),
            "sim_now_ts": sim_now,
        })

    @app.get("/api/boot")
    @app.get("/api/boot-check")
    @app.get("/api/drill/boot")
    @app.get("/api/pair/status")
    def boot_status() -> Any:
        return jsonify({"ok": True, "boot": eng().boot.inspect()})

    @app.get("/api/state")
    def get_state() -> Any:
        return jsonify(eng().state())

    @app.get("/api/cluster/jobs")
    def cluster_jobs() -> Any:
        """直接读模拟集群库，便于核对“集群里到底有哪些 Job”。"""
        e = eng()
        # 与重置/配对互斥，避免读到删库换文件的中间态
        with e.coord.read():
            boot = e.boot.inspect()
            if not boot.get("ready"):
                # 错挂/缺库时该直读接口也不能 500：返回空列表 + boot 说明
                return jsonify({"ok": True, "jobs": [], "boot": boot})
            repo_id = request.args.get("repo_id")
            jobs = e.cluster.list_jobs(1000)
        if repo_id:
            jobs = [j for j in jobs if j["repo_id"] == repo_id]
        return jsonify({"ok": True, "jobs": jobs})

    # ---------------------------------------------------------------- pairing
    def _do_pair() -> Any:
        # confirm 仅用于前端语义；服务端以“两库确实都无号且结构完整”为唯一配对条件，
        # 不强制要求 confirm 字段，便于自动化核对直接调用。
        out = eng().pair_drills()
        return jsonify({"ok": True, **out})

    @app.post("/api/drill/pair")
    def drill_pair() -> Any:
        return _do_pair()

    @app.post("/api/pair")
    @app.post("/api/pair/confirm")
    def pair_alias() -> Any:
        return _do_pair()

    # ---------------------------------------------------------------- actions
    @app.post("/api/clock/advance")
    def clock_advance() -> Any:
        body = request.get_json(silent=True) or {}
        state = eng().advance_clock(body.get("seconds"))
        return jsonify({"ok": True, "state": state})

    @app.post("/api/scheduler/run")
    def scheduler_run() -> Any:
        body = request.get_json(silent=True) or {}
        repo_id = body.get("repo_id")
        summary = eng().run_scheduling(repo_id=repo_id)
        return jsonify({"ok": True, "summary": summary, "state": summary["state"]})

    @app.post("/api/jobs/<job_id>/finish")
    def job_finish(job_id: str) -> Any:
        body = request.get_json(silent=True) or {}
        result = body.get("result", "SUCCEEDED")
        out = eng().finish_job(job_id, result=result)
        return jsonify({"ok": True, "job": out["job"], "state": out["state"]})

    @app.post("/api/faults/lost-receipt")
    def set_fault() -> Any:
        body = request.get_json(silent=True) or {}
        repo_id = body.get("repo_id")
        if not repo_id:
            raise ValidationError("repo_id 必填")
        state = eng().set_fault(repo_id, bool(body.get("armed", True)))
        return jsonify({"ok": True, "state": state})

    @app.post("/api/shifts/<int:shift_id>/lookup")
    def shift_lookup(shift_id: int) -> Any:
        out = eng().lookup_shift(shift_id)
        result = {k: v for k, v in out.items() if k != "state"}
        return jsonify({"ok": True, "result": result, "state": out["state"]})

    @app.post("/api/reconcile")
    def reconcile() -> Any:
        out = eng().reconcile_lost_receipts()
        return jsonify({"ok": True,
                        "result": {"recovered": out["recovered"], "not_found": out["not_found"]},
                        "state": out["state"]})

    @app.post("/api/drill/reset")
    @app.post("/api/reset")
    def drill_reset() -> Any:
        state = eng().reset()
        return jsonify({"ok": True, "state": state, "boot": state.get("boot")})

    # ---------------------------------------------------------------- errors
    @app.errorhandler(PairNotReady)
    def _pair_not_ready(err: PairNotReady) -> Any:
        return jsonify({
            "ok": False,
            "error": "pair_not_ready",
            "message": str(err),
            "boot": err.report,
        }), 409

    @app.errorhandler(PairActionError)
    def _pair_action(err: PairActionError) -> Any:
        return jsonify({
            "ok": False,
            "error": err.code or "pair_action_error",
            "message": err.message,
            "boot": err.report,
        }), 409

    @app.errorhandler(CoordBusy)
    def _coord_busy(err: CoordBusy) -> Any:
        return jsonify({
            "ok": False,
            "error": "coord_busy",
            "message": str(err),
        }), 503

    @app.errorhandler(ValidationError)
    def _validation(err: ValidationError) -> Any:
        return jsonify({"ok": False, "error": "validation_error", "message": str(err)}), 400

    @app.errorhandler(NotFound)
    def _not_found(err: NotFound) -> Any:
        return jsonify({"ok": False, "error": "not_found", "message": str(err)}), 404

    @app.errorhandler(Exception)
    def _unexpected(err: Exception) -> Any:
        app.logger.exception("unhandled error: %s", err)
        return jsonify({"ok": False, "error": type(err).__name__, "message": str(err)}), 500

    return app


# gunicorn app.web:app 使用；DATA_DIR 在 config 内读取
app = create_app()


if __name__ == "__main__":
    # 本地调试：python -m app.web
    app.run(host="127.0.0.1", port=8000, threaded=True)
