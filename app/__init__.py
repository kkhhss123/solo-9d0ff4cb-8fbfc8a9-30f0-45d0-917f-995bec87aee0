"""Flask 应用入口：服务端渲染页面 + JSON API。"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path

from flask import (
    Flask,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

from .db import connect, init_schema, reset_to_seed, seed_if_empty, seed_ipam_if_missing
from .services import (
    UseCaseError,
    add_ip_block,
    build_snapshot,
    create_conflict_rs,
    create_drill_service,
    delete_service,
    discard_plan,
    execute_plan,
    generate_plan,
    handover,
    list_ip_blocks,
    list_services,
    lookup_cluster_ip,
    open_ip_block,
    remove_drill_rs,
    remove_ip_block,
    set_desired,
    stop_ip_block,
)


def _default_db_path() -> str:
    return os.environ.get("DRILL_DB", str(Path.cwd() / "drill.db"))


def create_app(db_path: str | Path | None = None) -> Flask:
    app = Flask(__name__)
    app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "local-drill-secret")
    app.config["DB_PATH"] = str(db_path or _default_db_path())

    def get_db() -> sqlite3.Connection:
        if "db" not in g:
            g.db = connect(app.config["DB_PATH"])
        return g.db

    @app.teardown_appcontext
    def close_db(exc: BaseException | None) -> None:
        db = g.pop("db", None)
        if db is not None:
            db.close()

    # 启动即建表并在空库时播种。
    bootstrap_db = connect(app.config["DB_PATH"])
    try:
        init_schema(bootstrap_db)
        seed_if_empty(bootstrap_db)
        # 老版本库升级：补齐起始网段与样例 ClusterIP（新库播种时已含）。
        seed_ipam_if_missing(bootstrap_db)
    finally:
        bootstrap_db.close()

    # ------------------------------------------------------------------
    # 页面
    # ------------------------------------------------------------------

    @app.get("/")
    def index():
        snapshot = build_snapshot(get_db())
        return render_template("index.html", s=snapshot)

    def redirect_back(anchor: str = "top"):
        return redirect(url_for("index") + (f"#{anchor}" if anchor else ""))

    @app.post("/handover")
    def web_handover():
        try:
            result = handover(
                get_db(),
                request.form.get("pod_uid", ""),
                request.form.get("target_rs_id", ""),
            )
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            _flash(
                f"交接成功：{result['pod_name']} 已由旧组移交给新控制器，"
                f"UID 与就绪状态保留，仍命中 shop-svc；"
                f"两边期望副本数已联动（旧组 {result['source_desired']}，"
                f"新组 {result['target_desired']}）。",
                "ok",
            )
        return redirect_back("handover-panel")

    @app.post("/rs/<rs_id>/desired")
    def web_set_desired(rs_id: str):
        try:
            set_desired(get_db(), rs_id, request.form.get("desired"))
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            _flash("期望副本数已更新；此前计划若依据变化，执行时会被退回。", "ok")
        return redirect_back("rs-" + rs_id)

    @app.post("/plans/generate")
    def web_generate_plan():
        rs_id = request.form.get("rs_id", "")
        try:
            result = generate_plan(get_db(), rs_id)
        except UseCaseError as exc:
            _flash(exc.message, "error")
            return redirect_back("plans")
        _flash(f"已生成计划 #{result['plan_id']}（待执行）：{result['summary']}", "ok")
        return redirect_back("plan-" + str(result["plan_id"]))

    @app.post("/plans/<int:plan_id>/execute")
    def web_execute_plan(plan_id: int):
        try:
            result = execute_plan(get_db(), plan_id)
        except UseCaseError as exc:
            # 关键路径：过期计划在这里被置为 returned，并提示重新计算。
            _flash(exc.message, "error")
            return redirect_back("plan-" + str(plan_id))
        _flash(f"计划 #{plan_id} 已执行：{result['result']}", "ok")
        return redirect_back("plan-" + str(plan_id))

    @app.post("/plans/<int:plan_id>/discard")
    def web_discard_plan(plan_id: int):
        try:
            discard_plan(get_db(), plan_id)
        except UseCaseError as exc:
            _flash(exc.message, "error")
        return redirect_back("plans")

    @app.post("/drill/conflict/<kind>")
    def web_conflict(kind: str):
        try:
            preset = create_conflict_rs(get_db(), kind)
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            _flash(f"已加入冲突演练 ReplicaSet：{preset['name']}，可在交接面板选择它试跑。", "ok")
        return redirect_back("handover-panel")

    @app.post("/drill/remove/<rs_id>")
    def web_remove_drill(rs_id: str):
        try:
            remove_drill_rs(get_db(), rs_id)
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            _flash("演练 ReplicaSet 已移除。", "ok")
        return redirect_back("rs-" + rs_id)

    @app.post("/reset")
    def web_reset():
        reset_to_seed(get_db())
        _flash("已重置为初始样例：2 个 ReplicaSet、5 个 Pod、1 个 Service（含 ClusterIP 与起始网段）。", "ok")
        return redirect_back("top")

    # ------------------------------------------------------------------
    # 页面表单：网段管理 + 演练 Service
    # ------------------------------------------------------------------

    @app.post("/ip-blocks/add")
    def web_add_ip_block():
        try:
            result = add_ip_block(
                get_db(),
                request.form.get("cidr", ""),
                request.form.get("note", ""),
            )
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            overlap = "（注意：该网段与已有网段重叠，系统允许重叠）" if result["overlaps_existing_cidr"] else ""
            _flash(
                f"网段 {result['cidr']} 已添加并开放分配{overlap}；"
                f"可用主机 {result['first_usable']} ~ {result['last_usable']}"
                f"（共 {result['usable_count']} 个，已跳过首尾地址，未展开网段）。",
                "ok",
            )
        return redirect_back("ipam-panel")

    # 常见路径别名（独立 endpoint，避免 url_for 在同名多规则中选到别名）。
    for _alias_path in ("/pools/add", "/cidrs/add", "/segments/add", "/subnets/add"):
        app.add_url_rule(
            _alias_path, endpoint="web_add_block_alias" + _alias_path.replace("/", "_"),
            view_func=web_add_ip_block, methods=["POST"],
        )

    @app.post("/ip-blocks/<block_id>/stop")
    def web_stop_ip_block(block_id: str):
        try:
            result = stop_ip_block(get_db(), block_id)
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            _flash(f"网段 {result['cidr']} 已停止新分配；已有 ClusterIP 与后端解析不受影响。", "ok")
        return redirect_back("ipam-panel")

    @app.post("/ip-blocks/<block_id>/open")
    def web_open_ip_block(block_id: str):
        try:
            result = open_ip_block(get_db(), block_id)
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            _flash(f"网段 {result['cidr']} 已恢复开放分配。", "ok")
        return redirect_back("ipam-panel")

    @app.post("/ip-blocks/<block_id>/remove")
    def web_remove_ip_block(block_id: str):
        try:
            result = remove_ip_block(get_db(), block_id)
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            _flash(f"网段 {result['cidr']} 已撤除；原有 ClusterIP 仍可解析到对应 Service 的就绪后端。", "ok")
        return redirect_back("ipam-panel")

    @app.post("/services/create")
    def web_create_service():
        try:
            result = create_drill_service(
                get_db(),
                selector_text=request.form.get("selector_text")
                or request.form.get("selector")
                or "",
                name=request.form.get("name", ""),
                block_id=request.form.get("block_id") or None,
                cidr=request.form.get("cidr") or None,
            )
        except UseCaseError as exc:
            _flash(exc.message, "error")
            return redirect_back("ipam-panel")
        _flash(
            f"演练 Service {result['name']} 创建成功：分配到全局唯一 ClusterIP "
            f"{result['cluster_ip']}（来自 {result['cidr']}）；"
            f"当前匹配的就绪后端 {result.get('ready_endpoint_count', 0)} 个。",
            "ok",
        )
        return redirect_back("svc-" + result["service_id"])

    app.add_url_rule(
        "/services/new", endpoint="web_create_service_new_alias",
        view_func=web_create_service, methods=["POST"],
    )

    @app.post("/services/<service_id>/delete")
    def web_delete_service(service_id: str):
        try:
            result = delete_service(get_db(), service_id)
        except UseCaseError as exc:
            _flash(exc.message, "error")
        else:
            _flash(
                f"演练 Service {result['name']} 已删除，ClusterIP "
                f"{result['released_cluster_ip']} 已释放回全局空闲池。",
                "ok",
            )
        return redirect_back("ipam-panel")

    app.add_url_rule(
        "/services/<service_id>/remove", endpoint="web_remove_service_alias",
        view_func=web_delete_service, methods=["POST"],
    )

    # ------------------------------------------------------------------
    # JSON API（供脚本 / 自动化实测使用）
    # ------------------------------------------------------------------

    @app.get("/api/health")
    def api_health():
        return jsonify(ok=True)

    @app.get("/api/state")
    def api_state():
        return jsonify(ok=True, state=build_snapshot(get_db()))

    def _api_call(fn, *args, **kwargs):
        try:
            result = fn(get_db(), *args, **kwargs)
            payload: dict = {"ok": True, "result": result}
            # 同时把结果字段平铺到顶层，方便不同调用习惯（result.xxx 或直接 xxx）。
            if isinstance(result, dict):
                for key, value in result.items():
                    payload.setdefault(key, value)
            return jsonify(payload)
        except UseCaseError as exc:
            error = {"code": exc.code, "message": exc.message, **exc.extra}
            payload = {
                "ok": False,
                "error": error,
                "code": exc.code,
                "message": exc.message,
                **exc.extra,
            }
            return jsonify(payload), exc.status

    @app.post("/api/handover")
    def api_handover():
        body = request.get_json(silent=True) or {}
        return _api_call(handover, body.get("pod_uid", ""), body.get("target_rs_id", ""))

    @app.post("/api/rs/<rs_id>/desired")
    def api_set_desired(rs_id: str):
        body = request.get_json(silent=True) or {}
        return _api_call(set_desired, rs_id, body.get("desired"))

    @app.post("/api/plans")
    def api_generate_plan():
        body = request.get_json(silent=True) or {}
        return _api_call(generate_plan, body.get("rs_id", ""))

    @app.post("/api/plans/<int:plan_id>/execute")
    def api_execute_plan(plan_id: int):
        return _api_call(execute_plan, plan_id)

    @app.post("/api/drill/conflict")
    def api_conflict():
        body = request.get_json(silent=True) or {}
        return _api_call(create_conflict_rs, body.get("kind", ""))

    @app.post("/api/drill/remove/<rs_id>")
    def api_remove_drill(rs_id: str):
        return _api_call(remove_drill_rs, rs_id)

    @app.post("/api/reset")
    def api_reset():
        reset_to_seed(get_db())
        return jsonify(ok=True)

    # ------------------------------------------------------------------
    # JSON API：IPAM（网段 + 演练 Service + ClusterIP 解析）
    # ------------------------------------------------------------------

    def api_blocks_collection():
        if request.method == "GET":
            return jsonify(ok=True, result=list_ip_blocks(get_db()))
        body = request.get_json(silent=True) or {}
        cidr = body.get("cidr") or body.get("network") or body.get("block") or body.get("range")
        note = body.get("note", "")
        return _api_call(add_ip_block, cidr, note)

    def api_block_item(block_id: str):
        # DELETE /api/.../<id> 等价于撤除。
        return _api_call(remove_ip_block, block_id)

    def api_block_action(block_id: str, action: str):
        action = action.lower()
        if action == "status":
            return api_block_status(block_id)
        if action in ("stop", "disable", "pause"):
            return _api_call(stop_ip_block, block_id)
        if action in ("open", "enable", "start", "resume"):
            return _api_call(open_ip_block, block_id)
        if action in ("remove", "delete", "withdraw", "teardown"):
            return _api_call(remove_ip_block, block_id)

        def _unknown(_db):
            raise UseCaseError("unknown_action", f"未知网段操作：{action}", 404)

        return _api_call(_unknown)

    def api_services_collection():
        if request.method == "GET":
            return jsonify(ok=True, result=list_services(get_db()))
        body = request.get_json(silent=True) or {}
        selector = body.get("selector")
        if selector is None:
            # 兼容 Kubernetes 风格 selector.matchLabels / match_labels。
            selector = body.get("match_labels") or body.get("matchLabels")
            if isinstance(selector, dict):
                selector = selector  # 直接作为等值选择器
            elif body.get("selector_text") is None and body.get("selectors") is not None:
                selector = body.get("selectors")
        return _api_call(
            create_drill_service,
            selector,
            body.get("selector_text"),
            body.get("name"),
            body.get("block_id"),
            body.get("cidr"),
        )

    def api_block_status(block_id: str):
        body = request.get_json(silent=True) or {}
        status = body.get("status") or request.form.get("status") or ""
        if status in ("open", "enable", "enabled", "resume", "start"):
            return _api_call(open_ip_block, block_id)
        if status in ("stopped", "stop", "disabled", "disable", "paused", "pause"):
            return _api_call(stop_ip_block, block_id)

        def _bad(_db):
            raise UseCaseError(
                "bad_block_status",
                "status 只能是 open 或 stopped。", 400,
            )

        return _api_call(_bad)

    def api_ipam_overview():
        snap = build_snapshot(get_db())
        return jsonify(ok=True, result={
            "ip_blocks": snap["ip_blocks"],
            "services": snap["services"],
            "counts": snap["counts"],
        })

    def api_service_delete(service_id: str):
        return _api_call(delete_service, service_id)

    def api_lookup(ip: str | None = None):
        ip = ip or request.args.get("ip") or request.args.get("cluster_ip") or ""
        return _api_call(lookup_cluster_ip, ip)

    # 规范路径
    app.add_url_rule("/api/ip-blocks", "api_ip_blocks_collection",
                     api_blocks_collection, methods=["GET", "POST"])
    app.add_url_rule("/api/ip-blocks/<block_id>", "api_ip_block_item",
                     api_block_item, methods=["DELETE"])
    app.add_url_rule("/api/ip-blocks/<block_id>/<action>", "api_ip_block_action",
                     api_block_action, methods=["POST"])

    app.add_url_rule("/api/drill/services", "api_drill_services_collection",
                     api_services_collection, methods=["GET", "POST"])
    app.add_url_rule("/api/services", "api_services_collection",
                     api_services_collection, methods=["GET", "POST"])
    app.add_url_rule("/api/services/drill", "api_services_drill_create",
                     api_services_collection, methods=["POST"])
    app.add_url_rule("/api/ipam", "api_ipam_overview", api_ipam_overview, methods=["GET"])
    app.add_url_rule("/api/ip-blocks/<block_id>/status", "api_ip_block_status",
                     api_block_status, methods=["POST", "PATCH", "PUT"])
    app.add_url_rule("/api/services/<service_id>", "api_service_delete_item",
                     api_service_delete, methods=["DELETE"])
    app.add_url_rule("/api/services/<service_id>/delete", "api_service_delete_action",
                     api_service_delete, methods=["POST"])
    app.add_url_rule("/api/drill/services/<service_id>", "api_drill_service_delete_item",
                     api_service_delete, methods=["DELETE"])
    app.add_url_rule("/api/drill/services/<service_id>/delete", "api_drill_service_delete_action",
                     api_service_delete, methods=["POST"])

    app.add_url_rule("/api/lookup", "api_lookup_query", api_lookup, methods=["GET"])
    app.add_url_rule("/api/lookup/<ip>", "api_lookup_path", api_lookup, methods=["GET"])
    app.add_url_rule("/api/resolve", "api_resolve_query", api_lookup, methods=["GET"])
    app.add_url_rule("/api/ip/<ip>", "api_ip_lookup", api_lookup, methods=["GET"])
    app.add_url_rule("/api/clusterip/<ip>", "api_clusterip_lookup", api_lookup, methods=["GET"])
    app.add_url_rule("/api/services/by-ip/<ip>", "api_services_by_ip", api_lookup, methods=["GET"])

    # 常见命名别名，行为完全一致：/api/{pools,cidrs,segments,subnets,networks,...}
    for noun in ("pools", "cidrs", "segments", "subnets", "networks", "blocks", "ippools"):
        app.add_url_rule(f"/api/{noun}", f"api_{noun}_collection",
                         api_blocks_collection, methods=["GET", "POST"])
        app.add_url_rule(f"/api/{noun}/<block_id>", f"api_{noun}_item",
                         api_block_item, methods=["DELETE"])
        app.add_url_rule(f"/api/{noun}/<block_id>/<action>", f"api_{noun}_action",
                         api_block_action, methods=["POST"])

    @app.errorhandler(404)
    def not_found(err):  # noqa: ANN001
        if request.path.startswith("/api/"):
            return jsonify(ok=False, error={"code": "not_found", "message": "接口不存在"}), 404
        return redirect(url_for("index"))

    # 模板辅助
    @app.template_filter("status_cn")
    def status_cn(status: str) -> str:
        return {"pending": "待执行", "executed": "已执行", "returned": "已退回"}.get(status, status)

    return app


def _flash(message: str, category: str) -> None:
    from flask import flash

    flash(message, category)
