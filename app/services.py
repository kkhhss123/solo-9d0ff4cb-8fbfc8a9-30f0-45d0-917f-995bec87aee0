"""用例层：交接、期望数调整、副本计划生成/执行、页面快照。

Web 路由和 JSON API 都调用这里的函数，保证两条入口行为一致。
"""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from typing import Any, Callable

from .db import (
    CONFLICT_APP_RS,
    CONFLICT_OVERLAP_RS,
)
from .domain import (
    CidrInvalid,
    HandoverImpossible,
    SelectorInvalid,
    choose_delete_uids,
    coerce_selector,
    first_free_ip,
    format_ipv4,
    ip_is_usable,
    matches,
    parse_ipv4_address,
    parse_ipv4_cidr,
    plan_handover_labels,
    plan_is_stale,
    selector_text as render_selector_text,
    short_uid,
)


class UseCaseError(Exception):
    def __init__(self, code: str, message: str, status: int = 409, extra: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.extra = extra or {}


# SQLite 写事务（BEGIN IMMEDIATE）遇到锁时的有限重试。
_TX_MAX_ATTEMPTS = 8
_TX_RETRY_SLEEP = 0.02


def _is_busy_error(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _rollback_quiet(db: sqlite3.Connection) -> None:
    try:
        db.rollback()
    except sqlite3.Error:
        pass


def _run_immediate(db: sqlite3.Connection, work: Callable[[], Any]) -> Any:
    """在 ``BEGIN IMMEDIATE`` 串行写事务里执行 ``work``。

    - 立刻拿写锁，避免“先查空闲 IP 再插入”的并发竞态；
    - services.cluster_ip 的唯一索引是最终防线，撞唯一键时整体重试重扫；
    - SQLITE_BUSY/LOCKED 时按退避有限重试。
    ``work`` 内部如需提前抛出 UseCaseError，应自行保证连接已回滚或提交；
    本函数也会在异常路径统一 rollback。
    """
    last_exc: BaseException | None = None
    for attempt in range(_TX_MAX_ATTEMPTS):
        try:
            db.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            last_exc = exc
            if _is_busy_error(exc) and attempt + 1 < _TX_MAX_ATTEMPTS:
                time.sleep(_TX_RETRY_SLEEP * (attempt + 1))
                continue
            raise UseCaseError("db_busy", "数据库当前繁忙，请稍后重试。", 503) from exc

        try:
            result = work()
            db.commit()
            return result
        except UseCaseError:
            _rollback_quiet(db)
            raise
        except sqlite3.IntegrityError as exc:
            # 唯一 ClusterIP / 唯一名称竞争：回滚后重新扫描空闲 IP 再试。
            last_exc = exc
            _rollback_quiet(db)
            if attempt + 1 < _TX_MAX_ATTEMPTS:
                time.sleep(_TX_RETRY_SLEEP * (attempt + 1))
                continue
            raise UseCaseError(
                "concurrent_conflict",
                "并发写入冲突且重试后仍未成功，请再试一次。",
                409,
            ) from exc
        except sqlite3.OperationalError as exc:
            last_exc = exc
            _rollback_quiet(db)
            if _is_busy_error(exc) and attempt + 1 < _TX_MAX_ATTEMPTS:
                time.sleep(_TX_RETRY_SLEEP * (attempt + 1))
                continue
            raise UseCaseError("db_busy", "数据库当前繁忙，请稍后重试。", 503) from exc
        except Exception:
            _rollback_quiet(db)
            raise

    raise UseCaseError("db_busy", "数据库多次重试仍繁忙，请稍后重试。", 503) from last_exc


# ---------------------------------------------------------------------------
# 行 -> dict
# ---------------------------------------------------------------------------

def _rs_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["selector"] = json.loads(data.pop("selector_json"))
    data["desired"] = int(data["desired"])
    data["drill"] = bool(data.get("drill", 0))
    return data


def _pod_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["labels"] = json.loads(data.pop("labels_json"))
    data["ready"] = bool(data["ready"])
    return data


def _svc_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["selector"] = json.loads(data.pop("selector_json"))
    data["cluster_ip_int"] = int(data.get("cluster_ip_int") or 0)
    data["drill"] = bool(data.get("drill", 0))
    data.setdefault("cluster_ip", "")
    # Kubernetes 风格别名，方便按 clusterIP 字段编写的调用/断言。
    data["clusterIP"] = data["cluster_ip"]
    return data


def _block_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["network_int"] = int(data["network_int"])
    data["broadcast_int"] = int(data["broadcast_int"])
    data["prefix_len"] = int(data["prefix_len"])
    data["seed"] = bool(data.get("seed", 0))
    data["open"] = data.get("status", "open") == "open"
    data["network"] = format_ipv4(data["network_int"])
    data["broadcast"] = format_ipv4(data["broadcast_int"])
    data["first_usable"] = format_ipv4(data["network_int"] + 1)
    data["last_usable"] = format_ipv4(data["broadcast_int"] - 1)
    data["usable_count"] = max(0, data["broadcast_int"] - data["network_int"] - 1)
    return data


def _audit(db: sqlite3.Connection, ok: bool, kind: str, message: str) -> None:
    db.execute(
        "INSERT INTO audit_log(ok, kind, message) VALUES (?,?,?)",
        (1 if ok else 0, kind, message),
    )


# ---------------------------------------------------------------------------
# 快照（首页 + /api/state 共用）
# ---------------------------------------------------------------------------

def build_snapshot(db: sqlite3.Connection) -> dict[str, Any]:
    rs_rows = db.execute("SELECT * FROM replicasets ORDER BY rowid").fetchall()
    rs_list = [_rs_dict(r) for r in rs_rows]
    rs_by_id = {r["id"]: r for r in rs_list}

    pod_rows = db.execute("SELECT p.*, p.rowid AS seq FROM pods p ORDER BY p.rowid").fetchall()
    pods = [_pod_dict(p) for p in pod_rows]

    svc_rows = db.execute("SELECT * FROM services ORDER BY rowid").fetchall()
    services = [_svc_dict(s) for s in svc_rows]

    for pod in pods:
        pod["owner_name"] = rs_by_id.get(pod["rs_id"], {}).get("name", pod["rs_id"])
        pod["matched_rs_ids"] = [
            rs["id"] for rs in rs_list if matches(pod["labels"], rs["selector"])
        ]
        pod["matched_rs_names"] = [
            rs["name"] for rs in rs_list if rs["id"] in pod["matched_rs_ids"]
        ]
        pod["matched_service_ids"] = [
            svc["id"] for svc in services if matches(pod["labels"], svc["selector"])
        ]
        pod["short_uid"] = short_uid(pod["uid"], 13)

    owned_uids: dict[str, list[str]] = {rs["id"]: [] for rs in rs_list}
    owned_pods: dict[str, list[dict]] = {rs["id"]: [] for rs in rs_list}
    for pod in pods:
        owned_uids.setdefault(pod["rs_id"], []).append(pod["uid"])
        owned_pods.setdefault(pod["rs_id"], []).append(pod)

    for rs in rs_list:
        owned = owned_pods.get(rs["id"], [])
        rs["owned_count"] = len(owned)
        rs["ready_count"] = sum(1 for p in owned if p["ready"])
        rs["owned_uids"] = owned_uids.get(rs["id"], [])
        rs["selector_text"] = render_selector_text(rs["selector"])

    for svc in services:
        eps = [p for p in pods if p["ready"] and matches(p["labels"], svc["selector"])]
        matching_all = [p for p in pods if matches(p["labels"], svc["selector"])]
        svc["endpoints"] = eps
        svc["endpoint_uids"] = [p["uid"] for p in eps]
        svc["not_ready_matching"] = [p for p in matching_all if not p["ready"]]
        svc["selector_text"] = render_selector_text(svc["selector"])

    # ------------------------------------------------------------------
    # IPAM：网段 + 每个 ClusterIP 的覆盖/可撤除判定
    # ------------------------------------------------------------------
    block_rows = db.execute("SELECT * FROM ip_blocks ORDER BY rowid").fetchall()
    blocks = [_block_dict(r) for r in block_rows]

    for svc in services:
        ip_int = svc.get("cluster_ip_int") or 0
        covering = [
            b for b in blocks
            if ip_int and ip_is_usable(ip_int, b["network_int"], b["broadcast_int"])
        ]
        svc["covering_block_ids"] = [b["id"] for b in covering]
        svc["covering_cidrs"] = [b["cidr"] for b in covering]
        # 不变量：已分配 ClusterIP 必须至少被一个现存网段的可用范围覆盖。
        svc["ip_covered"] = bool(covering)

    for block in blocks:
        lo = block["network_int"] + 1
        hi = block["broadcast_int"] - 1
        assignments = []
        for svc in services:
            ip_int = svc.get("cluster_ip_int") or 0
            if not ip_int or not (lo <= ip_int <= hi):
                continue
            other_open = [
                b for b in blocks
                if b["id"] != block["id"]
                and b["open"]
                and ip_is_usable(ip_int, b["network_int"], b["broadcast_int"])
            ]
            assignments.append({
                "service_id": svc["id"],
                "service_name": svc["name"],
                "cluster_ip": svc["cluster_ip"],
                "drill": svc["drill"],
                "covered_by_other_open": bool(other_open),
                "other_open_cidrs": [b["cidr"] for b in other_open],
            })
        block["assignments"] = assignments
        block["used_count"] = len(assignments)
        block["blockers"] = [a for a in assignments if not a["covered_by_other_open"]]
        # 撤除条件：本网段可用范围内的每个现用 IP，都必须是“另一个开放网段”的可用地址。
        block["removable"] = not block["blockers"]

    # 计划 + 实时过期判定
    plan_rows = db.execute("SELECT * FROM plans ORDER BY id DESC").fetchall()
    plans: list[dict[str, Any]] = []
    plans_by_rs: dict[str, list[dict]] = {rs["id"]: [] for rs in rs_list}
    for row in plan_rows:
        plan = dict(row)
        plan["basis_uids"] = json.loads(plan.pop("basis_uids_json"))
        plan["delete_uids"] = json.loads(plan.pop("delete_uids_json"))
        plan["delete_pods"] = [
            next((p for p in pods if p["uid"] == uid), {"uid": uid, "name": uid, "ready": False})
            for uid in plan["delete_uids"]
        ]
        plan["stale"] = False
        plan["stale_changes"] = []
        rs = rs_by_id.get(plan["rs_id"])
        if rs is not None and plan["status"] == "pending":
            stale, changes = plan_is_stale(
                basis_desired=plan["basis_desired"],
                basis_uids=plan["basis_uids"],
                current_desired=rs["desired"],
                current_uids=rs["owned_uids"],
            )
            plan["stale"] = stale
            plan["stale_changes"] = changes
        plans.append(plan)
        plans_by_rs.setdefault(plan["rs_id"], []).append(plan)

    for rs in rs_list:
        rs["plans"] = plans_by_rs.get(rs["id"], [])

    handover_rows = db.execute("SELECT * FROM handovers ORDER BY id DESC LIMIT 10").fetchall()
    handovers = []
    for row in handover_rows:
        item = dict(row)
        item["old_labels"] = json.loads(item.pop("old_labels_json"))
        item["new_labels"] = json.loads(item.pop("new_labels_json"))
        handovers.append(item)

    audit_rows = db.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT 15").fetchall()
    audit = [dict(r) for r in audit_rows]

    return {
        "replicasets": rs_list,
        "pods": pods,
        "services": services,
        "ip_blocks": blocks,
        "plans": plans,
        "handovers": handovers,
        "audit": audit,
        "counts": {
            "pods": len(pods),
            "ready": sum(1 for p in pods if p["ready"]),
            "service_endpoints": sum(len(s["endpoints"]) for s in services),
            "services": len(services),
            "ip_blocks": len(blocks),
            "open_ip_blocks": sum(1 for b in blocks if b["open"]),
        },
    }


# ---------------------------------------------------------------------------
# Pod 交接
# ---------------------------------------------------------------------------

def handover(db: sqlite3.Connection, pod_uid: str, target_rs_id: str) -> dict[str, Any]:
    pod_row = db.execute(
        "SELECT p.*, p.rowid AS seq FROM pods p WHERE uid = ?", (pod_uid,)
    ).fetchone()
    if pod_row is None:
        raise UseCaseError("pod_not_found", f"找不到 Pod：{pod_uid}", 404)
    pod = _pod_dict(pod_row)

    target_row = db.execute("SELECT * FROM replicasets WHERE id = ?", (target_rs_id,)).fetchone()
    if target_row is None:
        raise UseCaseError("rs_not_found", f"找不到目标 ReplicaSet：{target_rs_id}", 404)
    target = _rs_dict(target_row)

    source_row = db.execute(
        "SELECT * FROM replicasets WHERE id = ?", (pod["rs_id"],)
    ).fetchone()
    source = _rs_dict(source_row)

    # 规则：只能选就绪 Pod 交接（未就绪 Pod 不在 Service 名单上，也不符合演练前提）。
    if not pod["ready"]:
        message = (
            f"Pod {pod['name']} 当前未就绪，不能作为“正在接流量的 Pod”交接。"
            "UID、标签、归属和期望副本数均未改动。"
        )
        _audit(db, False, "handover_denied", f"拒绝交接 {pod['name']}：Pod 未就绪")
        db.commit()
        raise UseCaseError("pod_not_ready", message, 409)

    if source["id"] == target["id"]:
        message = f"Pod {pod['name']} 已归属 {target['name']}，无需交接；状态未改动。"
        _audit(db, False, "handover_denied", message)
        db.commit()
        raise UseCaseError("same_replicaset", message, 409)

    # 旧组期望数要 -1；已经是 0 时不能变成负数，按“办不到”保留原状。
    if source["desired"] <= 0:
        message = (
            f"旧 ReplicaSet {source['name']} 的期望副本数已经是 0，"
            "无法按“旧组减一、新组加一”联动变更，故保留原状并拒绝交接。"
        )
        _audit(db, False, "handover_denied", message)
        db.commit()
        raise UseCaseError("desired_floor", message, 409)

    all_rs = [_rs_dict(r) for r in db.execute("SELECT * FROM replicasets").fetchall()]
    all_services = [_svc_dict(r) for r in db.execute("SELECT * FROM services").fetchall()]

    # 纯计算：无解时抛 HandoverImpossible，此时尚未做任何写入。
    try:
        new_labels = plan_handover_labels(
            pod["labels"],
            source=source,
            target=target,
            replicasets=all_rs,
            services=all_services,
        )
    except HandoverImpossible as exc:
        _audit(
            db, False, "handover_conflict",
            f"标签冲突，交接 {pod['name']} -> {target['name']} 未执行：{exc.code} {exc.message}",
        )
        db.commit()
        raise UseCaseError(exc.code, exc.message, 409) from exc

    old_desired_source = source["desired"]
    old_desired_target = target["desired"]

    # 归属 + 两边期望数 + 标签在同一个事务里联动提交。UID/ready 两列完全不更新。
    with db:
        db.execute(
            "UPDATE pods SET labels_json = ?, rs_id = ? WHERE uid = ?",
            (json.dumps(new_labels, ensure_ascii=False), target["id"], pod["uid"]),
        )
        cur = db.execute(
            "UPDATE replicasets SET desired = desired - 1 WHERE id = ? AND desired > 0",
            (source["id"],),
        )
        if cur.rowcount != 1:
            raise UseCaseError("desired_floor", "旧组期望数扣减失败（可能已被并发修改），已回滚。", 409)
        db.execute(
            "UPDATE replicasets SET desired = desired + 1 WHERE id = ?",
            (target["id"],),
        )
        change_text = (
            f"{source['name']} desired {old_desired_source}→{old_desired_source - 1}；"
            f"{target['name']} desired {old_desired_target}→{old_desired_target + 1}"
        )
        db.execute(
            "INSERT INTO handovers(pod_uid, pod_name, from_rs_id, from_rs_name,"
            " to_rs_id, to_rs_name, old_labels_json, new_labels_json, desired_change)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (
                pod["uid"], pod["name"], source["id"], source["name"],
                target["id"], target["name"],
                json.dumps(pod["labels"], ensure_ascii=False),
                json.dumps(new_labels, ensure_ascii=False),
                change_text,
            ),
        )
        _audit(
            db, True, "handover_ok",
            f"交接成功：{pod['name']}（UID {pod['uid']}，就绪状态保留）"
            f"{source['name']} → {target['name']}；{change_text}",
        )

    return {
        "pod_uid": pod["uid"],
        "pod_name": pod["name"],
        "from_rs_id": source["id"],
        "to_rs_id": target["id"],
        "old_labels": pod["labels"],
        "new_labels": new_labels,
        "source_desired": old_desired_source - 1,
        "target_desired": old_desired_target + 1,
    }


# ---------------------------------------------------------------------------
# 期望副本数
# ---------------------------------------------------------------------------

def set_desired(db: sqlite3.Connection, rs_id: str, desired: Any) -> dict[str, Any]:
    try:
        desired_int = int(desired)
    except (TypeError, ValueError):
        raise UseCaseError("bad_desired", "期望副本数必须是 0~50 的整数。", 400)
    if not 0 <= desired_int <= 50:
        raise UseCaseError("bad_desired", "期望副本数必须在 0~50 之间。", 400)

    row = db.execute("SELECT * FROM replicasets WHERE id = ?", (rs_id,)).fetchone()
    if row is None:
        raise UseCaseError("rs_not_found", f"找不到 ReplicaSet：{rs_id}", 404)
    rs = _rs_dict(row)

    with db:
        db.execute("UPDATE replicasets SET desired = ? WHERE id = ?", (desired_int, rs_id))
        _audit(
            db, True, "desired_change",
            f"{rs['name']} 期望副本数 {rs['desired']}→{desired_int}"
            "（此前生成的计划若依据已变，执行时会被退回）",
        )
    return {"rs_id": rs_id, "desired": desired_int}


# ---------------------------------------------------------------------------
# 副本增删计划
# ---------------------------------------------------------------------------

def _owned_pods(db: sqlite3.Connection, rs_id: str) -> list[dict[str, Any]]:
    rows = db.execute(
        "SELECT p.*, p.rowid AS seq FROM pods p WHERE rs_id = ? ORDER BY p.rowid",
        (rs_id,),
    ).fetchall()
    return [_pod_dict(r) for r in rows]


def generate_plan(db: sqlite3.Connection, rs_id: str) -> dict[str, Any]:
    row = db.execute("SELECT * FROM replicasets WHERE id = ?", (rs_id,)).fetchone()
    if row is None:
        raise UseCaseError("rs_not_found", f"找不到 ReplicaSet：{rs_id}", 404)
    rs = _rs_dict(row)
    owned = _owned_pods(db, rs_id)

    add_count = max(0, rs["desired"] - len(owned))
    delete_uids = choose_delete_uids(owned, max(0, len(owned) - rs["desired"]))
    delete_pods = [p for p in owned if p["uid"] in set(delete_uids)]
    delete_names = [p["name"] for p in delete_pods]

    if add_count == 0 and not delete_uids:
        summary = f"无需增删：期望 {rs['desired']} = 现有归属 {len(owned)}"
    else:
        bits = []
        if add_count:
            bits.append(f"新增 {add_count} 个 Pod（标签 {render_selector_text(rs['selector'])}，就绪）")
        if delete_uids:
            bits.append("删除 " + "、".join(delete_names))
        summary = "；".join(bits)

    cur = db.execute(
        "INSERT INTO plans(rs_id, status, basis_desired, basis_uids_json, add_count,"
        " delete_uids_json, summary) VALUES (?, 'pending', ?, ?, ?, ?, ?)",
        (
            rs_id,
            rs["desired"],
            json.dumps(sorted(p["uid"] for p in owned)),
            add_count,
            json.dumps(delete_uids),
            summary,
        ),
    )
    plan_id = cur.lastrowid
    _audit(
        db, True, "plan_generated",
        f"为 {rs['name']} 生成计划 #{plan_id}：{summary}"
        f"（依据：期望 {rs['desired']}，归属 {len(owned)} 个 UID）",
    )
    db.commit()
    return {"plan_id": plan_id, "summary": summary, "add_count": add_count,
            "delete_uids": delete_uids}


def execute_plan(db: sqlite3.Connection, plan_id: int) -> dict[str, Any]:
    row = db.execute("SELECT * FROM plans WHERE id = ?", (plan_id,)).fetchone()
    if row is None:
        raise UseCaseError("plan_not_found", f"找不到计划 #{plan_id}", 404)
    plan = dict(row)

    if plan["status"] == "executed":
        raise UseCaseError(
            "plan_already_executed", f"计划 #{plan_id} 已经执行过，不能重复执行。", 409
        )
    if plan["status"] == "returned":
        raise UseCaseError(
            "plan_returned",
            f"计划 #{plan_id} 已被退回，请按当前期望副本数和现有归属重新生成计划。",
            409,
        )

    rs_row = db.execute("SELECT * FROM replicasets WHERE id = ?", (plan["rs_id"],)).fetchone()
    rs = _rs_dict(rs_row)
    owned = _owned_pods(db, rs["id"])
    current_uids = sorted(p["uid"] for p in owned)
    basis_uids = sorted(json.loads(plan["basis_uids_json"]))

    stale, changes = plan_is_stale(
        basis_desired=plan["basis_desired"],
        basis_uids=basis_uids,
        current_desired=rs["desired"],
        current_uids=current_uids,
    )
    if stale:
        reason = (
            f"计划 #{plan_id} 生成后，{rs['name']} 的期望副本数或 Pod 归属已改变，"
            f"情况已变化（{'；'.join(changes)}）。为避免误增删，旧计划已退回，"
            "请按当前期望数和现有归属重新生成计划后再执行。"
        )
        with db:
            db.execute(
                "UPDATE plans SET status = 'returned', stale_reason = ?, executed_at = datetime('now')"
                " WHERE id = ?",
                (reason, plan_id),
            )
            _audit(db, False, "plan_returned", reason)
        raise UseCaseError("stale_plan", reason, 409, {"plan_id": plan_id, "changes": changes})

    delete_uids = json.loads(plan["delete_uids_json"])
    add_count = int(plan["add_count"])
    created_names: list[str] = []

    with db:
        # 扩容：按 RS 选择器生成最小标签集的新 Pod（演练中直接置为就绪）。
        for _ in range(add_count):
            uid = str(uuid.uuid4())
            name = f"{rs['name']}-{uuid.uuid4().hex[:5]}"
            db.execute(
                "INSERT INTO pods(uid, name, labels_json, ready, rs_id)"
                " VALUES (?,?,?,1,?)",
                (uid, name, json.dumps(rs["selector"], ensure_ascii=False), rs["id"]),
            )
            created_names.append(name)

        for uid in delete_uids:
            cur = db.execute(
                "DELETE FROM pods WHERE uid = ? AND rs_id = ?", (uid, rs["id"])
            )
            if cur.rowcount != 1:
                raise UseCaseError(
                    "plan_delete_failed",
                    f"计划中的 Pod {uid} 已不属于 {rs['name']}，执行中止，事务回滚。",
                    409,
                )

        result_parts = []
        if created_names:
            result_parts.append("已新增 " + "、".join(created_names))
        if delete_uids:
            result_parts.append(f"已删除 {len(delete_uids)} 个 Pod")
        if not result_parts:
            result_parts.append("计划为空操作，副本数已一致")
        result = "；".join(result_parts)

        db.execute(
            "UPDATE plans SET status = 'executed', result = ?, executed_at = datetime('now')"
            " WHERE id = ?",
            (result, plan_id),
        )
        _audit(db, True, "plan_executed", f"计划 #{plan_id}（{rs['name']}）执行完成：{result}")

    return {"plan_id": plan_id, "result": result,
            "created_names": created_names, "deleted_uids": delete_uids}


def discard_plan(db: sqlite3.Connection, plan_id: int) -> None:
    row = db.execute("SELECT * FROM plans WHERE id = ?", (plan_id,)).fetchone()
    if row is None:
        raise UseCaseError("plan_not_found", f"找不到计划 #{plan_id}", 404)
    with db:
        db.execute("DELETE FROM plans WHERE id = ? AND status = 'pending'", (plan_id,))
        _audit(db, True, "plan_discarded", f"待执行计划 #{plan_id} 已丢弃")


# ---------------------------------------------------------------------------
# 冲突演练用 RS
# ---------------------------------------------------------------------------

CONFLICT_PRESETS: dict[str, dict[str, str]] = {
    "app_key": {
        "id": CONFLICT_APP_RS,
        "name": "web-canary-conflict",
        "selector_json": json.dumps({"app": "canary"}, ensure_ascii=False),
        "note": "演练用标签冲突：选择器 app=canary 与 shop-svc 的 app=shop 无法同时满足",
    },
    "overlap": {
        "id": CONFLICT_OVERLAP_RS,
        "name": "web-v1-copy",
        "selector_json": json.dumps({"app": "shop", "release": "blue"}, ensure_ascii=False),
        "note": "演练用选择器重叠：与 web-v1 完全相同，交接后无法做到只命中新组",
    },
}


def create_conflict_rs(db: sqlite3.Connection, kind: str) -> dict[str, str]:
    preset = CONFLICT_PRESETS.get(kind)
    if preset is None:
        raise UseCaseError("bad_conflict_kind", f"未知冲突演练类型：{kind}", 400)
    db.execute(
        "INSERT OR IGNORE INTO replicasets(id, name, selector_json, desired, drill, note)"
        " VALUES (?,?,?,0,1,?)",
        (preset["id"], preset["name"], preset["selector_json"], preset["note"]),
    )
    db.commit()
    _audit(db, True, "drill_setup", f"已构造冲突演练 ReplicaSet：{preset['name']}")
    db.commit()
    return {"id": preset["id"], "name": preset["name"]}


def remove_drill_rs(db: sqlite3.Connection, rs_id: str) -> None:
    row = db.execute("SELECT * FROM replicasets WHERE id = ?", (rs_id,)).fetchone()
    if row is None:
        raise UseCaseError("rs_not_found", f"找不到 ReplicaSet：{rs_id}", 404)
    rs = _rs_dict(row)
    if not rs["drill"]:
        raise UseCaseError("not_drill_rs", "只能移除演练用 ReplicaSet。", 400)
    count = db.execute(
        "SELECT COUNT(*) AS c FROM pods WHERE rs_id = ?", (rs_id,)
    ).fetchone()["c"]
    if count:
        raise UseCaseError(
            "drill_rs_not_empty",
            f"{rs['name']} 仍有 {count} 个归属 Pod，请先处理后再移除（或直接重置样例）。",
            409,
        )
    with db:
        db.execute("DELETE FROM plans WHERE rs_id = ?", (rs_id,))
        db.execute("DELETE FROM replicasets WHERE id = ?", (rs_id,))
        _audit(db, True, "drill_teardown", f"已移除演练 ReplicaSet：{rs['name']}")


# ---------------------------------------------------------------------------
# IPAM：网段增/停/开放/撤除，演练 Service 的 ClusterIP 分配、释放与解析
# ---------------------------------------------------------------------------

def list_ip_blocks(db: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = db.execute("SELECT * FROM ip_blocks ORDER BY rowid").fetchall()
    return [_block_dict(r) for r in rows]


def list_services(db: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = db.execute("SELECT * FROM services ORDER BY rowid").fetchall()
    result = []
    for row in rows:
        svc = _svc_dict(row)
        result.append({
            "id": svc["id"],
            "name": svc["name"],
            "selector": svc["selector"],
            "selector_text": render_selector_text(svc["selector"]),
            "cluster_ip": svc["cluster_ip"],
            "drill": svc["drill"],
            "note": svc["note"],
        })
    return result


def add_ip_block(db: sqlite3.Connection, cidr_text: Any, note: str = "") -> dict[str, Any]:
    try:
        net = parse_ipv4_cidr(cidr_text)
    except CidrInvalid as exc:
        raise UseCaseError(exc.code, exc.message, 400) from exc

    cidr = net["cidr"]
    dup = db.execute(
        "SELECT id FROM ip_blocks WHERE cidr = ?", (cidr,)
    ).fetchall()
    block_id = "block-" + uuid.uuid4().hex[:12]
    note_text = (note or "").strip()[:300]

    with db:
        db.execute(
            "INSERT INTO ip_blocks(id, cidr, network_int, broadcast_int, prefix_len,"
            " status, seed, note) VALUES (?,?,?,?,?, 'open', 0, ?)",
            (
                block_id, cidr, net["network_int"], net["broadcast_int"],
                net["prefix_len"], note_text,
            ),
        )
        warn = f"；与已有网段 {cidr} 完全重叠（允许重叠）" if dup else ""
        _audit(db, True, "ip_block_added", f"添加 IPv4 网段 {cidr}{warn}，状态=开放分配")

    result = {
        "id": block_id,
        "block_id": block_id,
        "cidr": cidr,
        "status": "open",
        "usable_count": net["usable_count"],
        "first_usable": format_ipv4(net["first_usable_int"]),
        "last_usable": format_ipv4(net["last_usable_int"]),
        "overlaps_existing_cidr": bool(dup),
    }
    return result


def _get_block_or_404(db: sqlite3.Connection, block_id: str) -> sqlite3.Row:
    row = db.execute("SELECT * FROM ip_blocks WHERE id = ?", (block_id,)).fetchone()
    if row is None:
        raise UseCaseError("block_not_found", f"找不到网段：{block_id}", 404)
    return row


def set_ip_block_status(db: sqlite3.Connection, block_id: str, status: str) -> dict[str, Any]:
    if status not in ("open", "stopped"):
        raise UseCaseError("bad_block_status", f"未知网段状态：{status}", 400)
    row = _get_block_or_404(db, block_id)
    block = _block_dict(row)
    verb = "恢复开放分配" if status == "open" else "停止分配"

    if block["status"] == status:
        return {"id": block_id, "block_id": block_id, "cidr": block["cidr"],
                "status": status, "changed": False}

    with db:
        db.execute("UPDATE ip_blocks SET status = ? WHERE id = ?", (status, block_id))
        _audit(db, True, "ip_block_status", f"网段 {block['cidr']} {verb}（已分配的 ClusterIP 与后端不受影响）")
    return {"id": block_id, "block_id": block_id, "cidr": block["cidr"],
            "status": status, "changed": True}


def stop_ip_block(db: sqlite3.Connection, block_id: str) -> dict[str, Any]:
    return set_ip_block_status(db, block_id, "stopped")


def open_ip_block(db: sqlite3.Connection, block_id: str) -> dict[str, Any]:
    return set_ip_block_status(db, block_id, "open")


def _removal_blockers_locked(
    db: sqlite3.Connection, block: dict[str, Any]
) -> list[dict[str, Any]]:
    """撤除前置检查（调用方须持有 IMMEDIATE 写事务）。

    本网段可用范围 [network+1, broadcast-1] 内的每个现用 ClusterIP，
    都必须落在“另一个 status=open 网段”的可用主机范围内，否则该 Service 挡住撤除。
    """
    lo = block["network_int"] + 1
    hi = block["broadcast_int"] - 1
    rows = db.execute(
        "SELECT id, name, cluster_ip, cluster_ip_int FROM services"
        " WHERE cluster_ip_int <> 0 AND cluster_ip_int BETWEEN ? AND ?"
        " ORDER BY rowid",
        (lo, hi),
    ).fetchall()
    other_open = [
        _block_dict(r)
        for r in db.execute(
            "SELECT * FROM ip_blocks WHERE id <> ? AND status = 'open'",
            (block["id"],),
        ).fetchall()
    ]

    blockers: list[dict[str, Any]] = []
    for row in rows:
        ip_int = int(row["cluster_ip_int"])
        covered = any(
            ip_is_usable(ip_int, b["network_int"], b["broadcast_int"]) for b in other_open
        )
        if not covered:
            blockers.append({
                "service_id": row["id"],
                "id": row["id"],
                "service_name": row["name"],
                "name": row["name"],
                "cluster_ip": row["cluster_ip"],
            })
    return blockers


def remove_ip_block(db: sqlite3.Connection, block_id: str) -> dict[str, Any]:
    # 先确认存在（404 不必进事务重试）。
    row = _get_block_or_404(db, block_id)
    cidr = row["cidr"]

    def _work() -> dict[str, Any]:
        current = db.execute("SELECT * FROM ip_blocks WHERE id = ?", (block_id,)).fetchone()
        if current is None:
            raise UseCaseError("block_not_found", f"找不到网段：{block_id}", 404)
        block = _block_dict(current)
        blockers = _removal_blockers_locked(db, block)
        if blockers:
            names = "、".join(f"{b['service_name']}（{b['cluster_ip']}）" for b in blockers)
            message = (
                f"网段 {block['cidr']} 暂不能撤除：{len(blockers)} 个现用 ClusterIP"
                f"没有被“其他开放网段”的可用范围覆盖——{names}。"
                "请先删除/迁移这些演练 Service，或添加覆盖这些地址的开放重叠网段；网段已保留。"
            )
            _audit(db, False, "ip_block_remove_blocked",
                   f"撤除 {block['cidr']} 被 {len(blockers)} 个 Service 挡住：{names}")
            # 保留网段：把拒绝审计与“无变更”一起提交，再把 blockers 带给 API/页面。
            db.commit()
            raise UseCaseError(
                "block_in_use", message, 409,
                {
                    "blockers": blockers,
                    "blocking_services": blockers,
                    "block_id": block_id,
                    "cidr": block["cidr"],
                },
            )

        db.execute("DELETE FROM ip_blocks WHERE id = ?", (block_id,))
        _audit(
            db, True, "ip_block_removed",
            f"网段 {block['cidr']} 已撤除；原有 ClusterIP 与 Service 就绪后端不受影响",
        )
        return {"id": block_id, "block_id": block_id, "cidr": cidr, "removed": True}

    return _run_immediate(db, _work)


def _resolve_target_blocks(
    db: sqlite3.Connection,
    block_id: Any = None,
    cidr_text: Any = None,
) -> list[dict[str, Any]]:
    """分配候选网段：默认所有开放网段按入库顺序；可指定 block_id/cidr 定向。"""
    if block_id:
        row = _get_block_or_404(db, str(block_id))
        block = _block_dict(row)
        if not block["open"]:
            raise UseCaseError(
                "block_stopped",
                f"网段 {block['cidr']} 已停止分配，不能从中创建 Service；可先恢复开放。",
                409,
            )
        return [block]

    if cidr_text:
        try:
            net = parse_ipv4_cidr(cidr_text)
        except CidrInvalid as exc:
            raise UseCaseError(exc.code, exc.message, 400) from exc
        rows = db.execute(
            "SELECT * FROM ip_blocks WHERE cidr = ? ORDER BY rowid", (net["cidr"],)
        ).fetchall()
        if not rows:
            raise UseCaseError("block_not_found", f"找不到 CIDR 为 {net['cidr']} 的网段，请先添加。", 404)
        open_rows = [r for r in rows if r["status"] == "open"]
        if not open_rows:
            raise UseCaseError("block_stopped", f"网段 {net['cidr']} 均已停止分配。", 409)
        return [_block_dict(r) for r in open_rows]

    rows = db.execute(
        "SELECT * FROM ip_blocks WHERE status = 'open' ORDER BY rowid"
    ).fetchall()
    return [_block_dict(r) for r in rows]


def create_drill_service(
    db: sqlite3.Connection,
    selector: Any = None,
    selector_text: Any = None,
    name: Any = None,
    block_id: Any = None,
    cidr: Any = None,
) -> dict[str, Any]:
    try:
        sel = coerce_selector(selector, selector_text)
    except SelectorInvalid as exc:
        raise UseCaseError(exc.code, exc.message, 400) from exc

    clean_name = "" if name is None else str(name).strip()
    if clean_name and not (1 <= len(clean_name) <= 64):
        raise UseCaseError("bad_service_name", "Service 名称长度需在 1~64 之间。", 400)

    # 定向网段的 404/stopped 校验放在事务外先做一次，错误信息更直接；
    # 真正的分配仍在 IMMEDIATE 事务内重新读取，保证并发正确。
    _resolve_target_blocks(db, block_id, cidr)

    def _work() -> dict[str, Any]:
        blocks = _resolve_target_blocks(db, block_id, cidr)
        if not blocks:
            raise UseCaseError(
                "no_open_block",
                "当前没有“开放分配”的 IPv4 网段，无法分配 ClusterIP；请先在 ② 添加并开放网段。",
                409,
            )

        allocated_rows = db.execute(
            "SELECT cluster_ip_int FROM services WHERE cluster_ip_int <> 0"
        ).fetchall()
        allocated = [int(r["cluster_ip_int"]) for r in allocated_rows]

        chosen_ip: int | None = None
        chosen_block: dict[str, Any] | None = None
        for block in blocks:
            candidate = first_free_ip(
                block["network_int"] + 1,
                block["broadcast_int"] - 1,
                allocated,
            )
            if candidate is not None:
                chosen_ip = candidate
                chosen_block = block
                break

        if chosen_ip is None or chosen_block is None:
            total_blocks = db.execute("SELECT COUNT(*) AS c FROM ip_blocks").fetchone()["c"]
            raise UseCaseError(
                "address_exhausted",
                "创建失败：所有开放网段的可用 IPv4 地址都已分配（或没有开放网段）。"
                "请添加新的 /8~/30 CIDR、恢复已停止网段，或删除不用的演练 Service 回收 IP。",
                409,
                {"open_block_count": len(blocks), "total_block_count": total_blocks},
            )

        # 名称：未提供则在事务内生成唯一名；提供了就检查重名。
        if clean_name:
            exists = db.execute(
                "SELECT 1 FROM services WHERE name = ?", (clean_name,)
            ).fetchone()
            if exists:
                raise UseCaseError(
                    "service_name_exists",
                    f"已存在名为 {clean_name} 的 Service，请换一个名字。",
                    409,
                )
            svc_name = clean_name
        else:
            svc_name = f"drill-svc-{uuid.uuid4().hex[:8]}"
            # 极小概率撞名时换一个后缀。
            while db.execute("SELECT 1 FROM services WHERE name = ?", (svc_name,)).fetchone():
                svc_name = f"drill-svc-{uuid.uuid4().hex[:8]}"

        svc_id = "svc-" + uuid.uuid4().hex
        ip_text = format_ipv4(chosen_ip)
        note = (
            f"演练 Service：等值选择器 {render_selector_text(sel)}；"
            f"ClusterIP {ip_text} 由网段 {chosen_block['cidr']} 按需分配"
            "（跳过网络/广播地址，全局唯一）"
        )
        db.execute(
            "INSERT INTO services(id, name, selector_json, note,"
            " cluster_ip, cluster_ip_int, drill) VALUES (?,?,?,?,?,?,1)",
            (svc_id, svc_name, json.dumps(sel, ensure_ascii=False), note,
             ip_text, chosen_ip),
        )
        _audit(
            db, True, "service_created",
            f"新建演练 Service {svc_name}（{render_selector_text(sel)}），分配 ClusterIP {ip_text}"
            f"（来自 {chosen_block['cidr']}）",
        )
        return {
            "id": svc_id,
            "service_id": svc_id,
            "name": svc_name,
            "selector": sel,
            "cluster_ip": ip_text,
            "clusterIP": ip_text,
            "ip": ip_text,
            "allocated_ip": ip_text,
            "cluster_ip_int": chosen_ip,
            "block_id": chosen_block["id"],
            "cidr": chosen_block["cidr"],
            "drill": True,
        }

    result = _run_immediate(db, _work)

    # 提交后补一份实时就绪后端，方便调用方立刻核对“ClusterIP 能查到就绪后端”。
    try:
        lookup = lookup_cluster_ip(db, result["cluster_ip"])
        result["endpoint_uids"] = lookup["endpoint_uids"]
        result["ready_endpoint_count"] = len(lookup["endpoint_uids"])
    except UseCaseError:
        pass
    return result


def delete_service(db: sqlite3.Connection, service_id: str) -> dict[str, Any]:
    row = db.execute("SELECT * FROM services WHERE id = ?", (service_id,)).fetchone()
    if row is None:
        raise UseCaseError("service_not_found", f"找不到 Service：{service_id}", 404)
    svc = _svc_dict(row)
    if not svc["drill"]:
        raise UseCaseError(
            "protected_service",
            f"{svc['name']} 是初始样例 Service，不能从这里删除；可用“重置样例”恢复初始状态。",
            400,
        )

    def _work() -> dict[str, Any]:
        current = db.execute("SELECT * FROM services WHERE id = ?", (service_id,)).fetchone()
        if current is None:
            raise UseCaseError("service_not_found", f"找不到 Service：{service_id}", 404)
        current_svc = _svc_dict(current)
        if not current_svc["drill"]:
            raise UseCaseError("protected_service", "初始样例 Service 不允许删除。", 400)
        released_ip = current_svc["cluster_ip"]
        db.execute("DELETE FROM services WHERE id = ?", (service_id,))
        _audit(
            db, True, "service_deleted",
            f"删除演练 Service {current_svc['name']}，其 ClusterIP {released_ip} 已释放为全局空闲",
        )
        return {
            "id": service_id,
            "service_id": service_id,
            "name": current_svc["name"],
            "released_cluster_ip": released_ip,
            "deleted": True,
        }

    return _run_immediate(db, _work)


def lookup_cluster_ip(db: sqlite3.Connection, ip_text: Any) -> dict[str, Any]:
    try:
        ip_int = parse_ipv4_address(ip_text)
    except CidrInvalid as exc:
        raise UseCaseError(exc.code, exc.message, 400) from exc

    row = db.execute(
        "SELECT * FROM services WHERE cluster_ip_int = ? AND cluster_ip <> ''",
        (ip_int,),
    ).fetchone()
    if row is None:
        raise UseCaseError(
            "cluster_ip_not_found",
            f"ClusterIP {format_ipv4(ip_int)} 没有对应 Service（可能已删除并释放）。",
            404,
        )
    svc = _svc_dict(row)

    # 与首页 endpoints 完全一致的即时计算：Ready + 命中等值选择器。
    pod_rows = db.execute("SELECT * FROM pods").fetchall()
    endpoints = []
    for pod_row in pod_rows:
        pod = _pod_dict(pod_row)
        if pod["ready"] and matches(pod["labels"], svc["selector"]):
            endpoints.append({
                "uid": pod["uid"],
                "name": pod["name"],
                "ready": True,
                "rs_id": pod["rs_id"],
                "labels": pod["labels"],
            })

    return {
        "ip": format_ipv4(ip_int),
        "cluster_ip": format_ipv4(ip_int),
        "clusterIP": format_ipv4(ip_int),
        "service": {
            "id": svc["id"],
            "name": svc["name"],
            "selector": svc["selector"],
            "selector_text": render_selector_text(svc["selector"]),
            "cluster_ip": svc["cluster_ip"],
            "clusterIP": svc["cluster_ip"],
            "drill": svc["drill"],
        },
        "endpoints": endpoints,
        "endpoint_uids": [p["uid"] for p in endpoints],
        "ready_endpoint_count": len(endpoints),
    }
