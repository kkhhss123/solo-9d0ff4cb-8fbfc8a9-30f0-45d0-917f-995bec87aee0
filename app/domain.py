"""纯领域逻辑：等值标签选择器、命中判定、交接标签规划、副本计划核对。

本模块不依赖 Flask / SQLite，方便单独测试。
这里的选择器只支持 Kubernetes 的 equality-based（等值）要求：
``{"app": "shop", "release": "blue"}`` 表示 ``app=shop AND release=blue``。
"""

from __future__ import annotations

import ipaddress
import re
from typing import Any, Mapping, Sequence

Labels = dict[str, str]
Selector = dict[str, str]

# 题目只允许 /8 ~ /30 的 IPv4 CIDR。
MIN_PREFIX_LEN = 8
MAX_PREFIX_LEN = 30


class HandoverImpossible(Exception):
    """标签层面无法完成“保 Service、只命中新 RS”的交接。"""

    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message
        super().__init__(message)


class CidrInvalid(Exception):
    """CIDR / 前缀长度 / IP 不合法。"""

    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message
        super().__init__(message)


class SelectorInvalid(Exception):
    """等值选择器文本无法解析。"""

    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message
        super().__init__(message)


def matches(labels: Mapping[str, str] | None, selector: Mapping[str, str] | None) -> bool:
    """Pod 标签是否满足等值选择器（所有 key=value 同时成立）。"""
    labels = labels or {}
    selector = selector or {}
    return all(labels.get(key) == value for key, value in selector.items())


def selector_text(selector: Mapping[str, str] | None) -> str:
    if not selector:
        return "（空选择器，命中全部 Pod）"
    return ", ".join(f"{key}={value}" for key, value in selector.items())


def plan_handover_labels(
    pod_labels: Mapping[str, str],
    *,
    source: Mapping[str, Any],
    target: Mapping[str, Any],
    replicasets: Sequence[Mapping[str, Any]],
    services: Sequence[Mapping[str, Any]],
) -> Labels:
    """计算交接后的新标签。

    约束（按演练要求）：
    1. 新标签必须命中 ``target`` ReplicaSet；
    2. 交接前命中的每一个 Service（“原 Service”）交接后仍须命中；
    3. 在所有 ReplicaSet 中只命中 ``target``。

    做法：先写入目标选择器要求的键值；Service 选择器固定的键不允许被改坏；
    随后逐个解除对其它 ReplicaSet 的命中，优先删除未被目标/Service 锁定的键。
    如果某个多余命中的选择器键全部被锁定、无法解除，则判定为标签冲突并报错，
    调用方必须保证此时不写入任何变更。
    """
    if source["id"] == target["id"]:
        raise HandoverImpossible("same_replicaset", "该 Pod 已归属目标 ReplicaSet，无需交接。")

    labels: Labels = dict(pod_labels)

    # 交接前该 Pod 命中的 Service，交接后必须继续命中（保留流量）。
    kept_services = [svc for svc in services if matches(labels, svc["selector"])]

    # 1) 满足目标 ReplicaSet 的等值选择器（直接对齐键值）。
    for key, value in target["selector"].items():
        labels[key] = value

    # 目标选择器与 Service 选择器对同一个键给出不同值 => 无解的标签冲突。
    for svc in kept_services:
        for key, wanted in svc["selector"].items():
            if labels.get(key) != wanted:
                target_value = target["selector"].get(key)
                if target_value is not None and target_value != wanted:
                    detail = (
                        f"Service {svc['name']} 要求 {key}={wanted!r}，"
                        f"目标 ReplicaSet {target['name']} 要求 {key}={target_value!r}"
                    )
                else:
                    detail = f"调整标签后无法继续满足 Service {svc['name']} 的 {key}={wanted!r}"
                raise HandoverImpossible(
                    "label_conflict",
                    "标签冲突："
                    + detail
                    + "，两组等值要求无法同时成立。"
                    "若强行对齐新控制器，Pod 会掉出原 Service 名单；因此保留原状。",
                )

    # 被目标选择器或必须保留的 Service 锁定的键，不能删除/改值。
    pinned: set[str] = set(target["selector"].keys())
    for svc in kept_services:
        pinned.update(svc["selector"].keys())

    # 2) 解除对其它 ReplicaSet 的命中，确保“只命中新 ReplicaSet”。
    others = [rs for rs in replicasets if rs["id"] != target["id"]]
    # 先处理旧组，报错信息更贴近值班场景。
    others.sort(key=lambda rs: (rs["id"] != source["id"], rs.get("name", "")))

    while True:
        hit = next((rs for rs in others if matches(labels, rs["selector"])), None)
        if hit is None:
            break

        breakable = [key for key in hit["selector"].keys() if key not in pinned]
        if not breakable:
            raise HandoverImpossible(
                "selector_overlap",
                "标签冲突：对齐目标选择器后，Pod 仍会命中 ReplicaSet "
                f"{hit['name']}（其选择器 {selector_text(hit['selector'])}），"
                "而该选择器的每个标签键都被目标选择器或原 Service 选择器锁定，"
                "无法在不破坏“命中新 ReplicaSet / 留在原 Service”的前提下解除命中。"
                "因此无法做到只命中新 ReplicaSet，已保留原状。",
            )

        # 命中中的选择器，删掉其中一个未锁定的键即可解除命中。
        labels.pop(breakable[0], None)

    # 3) 最终校验（防御性，正常路径下一定通过）。
    if not matches(labels, target["selector"]):
        raise HandoverImpossible(
            "label_conflict", "内部校验失败：新标签未命中目标 ReplicaSet，已保留原状。"
        )
    extra_rs = [
        rs["name"]
        for rs in replicasets
        if rs["id"] != target["id"] and matches(labels, rs["selector"])
    ]
    if extra_rs:
        raise HandoverImpossible(
            "selector_overlap",
            "标签冲突：交接后仍会命中其它 ReplicaSet：" + "、".join(extra_rs) + "。已保留原状。",
        )
    lost_svc = [svc["name"] for svc in kept_services if not matches(labels, svc["selector"])]
    if lost_svc:
        raise HandoverImpossible(
            "label_conflict",
            "标签冲突：交接后 Pod 会掉出原 Service：" + "、".join(lost_svc) + "。已保留原状。",
        )

    return labels


def choose_delete_uids(owned_pods: Sequence[Mapping[str, Any]], delete_count: int) -> list[str]:
    """缩容时给出确定的删除顺序：未就绪优先，其次按入库顺序（rowid/seq）。"""
    ordered = sorted(
        owned_pods,
        key=lambda pod: (1 if pod["ready"] else 0, pod.get("seq", 0), pod["name"]),
    )
    return [pod["uid"] for pod in ordered[: max(0, delete_count)]]


def plan_is_stale(
    *,
    basis_desired: int,
    basis_uids: Sequence[str],
    current_desired: int,
    current_uids: Sequence[str],
) -> tuple[bool, list[str]]:
    """计划依据（期望数 + 生成时的归属 UID 集合）是否已变化。

    返回 (是否过期, 变化说明列表)。这是“交接后旧计划必须退回重算”的判定核心。
    """
    changes: list[str] = []
    if int(basis_desired) != int(current_desired):
        changes.append(f"期望副本数 {basis_desired} → {current_desired}")

    old_set = set(basis_uids)
    new_set = set(current_uids)
    if old_set != new_set:
        removed = sorted(old_set - new_set)
        added = sorted(new_set - old_set)
        parts = []
        if removed:
            parts.append("移走 " + "、".join(short_uid(u) for u in removed))
        if added:
            parts.append("新增 " + "、".join(short_uid(u) for u in added))
        changes.append("Pod 归属集合变化（" + "；".join(parts) + "）")

    return bool(changes), changes


def short_uid(uid: str, length: int = 8) -> str:
    return uid if len(uid) <= length else uid[:length] + "…"


# ---------------------------------------------------------------------------
# IPAM：CIDR 校验、可用范围、按需找空闲 IP（绝不展开整个网段）
# ---------------------------------------------------------------------------

def parse_ipv4_cidr(text: Any) -> dict[str, Any]:
    """校验并规范化一个 IPv4 CIDR，只接受 /8~/30。

    返回 network/broadcast 的整数表示，数据库直接存整数做范围比较。
    不调用 ``net.hosts()``，因此 /8 也不会被展开。
    """
    raw = "" if text is None else str(text).strip()
    if not raw:
        raise CidrInvalid("cidr_required", "请填写要添加的 CIDR，例如 10.20.0.0/24（仅支持 IPv4 /8~/30）。")
    if "/" not in raw:
        raise CidrInvalid(
            "bad_cidr",
            f"CIDR {raw!r} 缺少“/前缀长度”，正确示例：10.20.0.0/24（仅支持 IPv4 /8~/30）。",
        )
    try:
        net = ipaddress.IPv4Network(raw, strict=False)
    except (ipaddress.AddressValueError, ipaddress.NetmaskValueError, ValueError) as exc:
        raise CidrInvalid(
            "bad_cidr",
            f"无法识别的 IPv4 CIDR：{raw!r}。正确示例：10.20.0.0/24；仅支持 IPv4 /8~/30。",
        ) from exc

    prefix = int(net.prefixlen)
    if prefix < MIN_PREFIX_LEN or prefix > MAX_PREFIX_LEN:
        raise CidrInvalid(
            "bad_prefix",
            f"只允许 /{MIN_PREFIX_LEN} 到 /{MAX_PREFIX_LEN} 的 CIDR；"
            f"{raw!r} 的前缀是 /{prefix}，已拒绝（/31、/32 没有“首尾之外”的可用主机地址）。",
        )

    network_int = int(net.network_address)
    broadcast_int = int(net.broadcast_address)
    return {
        "cidr": str(net),
        "prefix_len": prefix,
        "network_int": network_int,
        "broadcast_int": broadcast_int,
        # 可用主机范围：跳过网络地址（首）与广播地址（尾）。
        "first_usable_int": network_int + 1,
        "last_usable_int": broadcast_int - 1,
        "usable_count": max(0, broadcast_int - network_int - 1),
    }


def parse_ipv4_address(text: Any) -> int:
    """把单个 IPv4 文本转成整数，非法时抛 CidrInvalid。"""
    raw = "" if text is None else str(text).strip()
    if not raw:
        raise CidrInvalid("ip_required", "请填写 IPv4 地址。")
    try:
        return int(ipaddress.IPv4Address(raw))
    except (ipaddress.AddressValueError, ValueError) as exc:
        raise CidrInvalid("bad_ip", f"无法识别的 IPv4 地址：{raw!r}。") from exc


def format_ipv4(value: int | str) -> str:
    if isinstance(value, str):
        return value
    return str(ipaddress.IPv4Address(int(value)))


def ip_is_usable(ip_int: int, network_int: int, broadcast_int: int) -> bool:
    """IP 是否落在该网段的“可用主机范围”（严格排除网络地址与广播地址）。"""
    return network_int < int(ip_int) < broadcast_int


def first_free_ip(
    first_usable_int: int,
    last_usable_int: int,
    allocated_ints: Sequence[int],
) -> int | None:
    """在 ``[first_usable_int, last_usable_int]`` 内按需找第一个全局空闲 IP。

    只扫描“该范围内已经分配的地址”这个小集合，按序跳过已占用点；
    复杂度 O(k log k)，k = 范围内现有分配数，**与网段总大小无关**，
    所以 /8（一千六百多万个地址）也不会被预先展开。
    找不到（范围内全部分配完）返回 None。
    """
    lo = int(first_usable_int)
    hi = int(last_usable_int)
    if lo > hi:
        return None

    occupied = sorted({int(ip) for ip in allocated_ints if lo <= int(ip) <= hi})
    candidate = lo
    for used in occupied:
        if used < candidate:
            continue
        if used > candidate:
            # candidate 没有被占用，是一个空洞。
            break
        # used == candidate：被占，继续往后。
        candidate += 1
        if candidate > hi:
            return None
    return candidate if candidate <= hi else None


_SELECTOR_PART_RE = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._/-]*?)\s*={1,2}\s*(.*?)\s*$")
_SELECTOR_SPLIT_RE = re.compile(r"[,，;；\n\r\t ]+")


def parse_selector_text(text: Any) -> dict[str, str]:
    """把 ``app=shop,release=blue`` 这样的等值选择器文本解析成 dict。

    支持逗号（中英文）、分号、空白/换行分隔；兼容 ``==``。
    所有条件 AND，与 Kubernetes equality-based selector 语义一致。
    """
    if text is None:
        raise SelectorInvalid("bad_selector", "请填写等值标签选择器，例如 app=shop,release=blue。")
    raw = str(text).strip()
    if not raw:
        raise SelectorInvalid("bad_selector", "请至少填写一个等值标签条件，例如 app=shop。")

    selector: dict[str, str] = {}
    parts = [p for p in _SELECTOR_SPLIT_RE.split(raw) if p]
    for part in parts:
        match = _SELECTOR_PART_RE.match(part)
        if not match:
            raise SelectorInvalid(
                "bad_selector",
                f"条件 {part!r} 不是合法的等值标签（应为 key=value，多个条件用逗号或空格分隔）。",
            )
        key, value = match.group(1), match.group(2)
        if not key:
            raise SelectorInvalid("bad_selector", f"条件 {part!r} 的标签键为空。")
        if key in selector and selector[key] != value:
            raise SelectorInvalid(
                "bad_selector",
                f"标签键 {key} 出现了冲突取值：{selector[key]!r} 与 {value!r}。",
            )
        selector[key] = value

    if not selector:
        raise SelectorInvalid("bad_selector", "请至少填写一个 key=value 条件。")
    return selector


def coerce_selector(
    selector: Any = None,
    selector_text: Any = None,
) -> dict[str, str]:
    """统一 API 入参：dict / JSON 字符串 / 文本 / ["k=v", ...] 都能吃。"""
    if isinstance(selector, Mapping):
        result: dict[str, str] = {}
        for key, value in selector.items():
            if not str(key).strip():
                raise SelectorInvalid("bad_selector", "选择器里存在空标签键。")
            result[str(key).strip()] = "" if value is None else str(value)
        if not result:
            raise SelectorInvalid("bad_selector", "选择器不能为空，请至少提供一个 key=value。")
        return result

    if isinstance(selector, (list, tuple)):
        joined = ",".join(str(item) for item in selector)
        return parse_selector_text(joined)

    if selector is not None and str(selector).strip():
        return parse_selector_text(selector)

    if selector_text is not None and str(selector_text).strip():
        return parse_selector_text(selector_text)

    raise SelectorInvalid(
        "bad_selector", "请填写等值标签选择器（selector），例如 {'app': 'shop'} 或 app=shop。"
    )
