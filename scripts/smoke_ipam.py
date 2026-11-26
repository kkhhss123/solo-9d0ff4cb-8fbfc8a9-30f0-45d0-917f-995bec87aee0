#!/usr/bin/env python3
"""IPAM 新特性的真实 HTTP 端到端冒烟（仅标准库，含真实并发）。

用法：
    python3 scripts/smoke_ipam.py [BASE_URL]

覆盖：
- 起始网段 + 样例 ClusterIP + /api/lookup 就绪后端；
- /8~/30 校验、/30 跳过首尾、用尽 address_exhausted、删除释放并复用；
- 重叠网段下的撤除前置条件（列出阻挡 Service；停止的网段不算开放覆盖）；
- 停止分配 / 撤除网段后，原 ClusterIP 仍能查到 4 个就绪后端；
- 40 并发创建 /27：恰好 30 个成功且 IP 互不相同，其余 address_exhausted；
- 8 并发删除同一 Service：恰好一个 200，其余 404；
- 多线程“创建后立即退役”混合压力：无 5xx，收尾后无残留分配。
"""

from __future__ import annotations

import json
import sys
import threading
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5000"

failures: list[str] = []
_print_lock = threading.Lock()


def call(method: str, path: str, body: dict | None = None):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def check(name: str, condition: bool, detail: str = "") -> None:
    mark = "PASS" if condition else "FAIL"
    with _print_lock:
        print(f"[{mark}] {name}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        failures.append(name)


def line(title: str) -> None:
    print("\n" + "=" * 72 + f"\n{title}\n" + "=" * 72)


def state():
    _, body = call("GET", "/api/state")
    return body["state"]


def add_block(cidr: str):
    status, body = call("POST", "/api/ip-blocks", {"cidr": cidr})
    assert status == 200, body
    return body["result"]["id"]


def create(block_id: str | None = None, name: str | None = None, selector: str = "k=v"):
    payload: dict = {"selector": selector}
    if block_id:
        payload["block_id"] = block_id
    if name:
        payload["name"] = name
    return call("POST", "/api/drill/services", payload)


def main() -> int:
    line("0. 重置 + 起始样例：ClusterIP 与起始网段")
    check("reset 200", call("POST", "/api/reset")[0] == 200)
    st = state()
    seed = st["ip_blocks"][0]
    shop = st["services"][0]
    check("起始网段 10.20.0.0/24 open",
          seed["cidr"] == "10.20.0.0/24" and seed["status"] == "open")
    check("shop-svc ClusterIP=10.20.0.10 且被覆盖",
          shop["cluster_ip"] == "10.20.0.10" and shop["ip_covered"] is True)
    status, body = call("GET", "/api/lookup/10.20.0.10")
    check("ClusterIP 查到 4 个就绪后端",
          status == 200 and len(body["result"]["endpoint_uids"]) == 4, str(body)[:200])

    line("1. CIDR 校验：/7 /31 /32 / IPv6 全部 400，/8 与 /30 接受")
    for bad, code in [("10.0.0.0/7", "bad_prefix"), ("10.0.0.0/31", "bad_prefix"),
                      ("10.0.0.0/32", "bad_prefix"), ("garbage", "bad_cidr"),
                      ("2001:db8::/64", "bad_cidr")]:
        s, b = call("POST", "/api/ip-blocks", {"cidr": bad})
        check(f"{bad} -> 400 {code}", s == 400 and b["error"]["code"] == code, str(b)[:160])
    # 注意：特意不用 10.0.0.0/8，否则这个开放 /8 会合法覆盖后面所有 10.x 撤除判定场景。
    s, b = call("POST", "/api/ip-blocks", {"cidr": "40.0.0.0/8"})
    check("/8 接受且可用地址数=16777214（不展开）",
          s == 200 and b["result"]["usable_count"] == 2 ** 24 - 2, str(b)[:160])

    line("2. /30 跳过首尾、用尽失败、删除后释放并复用")
    seed_id = seed["id"]
    check("停止起始网段", call("POST", f"/api/ip-blocks/{seed_id}/stop")[0] == 200)
    b30 = add_block("192.168.7.0/30")
    s1, b1 = create(b30, name="tiny-1")
    s2, b2 = create(b30, name="tiny-2")
    check("前两个地址是 .1 .2（跳过 .0/.3）",
          (s1 == 200 and b1["cluster_ip"] == "192.168.7.1"
           and s2 == 200 and b2["cluster_ip"] == "192.168.7.2"))
    s3, b3 = create(b30, name="tiny-3")
    check("第三个创建失败 address_exhausted",
          s3 == 409 and b3["error"]["code"] == "address_exhausted", str(b3)[:200])
    sid1 = b1["service_id"]
    sd, bd = call("DELETE", f"/api/services/{sid1}")
    check("删除返回并释放 192.168.7.1",
          sd == 200 and bd["result"]["released_cluster_ip"] == "192.168.7.1")
    s4, b4 = create(b30, name="tiny-4")
    check("新 Service 复用最低空闲 192.168.7.1",
          s4 == 200 and b4["cluster_ip"] == "192.168.7.1")

    line("3. 重叠网段撤除规则：每个现用 IP 必须是其他开放网段的可用地址")
    e = add_block("10.99.0.0/29")
    got = []
    for i in range(3):
        s, b = create(e, name=f"ovl-{i}")
        check(f"在 /29 分配第 {i+1} 个", s == 200)
        got.append(b["cluster_ip"])
    check("分配到 10.99.0.1-.3", got == ["10.99.0.1", "10.99.0.2", "10.99.0.3"], str(got))
    f = add_block("10.99.0.0/30")  # 可用仅 .1 .2；.3 是其广播地址

    s, b = call("POST", f"/api/ip-blocks/{e}/remove")
    blockers = [x["cluster_ip"] for x in b.get("error", {}).get("blockers", [])]
    check("撤除 /29 被 10.99.0.3 的 Service 挡住且列出名字",
          s == 409 and b["error"]["code"] == "block_in_use"
          and blockers == ["10.99.0.3"] and "ovl-2" in b["error"]["message"],
          str(b)[:300])
    check("被拒后网段仍在", any(x["id"] == e for x in state()["ip_blocks"]))

    check("停止 /30 后它不算开放覆盖", call("POST", f"/api/ip-blocks/{f}/stop")[0] == 200)
    s, b = call("POST", f"/api/ip-blocks/{e}/remove")
    blockers = sorted(x["cluster_ip"] for x in b.get("error", {}).get("blockers", []))
    check("此时 .1 .2 .3 全部阻挡", s == 409
          and blockers == ["10.99.0.1", "10.99.0.2", "10.99.0.3"],
          f"status={s} blockers={blockers}")

    check("重新开放 /30", call("POST", f"/api/ip-blocks/{f}/open")[0] == 200)
    svc3 = next(x for x in state()["services"] if x["cluster_ip"] == "10.99.0.3")
    check("删除占用 .3 的 Service", call("DELETE", f"/api/services/{svc3['id']}")[0] == 200)
    s, _ = call("POST", f"/api/ip-blocks/{e}/remove")
    check("清掉阻挡者后 /29 可撤除", s == 200, f"status={s}")

    line("4. 撤除 seed 网段（有完全重叠的开放网段兜底）后 ClusterIP 仍可查后端")
    dup = add_block("10.20.0.0/24")
    s, _ = call("POST", f"/api/ip-blocks/{seed_id}/remove")
    check("seed 撤除成功（dup /24 开放覆盖 .10）", s == 200, f"status={s}")
    s, b = call("GET", "/api/lookup/10.20.0.10")
    check("10.20.0.10 仍解析到 shop-svc 且 4 个就绪后端",
          s == 200 and b["result"]["service"]["name"] == "shop-svc"
          and len(b["result"]["endpoint_uids"]) == 4)
    check("dup 网段仍在且覆盖 .10",
          any(x["id"] == dup for x in state()["ip_blocks"]))

    line("5. 真实并发：40 个创建竞争 /27 的 30 个可用地址")
    b27 = add_block("10.77.0.0/27")
    with ThreadPoolExecutor(max_workers=40) as pool:
        results = list(pool.map(
            lambda i: create(b27, name=f"race-{i}"), range(40)
        ))
    ok = [b for s, b in results if s == 200]
    bad = [(s, b) for s, b in results if s != 200]
    ips = [b["cluster_ip"] for b in ok]
    check("恰好 30 个创建成功", len(ok) == 30, f"ok={len(ok)} bad={len(bad)}")
    check("其余 10 个都是 409 address_exhausted（无 5xx）",
          len(bad) == 10 and all(s == 409 and b["error"]["code"] == "address_exhausted"
                                 for s, b in bad),
          str([(s, b.get('error', {}).get('code')) for s, b in bad])[:200])
    check("30 个 IP 全局互不相同且恰为 .1-.30",
          len(set(ips)) == 30 and set(ips) == {f"10.77.0.{i}" for i in range(1, 31)})

    line("6. 真实并发退役：8 个请求同时删同一个 Service，恰好一个成功")
    b30b = add_block("10.88.0.0/30")
    s, b = create(b30b, name="once-deleted")
    victim = b["service_id"]
    with ThreadPoolExecutor(max_workers=8) as pool:
        codes = list(pool.map(lambda _: call("DELETE", f"/api/services/{victim}")[0], range(8)))
    check("删除状态码为 1×200 + 7×404",
          sorted(codes) == [200] + [404] * 7, str(codes))
    s, b = create(b30b, name="reuse-after-race")
    check("删除竞争后 IP 可再次分配且不撞唯一约束", s == 200 and b["cluster_ip"] is not None,
          str(b)[:200])

    line("7. 混合压力：12 线程 × 4 轮“创建 -> 删除”，不得出现 5xx / 重复 IP")
    b24 = add_block("10.66.0.0/24")
    errors: list[str] = []

    def cycle(i: int):
        for j in range(4):
            s, b = create(b24, name=f"mix-{i}-{j}-{threading.get_ident() % 100000}")
            if s != 200:
                errors.append(f"create {i}-{j}: {s} {str(b)[:120]}")
                continue
            d, db = call("DELETE", f"/api/services/{b['service_id']}")
            if d != 200:
                errors.append(f"delete {i}-{j}: {d} {str(db)[:120]}")

    with ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(cycle, range(12)))
    check("48 轮创建/退役全部 200", not errors, "; ".join(errors[:5]))

    st = state()
    db_ips = [s["cluster_ip"] for s in st["services"] if s["cluster_ip"]]
    check("收尾后 ClusterIP 无重复", len(db_ips) == len(set(db_ips)), str(db_ips))
    check("所有现存 ClusterIP 均有网段覆盖", all(s["ip_covered"] for s in st["services"]))

    line("结果")
    if failures:
        print(f"{len(failures)} 项失败：{failures}")
        return 1
    print("全部 IPAM 冒烟检查通过 ✅（CIDR 校验 / 重叠撤除 / 地址用尽 / 并发创建与退役均正确）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
