"""IPAM（ClusterIP / 网段）用例与端到端测试。

重点覆盖题目新增要求：
- /8~/30 CIDR 校验、网段可重叠；
- 从开放网段按需分配全局空闲 IP，跳过首尾地址，不展开大网段；
- 地址用尽创建失败；删除 Service 释放 IP；
- 停止分配 / 撤除网段不影响已有 ClusterIP 解析就绪后端；
- 撤除前置条件：现用 IP 必须是其他“开放”网段的可用地址，否则列出阻挡 Service；
- 并发创建 / 并发退役：同一 IP 全局只属于一个 Service，已分配 IP 始终有网段覆盖。
"""

from __future__ import annotations

import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from app import create_app
from app.db import BLOCK_SEED, connect
from app.domain import first_free_ip, parse_selector_text


# ---------------------------------------------------------------------------
# fixtures / 辅助
# ---------------------------------------------------------------------------

@pytest.fixture()
def app(tmp_path):
    application = create_app(db_path=tmp_path / "ipam.db")
    application.config.update(TESTING=True)
    yield application


@pytest.fixture()
def client(app):
    return app.test_client()


def state(client):
    resp = client.get("/api/state")
    assert resp.status_code == 200
    return resp.get_json()["state"]


def seed_block_id(client):
    blocks = state(client)["ip_blocks"]
    assert len(blocks) == 1
    assert blocks[0]["id"] == BLOCK_SEED
    return blocks[0]["id"]


def add_block(client, cidr):
    resp = client.post("/api/ip-blocks", json={"cidr": cidr})
    assert resp.status_code == 200, resp.get_json()
    return resp.get_json()["result"]["id"]


def stop_seed(client):
    bid = seed_block_id(client)
    assert client.post(f"/api/ip-blocks/{bid}/stop").status_code == 200
    return bid


def create_svc(client, selector="app=shop", **extra):
    body = {"selector": selector}
    body.update(extra)
    return client.post("/api/drill/services", json=body)


def run_threads(n, app, fn):
    """每个任务使用独立 test_client / DB 连接，模拟真实并发 HTTP 请求。"""
    barrier = threading.Barrier(n)

    def target(i):
        barrier.wait()
        with app.test_client() as c:
            return fn(c, i)

    with ThreadPoolExecutor(max_workers=n) as pool:
        return list(pool.map(target, range(n)))


# ---------------------------------------------------------------------------
# 播种
# ---------------------------------------------------------------------------

def test_seed_has_clusterip_and_start_block(client):
    st = state(client)
    svc = st["services"][0]
    assert svc["name"] == "shop-svc"
    assert svc["cluster_ip"] == "10.20.0.10"
    assert svc["ip_covered"] is True

    block = st["ip_blocks"][0]
    assert block["cidr"] == "10.20.0.0/24"
    assert block["status"] == "open" and block["open"] is True
    assert block["first_usable"] == "10.20.0.1"
    assert block["last_usable"] == "10.20.0.254"
    assert block["usable_count"] == 254
    # shop-svc 的 .10 计入本网段现用地址，且没有其他开放网段 -> 直接撤会被挡。
    assert block["used_count"] == 1
    assert block["removable"] is False
    assert [b["cluster_ip"] for b in block["blockers"]] == ["10.20.0.10"]


# ---------------------------------------------------------------------------
# CIDR / 选择器校验 + 纯算法
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("cidr,code", [
    ("10.0.0.0/7", "bad_prefix"),
    ("10.0.0.0/31", "bad_prefix"),
    ("10.0.0.0/32", "bad_prefix"),
    ("10.0.0.0/0", "bad_prefix"),
    ("not-a-cidr", "bad_cidr"),
    ("10.0.0.1/99", "bad_cidr"),
    ("2001:db8::/64", "bad_cidr"),
    ("", "cidr_required"),
])
def test_add_block_rejects_bad_cidr(client, cidr, code):
    resp = client.post("/api/ip-blocks", json={"cidr": cidr})
    assert resp.status_code == 400
    assert resp.get_json()["error"]["code"] == code


def test_add_block_accepts_slash8_and_slash30_and_canonicalizes_host_bits(client):
    r8 = client.post("/api/ip-blocks", json={"cidr": "10.0.0.0/8"})
    assert r8.status_code == 200
    assert r8.get_json()["result"]["usable_count"] == 2 ** 24 - 2  # 16777214

    r30 = client.post("/api/ip-blocks", json={"cidr": "192.168.7.9/30"})  # 带主机位
    assert r30.status_code == 200
    assert r30.get_json()["result"]["cidr"] == "192.168.7.8/30"

    # 完全相同的 CIDR 允许重复添加（重叠的特例）。
    again = client.post("/api/ip-blocks", json={"cidr": "10.0.0.0/8"})
    assert again.status_code == 200
    assert again.get_json()["result"]["overlaps_existing_cidr"] is True


def test_selector_text_parsing():
    assert parse_selector_text("app=shop") == {"app": "shop"}
    assert parse_selector_text("app=shop, release=blue") == {"app": "shop", "release": "blue"}
    assert parse_selector_text("app=shop，release=green") == {"app": "shop", "release": "green"}
    assert parse_selector_text("app==shop\nzone=a") == {"app": "shop", "zone": "a"}
    with pytest.raises(Exception):
        parse_selector_text("bare-token")
    with pytest.raises(Exception):
        parse_selector_text("")


def test_first_free_ip_skips_occupied_and_never_expands():
    # /30：lo=net+1, hi=bcast-1，只有两个可用地址。
    assert first_free_ip(1, 2, []) == 1
    assert first_free_ip(1, 2, [1]) == 2
    assert first_free_ip(1, 2, [1, 2]) is None
    # 乱序 / 重复占用也能正确找到空洞。
    assert first_free_ip(1, 5, [5, 2, 2, 1]) == 3
    # /8 量级的上界：空集合立刻返回首个地址，不枚举任何地址。
    huge_hi = 2 ** 24 - 2
    assert first_free_ip(1, huge_hi, []) == 1
    assert first_free_ip(1, huge_hi, list(range(1, 1000))) == 1000


# ---------------------------------------------------------------------------
# 分配：首尾跳过、全局唯一、用尽失败、删除释放复用
# ---------------------------------------------------------------------------

def test_slash30_skips_network_and_broadcast_and_exhausts(client):
    stop_seed(client)
    bid = add_block(client, "192.168.7.0/30")  # 可用仅 .1 .2

    r1 = create_svc(client, block_id=bid)
    r2 = create_svc(client, block_id=bid)
    assert [r1.get_json()["cluster_ip"], r2.get_json()["cluster_ip"]] == [
        "192.168.7.1", "192.168.7.2",
    ]
    # 明确没有把 .0（网络地址）或 .3（广播地址）分出去。
    r3 = create_svc(client, block_id=bid)
    assert r3.status_code == 409
    assert r3.get_json()["error"]["code"] == "address_exhausted"

    st = state(client)
    ips = {s["cluster_ip"] for s in st["services"] if s["drill"]}
    assert ips == {"192.168.7.1", "192.168.7.2"}


def test_slash29_allocates_six_hosts_only(client):
    stop_seed(client)
    bid = add_block(client, "10.9.9.0/29")  # .1..6
    ips = []
    for _ in range(6):
        r = create_svc(client, block_id=bid)
        assert r.status_code == 200, r.get_json()
        ips.append(r.get_json()["cluster_ip"])
    assert ips == [f"10.9.9.{i}" for i in range(1, 7)]
    assert create_svc(client, block_id=bid).status_code == 409


def test_slash8_allocation_is_on_demand_and_fast(client):
    bid = add_block(client, "10.0.0.0/8")
    started = time.monotonic()
    r1 = create_svc(client, block_id=bid)
    r2 = create_svc(client, block_id=bid)
    elapsed = time.monotonic() - started
    assert r1.get_json()["cluster_ip"] == "10.0.0.1"
    assert r2.get_json()["cluster_ip"] == "10.0.0.2"
    assert elapsed < 3.0  # 不允许展开 /8；慢测试在这里会暴露


def test_overlapping_blocks_share_global_free_space(client):
    stop_seed(client)
    a = add_block(client, "10.40.0.0/24")
    b = add_block(client, "10.40.0.0/25")  # 完全落在 A 前半段

    # 默认按添加顺序从 A 取 .1。
    assert create_svc(client).get_json()["cluster_ip"] == "10.40.0.1"
    # 定向到重叠的 B：必须看到 A 已占的 .1（全局空闲），分到 .2 而不是重复 .1。
    r = create_svc(client, block_id=b)
    assert r.get_json()["cluster_ip"] == "10.40.0.2"

    # 数据库层面也只有两行不同 IP。
    st = state(client)
    drill_ips = [s["cluster_ip"] for s in st["services"] if s["drill"]]
    assert len(drill_ips) == 2 and len(set(drill_ips)) == 2


def test_delete_releases_ip_and_lowest_free_is_reused(client):
    stop_seed(client)
    bid = add_block(client, "10.55.0.0/29")

    first = create_svc(client, block_id=bid).get_json()["result"]
    create_svc(client, block_id=bid)  # 占住 .2
    sid, ip1 = first["service_id"], first["cluster_ip"]
    assert ip1 == "10.55.0.1"

    d = client.delete(f"/api/services/{sid}")
    assert d.status_code == 200
    assert d.get_json()["result"]["released_cluster_ip"] == ip1

    # .1 重新成为最低空闲，新 Service 立即复用它（同一时刻仍只属于一个 Service）。
    again = create_svc(client, block_id=bid)
    assert again.get_json()["cluster_ip"] == ip1


def test_delete_unknown_and_seed_service_are_rejected(client):
    assert client.delete("/api/services/svc-nope").status_code == 404
    resp = client.delete("/api/services/svc-shop")
    assert resp.status_code == 400
    assert resp.get_json()["error"]["code"] == "protected_service"
    # 样例还在，IP 没变。
    assert state(client)["services"][0]["cluster_ip"] == "10.20.0.10"


def test_stop_block_excludes_it_from_allocation(client):
    seed = seed_block_id(client)
    small = add_block(client, "172.31.0.0/30")

    # 开放网段有两个：seed /24 在前，默认分配先吃 seed 的最低空闲 .1。
    assert create_svc(client).get_json()["cluster_ip"] == "10.20.0.1"

    # 停止 seed 后，默认分配落到 small。
    client.post(f"/api/ip-blocks/{seed}/stop")
    r = create_svc(client)
    assert r.get_json()["cluster_ip"] == "172.31.0.1"

    # 定向到已停止网段被拒绝。
    blocked = create_svc(client, block_id=small)
    # small 还有 .2，先正常占掉
    assert blocked.status_code == 200
    stopped_target = create_svc(client, block_id=seed)
    assert stopped_target.status_code == 409
    assert stopped_target.get_json()["error"]["code"] == "block_stopped"

    # 恢复开放后又能从 seed 分配（seed 的 .1 已占，给 .2）。
    client.post(f"/api/ip-blocks/{seed}/open")
    assert create_svc(client).get_json()["cluster_ip"] == "10.20.0.2"


# ---------------------------------------------------------------------------
# ClusterIP 解析就绪后端 + 撤除规则
# ---------------------------------------------------------------------------

def test_lookup_clusterip_returns_ready_endpoints(client):
    # 新建选择器 app=shop 的演练 Service：应立刻看到 4 个就绪后端。
    result = create_svc(client, name="shop-copy").get_json()["result"]
    ip = result["cluster_ip"]
    assert result["ready_endpoint_count"] == 4

    for path in (f"/api/lookup/{ip}", f"/api/lookup?ip={ip}", f"/api/ip/{ip}"):
        r = client.get(path)
        assert r.status_code == 200, path
        body = r.get_json()["result"]
        assert body["service"]["name"] == "shop-copy"
        assert len(body["endpoint_uids"]) == 4

    assert client.get("/api/lookup/10.20.0.99").status_code == 404
    assert client.get("/api/lookup/not-ip").status_code == 400


def test_stop_or_remove_block_keeps_clusterip_endpoints(client):
    seed = seed_block_id(client)

    # 加一个完全重叠的开放网段，使 seed 可被安全撤除。
    dup = add_block(client, "10.20.0.0/24")

    # 仅停止分配：解析不受影响。
    assert client.post(f"/api/ip-blocks/{seed}/stop").status_code == 200
    r = client.get("/api/lookup/10.20.0.10")
    assert r.status_code == 200 and len(r.get_json()["result"]["endpoint_uids"]) == 4

    # 撤除 seed：shop-svc 的 .10 被 dup 开放网段覆盖 -> 允许；解析依旧。
    removed = client.post(f"/api/ip-blocks/{seed}/remove")
    assert removed.status_code == 200, removed.get_json()
    r = client.get("/api/lookup/10.20.0.10")
    assert r.status_code == 200 and len(r.get_json()["result"]["endpoint_uids"]) == 4

    st = state(client)
    assert [b["id"] for b in st["ip_blocks"]] == [dup]
    shop = next(s for s in st["services"] if s["id"] == "svc-shop")
    assert shop["ip_covered"] is True


def test_remove_block_blocked_lists_services_and_keeps_block(client):
    stop_seed(client)  # 避免 seed 干扰
    e = add_block(client, "10.9.9.0/29")
    for i in range(3):
        create_svc(client, block_id=e, name=f"blocker-{i}")  # .1 .2 .3
    f = add_block(client, "10.9.9.0/30")                    # 可用仅 .1 .2

    resp = client.post(f"/api/ip-blocks/{e}/remove")
    assert resp.status_code == 409
    err = resp.get_json()["error"]
    assert err["code"] == "block_in_use"
    # .3 是 /30 的广播地址，不是其“可用地址” -> 只有 .3 的 Service 挡撤除。
    assert [b["cluster_ip"] for b in err["blockers"]] == ["10.9.9.3"]
    assert "blocker-2" in err["message"]

    st = state(client)
    assert any(b["id"] == e for b in st["ip_blocks"])  # 网段保留
    block = next(b for b in st["ip_blocks"] if b["id"] == e)
    assert [x["service_name"] for x in block["blockers"]] == ["blocker-2"]

    # 其他网段“停止分配”后不算开放覆盖：.1 .2 .3 全部成为阻挡者。
    client.post(f"/api/ip-blocks/{f}/stop")
    err = client.post(f"/api/ip-blocks/{e}/remove").get_json()["error"]
    assert sorted(b["cluster_ip"] for b in err["blockers"]) == [
        "10.9.9.1", "10.9.9.2", "10.9.9.3",
    ]

    # 恢复 f 开放，删掉 .3 的 Service 后即可撤除。
    client.post(f"/api/ip-blocks/{f}/open")
    svc3 = next(
        s for s in state(client)["services"] if s["cluster_ip"] == "10.9.9.3"
    )
    assert client.delete(f"/api/services/{svc3['id']}").status_code == 200
    ok = client.post(f"/api/ip-blocks/{e}/remove")
    assert ok.status_code == 200, ok.get_json()


def test_remove_exact_duplicate_overlap_succeeds(client):
    stop_seed(client)
    a = add_block(client, "172.20.0.0/24")
    create_svc(client, block_id=a)
    b = add_block(client, "172.20.0.0/24")  # 完全重叠
    r = client.post(f"/api/ip-blocks/{a}/remove")
    assert r.status_code == 200, r.get_json()
    # IP 仍被 b 覆盖。
    svc = [s for s in state(client)["services"] if s["drill"]][0]
    assert svc["ip_covered"] is True
    assert svc["covering_block_ids"] == [b]


# ---------------------------------------------------------------------------
# 网页表单链路
# ---------------------------------------------------------------------------

def test_web_ipam_form_flow_add_create_blocked_remove_delete(client):
    # 添加网段（表单）
    r = client.post("/ip-blocks/add", data={"cidr": "10.77.0.0/29", "note": "网页"})
    assert r.status_code == 302 and r.headers["Location"].endswith("#ipam-panel")

    # 非法 CIDR 回到页面并红字
    r = client.post("/ip-blocks/add", data={"cidr": "10.0.0.0/31"}, follow_redirects=True)
    assert r.status_code == 200 and "只允许 /8 到 /30" in r.get_data(as_text=True)

    # 停掉起始网段，使随后的表单新建只能落到 /29
    bid = next(b["id"] for b in state(client)["ip_blocks"] if b["cidr"] == "10.77.0.0/29")
    assert client.post(f"/ip-blocks/{BLOCK_SEED}/stop").status_code == 302

    # 创建演练 Service（选择器命中 shop，4 后端），IP 为 /29 首个可用 .1
    r = client.post("/services/create", data={"name": "web-drill", "selector_text": "app=shop"})
    assert r.status_code == 302
    st = state(client)
    web_drill = next(s for s in st["services"] if s["name"] == "web-drill")
    assert web_drill["cluster_ip"] == "10.77.0.1"
    html = client.get("/").get_data(as_text=True)
    assert "web-drill" in html and "10.77.0.1" in html

    # 无其他开放重叠网段 -> 表单“尝试撤除”被后端拒绝，页面列出阻挡 Service
    r = client.post(f"/ip-blocks/{bid}/remove", follow_redirects=True)
    html = r.get_data(as_text=True)
    assert "暂不能撤除" in html and "web-drill" in html
    assert "blocker-box" in html

    # 删除阻挡的演练 Service（表单）-> IP 释放 -> 网段可撤除（表单）
    assert client.post(f"/services/{web_drill['id']}/delete").status_code == 302
    r = client.post(f"/ip-blocks/{bid}/remove", follow_redirects=True)
    assert "已撤除" in r.get_data(as_text=True)


def test_home_page_contains_ipam_panel(client):
    html = client.get("/").get_data(as_text=True)
    assert "② ClusterIP 与网段管理" in html
    assert "10.20.0.0/24" in html and "10.20.0.10" in html
    assert "新建演练 Service" in html


# ---------------------------------------------------------------------------
# 重置
# ---------------------------------------------------------------------------

def test_reset_restores_ipam_seed(client):
    client.post("/api/ip-blocks", json={"cidr": "10.9.9.0/24"})
    create_svc(client, name="temp")
    assert client.post("/api/reset").status_code == 200
    st = state(client)
    assert len(st["ip_blocks"]) == 1
    assert st["ip_blocks"][0]["cidr"] == "10.20.0.0/24"
    assert len(st["services"]) == 1
    assert st["services"][0]["cluster_ip"] == "10.20.0.10"


# ---------------------------------------------------------------------------
# 并发：创建竞争 + 创建/退役混合压力
# ---------------------------------------------------------------------------

def test_concurrent_creates_assign_each_ip_to_one_service(app, client):
    stop_seed(client)
    bid = add_block(client, "10.50.0.0/27")  # 30 个可用地址

    n = 40
    results = run_threads(
        n, app, lambda c, i: c.post(
            "/api/drill/services",
            json={"name": f"race-{i}", "selector": "k=v", "block_id": bid},
        )
    )

    statuses = [r.status_code for r in results]
    assert all(s in (200, 409) for s in statuses), statuses
    ok = [r.get_json() for r in results if r.status_code == 200]
    exhausted = [r for r in results if r.status_code == 409]
    assert len(ok) == 30
    assert len(exhausted) == 10
    assert all(r.get_json()["error"]["code"] == "address_exhausted" for r in exhausted)

    ips = [body["cluster_ip"] for body in ok]
    assert len(ips) == len(set(ips)) == 30  # 同一 IP 没有分给两个 Service
    assert set(ips) == {f"10.50.0.{i}" for i in range(1, 31)}

    # 数据库唯一索引层面也没有重复。
    db = connect(app.config["DB_PATH"])
    dup = db.execute(
        "SELECT cluster_ip, COUNT(*) c FROM services WHERE cluster_ip <> ''"
        " GROUP BY cluster_ip HAVING c > 1"
    ).fetchall()
    assert dup == []
    db.close()


def test_concurrent_delete_same_service_exactly_one_wins(app, client):
    stop_seed(client)
    bid = add_block(client, "10.51.0.0/30")
    created = create_svc(client, block_id=bid).get_json()["result"]
    sid, ip = created["service_id"], created["cluster_ip"]

    results = run_threads(8, app, lambda c, i: c.delete(f"/api/services/{sid}"))
    codes = [r.status_code for r in results]
    assert codes.count(200) == 1
    assert codes.count(404) == 7

    # IP 已释放：再建一个拿回同一个 IP，而不是报唯一约束错误。
    again = create_svc(client, block_id=bid)
    assert again.status_code == 200
    assert again.get_json()["cluster_ip"] == ip


def test_concurrent_create_and_retire_keeps_uniqueness_and_coverage(app, client):
    stop_seed(client)
    add_block(client, "10.60.0.0/24")  # 254 个可用，12 线程顺序 create->delete 不会耗尽

    violations: list[str] = []
    stop_monitor = threading.Event()

    def monitor():
        db = connect(app.config["DB_PATH"])
        while not stop_monitor.wait(0.005):
            dup = db.execute(
                "SELECT cluster_ip, COUNT(*) c FROM services WHERE cluster_ip <> ''"
                " GROUP BY cluster_ip HAVING c > 1"
            ).fetchall()
            if dup:
                violations.append(f"duplicate cluster_ip: {[tuple(r) for r in dup]}")
            uncovered = db.execute(
                "SELECT s.name, s.cluster_ip FROM services s"
                " WHERE s.cluster_ip_int <> 0 AND NOT EXISTS ("
                "   SELECT 1 FROM ip_blocks b"
                "   WHERE b.network_int < s.cluster_ip_int"
                "     AND s.cluster_ip_int < b.broadcast_int)"
            ).fetchall()
            if uncovered:
                violations.append(f"uncovered allocations: {[tuple(r) for r in uncovered]}")
        db.close()

    monitor_thread = threading.Thread(target=monitor, daemon=True)
    monitor_thread.start()

    workers, cycles = 12, 8

    def worker(c, i):
        outcomes = []
        for j in range(cycles):
            r = c.post("/api/drill/services", json={
                "name": f"mix-{i}-{j}-{threading.get_ident() % 10000}",
                "selector": "app=shop",
            })
            outcomes.append(r.status_code)
            if r.status_code == 200:
                sid = r.get_json()["service_id"]
                d = c.delete(f"/api/services/{sid}")
                outcomes.append(d.status_code)
        return outcomes

    all_outcomes = run_threads(workers, app, worker)
    stop_monitor.set()
    monitor_thread.join(timeout=2)

    flat = [code for outcomes in all_outcomes for code in outcomes]
    assert all(code == 200 for code in flat), set(flat)
    assert not violations, violations

    # 所有“即建即删”的 Service 都退役后，只剩样例 Service，没有残留分配。
    st = state(client)
    assert len(st["services"]) == 1
    assert st["services"][0]["id"] == "svc-shop"


def test_concurrent_disjoint_deletes_and_creates(app, client):
    """20 个不同 Service 并发退役，同时 20 个创建并发进行。"""
    stop_seed(client)
    bid = add_block(client, "10.61.0.0/26")  # 62 可用

    pre_ids = []
    for i in range(20):
        r = create_svc(client, block_id=bid, name=f"pre-{i}")
        assert r.status_code == 200
        pre_ids.append(r.get_json()["service_id"])

    barrier = threading.Barrier(40)

    def delete_task(i):
        barrier.wait()
        with app.test_client() as c:
            return ("d", c.delete(f"/api/services/{pre_ids[i]}").status_code)

    def create_task(i):
        barrier.wait()
        with app.test_client() as c:
            r = c.post("/api/drill/services", json={
                "name": f"new-{i}", "selector": "k=v", "block_id": bid,
            })
            return ("c", r)

    # 40 个任务必须一次性全部提交，否则 Barrier(40) 会因分两批 map 而死锁。
    with ThreadPoolExecutor(max_workers=40) as pool:
        futures = [pool.submit(delete_task, i) for i in range(20)]
        futures += [pool.submit(create_task, i) for i in range(20)]
        outcomes = [f.result(timeout=30) for f in futures]

    delete_codes = [code for kind, code in outcomes if kind == "d"]
    create_results = [resp for kind, resp in outcomes if kind == "c"]
    assert delete_codes == [200] * 20
    assert all(r.status_code == 200 for r in create_results), [
        r.get_json() for r in create_results if r.status_code != 200
    ]
    new_ips = [r.get_json()["cluster_ip"] for r in create_results]
    assert len(set(new_ips)) == 20

    db = connect(app.config["DB_PATH"])
    try:
        assert db.execute(
            "SELECT COUNT(*) c FROM services WHERE drill = 1"
        ).fetchone()["c"] == 20
        assert db.execute(
            "SELECT COUNT(*) FROM ("
            " SELECT cluster_ip FROM services WHERE cluster_ip <> ''"
            " GROUP BY cluster_ip HAVING COUNT(*) > 1)"
        ).fetchone()[0] == 0
    finally:
        db.close()
