"""SQLite 连接、建表与样例数据。"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from .domain import parse_ipv4_address, parse_ipv4_cidr

SCHEMA = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS replicasets (
    id            TEXT PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    selector_json TEXT NOT NULL,
    desired       INTEGER NOT NULL CHECK (desired >= 0),
    drill         INTEGER NOT NULL DEFAULT 0,
    note          TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS pods (
    uid         TEXT PRIMARY KEY,          -- 交接前后 UID 不变
    name        TEXT NOT NULL UNIQUE,
    labels_json TEXT NOT NULL,
    ready       INTEGER NOT NULL,          -- 就绪状态，交接时保留
    rs_id       TEXT NOT NULL REFERENCES replicasets(id) ON DELETE RESTRICT,
    created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS services (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    selector_json   TEXT NOT NULL,
    note            TEXT NOT NULL DEFAULT '',
    cluster_ip      TEXT NOT NULL DEFAULT '',   -- 全局唯一的 IPv4 ClusterIP
    cluster_ip_int  INTEGER NOT NULL DEFAULT 0, -- 整数形式，便于网段范围比较
    drill           INTEGER NOT NULL DEFAULT 0  -- 1=页面新建的演练 Service，可删除并回收 IP
);

-- IPv4 网段池：允许互相重叠；status=open 才参与新分配，stopped 只停止新分配。
CREATE TABLE IF NOT EXISTS ip_blocks (
    id            TEXT PRIMARY KEY,
    cidr          TEXT NOT NULL,
    network_int   INTEGER NOT NULL,
    broadcast_int INTEGER NOT NULL,
    prefix_len    INTEGER NOT NULL,
    status        TEXT NOT NULL DEFAULT 'open', -- open | stopped
    seed          INTEGER NOT NULL DEFAULT 0,
    note          TEXT NOT NULL DEFAULT '',
    created_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 注意：services.cluster_ip 的部分唯一索引在 _migrate() 中、
-- 老库 ALTER TABLE 补列之后再创建，避免旧 schema 启动时“no such column”。

CREATE TABLE IF NOT EXISTS handovers (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    pod_uid          TEXT NOT NULL,
    pod_name         TEXT NOT NULL,
    from_rs_id       TEXT,
    from_rs_name     TEXT NOT NULL DEFAULT '',
    to_rs_id         TEXT,
    to_rs_name       TEXT NOT NULL DEFAULT '',
    old_labels_json  TEXT NOT NULL DEFAULT '{}',
    new_labels_json  TEXT NOT NULL DEFAULT '{}',
    desired_change   TEXT NOT NULL DEFAULT '',
    created_at       TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS plans (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    rs_id            TEXT NOT NULL REFERENCES replicasets(id) ON DELETE CASCADE,
    status           TEXT NOT NULL DEFAULT 'pending', -- pending | executed | returned
    basis_desired    INTEGER NOT NULL,
    basis_uids_json  TEXT NOT NULL DEFAULT '[]',
    add_count        INTEGER NOT NULL DEFAULT 0,
    delete_uids_json TEXT NOT NULL DEFAULT '[]',
    summary          TEXT NOT NULL DEFAULT '',
    stale_reason     TEXT NOT NULL DEFAULT '',
    result           TEXT NOT NULL DEFAULT '',
    created_at       TEXT NOT NULL DEFAULT (datetime('now')),
    executed_at      TEXT
);

CREATE TABLE IF NOT EXISTS audit_log (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ok         INTEGER NOT NULL DEFAULT 1,
    kind       TEXT NOT NULL,
    message    TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
"""

# --- 固定 ID，方便测试与演练脚本引用 ---------------------------------------

RS_OLD = "rs-v1"
RS_NEW = "rs-v2"
SVC_SHOP = "svc-shop"

# --- IPAM 起始样例：一个 /24 起始网段 + shop-svc 的固定 ClusterIP ----------
BLOCK_SEED = "block-seed-10-20-0-0-24"
SEED_BLOCK_CIDR = "10.20.0.0/24"
SEED_SHOP_CLUSTER_IP = "10.20.0.10"

UID_V1_READY_1 = "10000000-0000-4000-8000-000000000001"
UID_V1_READY_2 = "10000000-0000-4000-8000-000000000002"
UID_V1_NOTREADY_3 = "10000000-0000-4000-8000-000000000003"
UID_V2_READY_1 = "20000000-0000-4000-8000-000000000004"
UID_V2_READY_2 = "20000000-0000-4000-8000-000000000005"

CONFLICT_APP_RS = "rs-conflict-app"
CONFLICT_OVERLAP_RS = "rs-conflict-overlap"


def connect(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # timeout 即 SQLite 忙等时长；配合 BEGIN IMMEDIATE 串行化并发分配/退役。
    db = sqlite3.connect(str(path), timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys = ON")
    db.execute("PRAGMA busy_timeout = 15000")
    return db


def init_schema(db: sqlite3.Connection) -> None:
    db.executescript(SCHEMA)
    _migrate(db)
    db.commit()


def _has_column(db: sqlite3.Connection, table: str, column: str) -> bool:
    return any(row["name"] == column for row in db.execute(f"PRAGMA table_info({table})").fetchall())


def _migrate(db: sqlite3.Connection) -> None:
    """对旧版本 drill.db 做增量补列（CREATE TABLE IF NOT EXISTS 不会改老表）。"""
    if not _has_column(db, "services", "cluster_ip"):
        db.execute("ALTER TABLE services ADD COLUMN cluster_ip TEXT NOT NULL DEFAULT ''")
    if not _has_column(db, "services", "cluster_ip_int"):
        db.execute("ALTER TABLE services ADD COLUMN cluster_ip_int INTEGER NOT NULL DEFAULT 0")
    if not _has_column(db, "services", "drill"):
        db.execute("ALTER TABLE services ADD COLUMN drill INTEGER NOT NULL DEFAULT 0")
    db.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_services_cluster_ip_unique"
        " ON services(cluster_ip) WHERE cluster_ip <> ''"
    )
    # WAL 让并发读不阻塞写；网络卷/个别文件系统不支持时静默退回默认日志。
    try:
        db.execute("PRAGMA journal_mode = WAL")
    except sqlite3.DatabaseError:
        pass


def seed_ipam_if_missing(db: sqlite3.Connection) -> None:
    """老库升级时补上起始网段与样例 Service 的 ClusterIP。"""
    from .domain import parse_ipv4_address, parse_ipv4_cidr

    block_count = db.execute("SELECT COUNT(*) AS c FROM ip_blocks").fetchone()["c"]
    if not block_count:
        net = parse_ipv4_cidr(SEED_BLOCK_CIDR)
        db.execute(
            "INSERT INTO ip_blocks(id, cidr, network_int, broadcast_int, prefix_len,"
            " status, seed, note) VALUES (?,?,?,?,?,'open',1,?)",
            (
                BLOCK_SEED,
                net["cidr"],
                net["network_int"],
                net["broadcast_int"],
                net["prefix_len"],
                "起始网段：与样例 Service shop-svc 配套；可停止分配或撤除（撤除前会检查现用 IP 覆盖）",
            ),
        )

    row = db.execute(
        "SELECT cluster_ip FROM services WHERE id = ?", (SVC_SHOP,)
    ).fetchone()
    if row is not None and not row["cluster_ip"]:
        ip_int = parse_ipv4_address(SEED_SHOP_CLUSTER_IP)
        db.execute(
            "UPDATE services SET cluster_ip = ?, cluster_ip_int = ? WHERE id = ?",
            (SEED_SHOP_CLUSTER_IP, ip_int, SVC_SHOP),
        )
    db.commit()


def _seed_data(db: sqlite3.Connection) -> None:
    """写入固定样例。

    web-v1 故意设成期望 4 / 现有归属 3，使“生成增容计划”一步即可看到动作；
    交接 1 个就绪 Pod 后变成期望 3 / 归属 2，旧计划依据失效，必须重算。
    """
    replicasets = [
        (
            RS_OLD,
            "web-v1",
            {"app": "shop", "release": "blue"},
            4,
            0,
            "旧 ReplicaSet（蓝组），值班员要把正在接流量的 Pod 移交给新控制器",
        ),
        (
            RS_NEW,
            "web-v2",
            {"app": "shop", "release": "green"},
            2,
            0,
            "新 ReplicaSet（绿组），交接目标",
        ),
    ]
    db.executemany(
        "INSERT INTO replicasets(id, name, selector_json, desired, drill, note)"
        " VALUES (?,?,?,?,?,?)",
        [(rid, name, json.dumps(sel, ensure_ascii=False), desired, drill, note)
         for rid, name, sel, desired, drill, note in replicasets],
    )

    pods = [
        ("web-v1-a1", UID_V1_READY_1,
         {"app": "shop", "release": "blue", "zone": "a"}, 1, RS_OLD),
        ("web-v1-b2", UID_V1_READY_2,
         {"app": "shop", "release": "blue", "zone": "b"}, 1, RS_OLD),
        ("web-v1-c3", UID_V1_NOTREADY_3,
         {"app": "shop", "release": "blue", "zone": "a"}, 0, RS_OLD),
        ("web-v2-d4", UID_V2_READY_1,
         {"app": "shop", "release": "green", "zone": "b"}, 1, RS_NEW),
        ("web-v2-e5", UID_V2_READY_2,
         {"app": "shop", "release": "green", "zone": "a"}, 1, RS_NEW),
    ]
    db.executemany(
        "INSERT INTO pods(name, uid, labels_json, ready, rs_id) VALUES (?,?,?,?,?)",
        [(name, uid, json.dumps(labels, ensure_ascii=False), ready, rs_id)
         for name, uid, labels, ready, rs_id in pods],
    )

    shop_ip_int = parse_ipv4_address(SEED_SHOP_CLUSTER_IP)
    db.execute(
        "INSERT INTO services(id, name, selector_json, note, cluster_ip, cluster_ip_int, drill)"
        " VALUES (?,?,?,?,?,?,0)",
        (
            SVC_SHOP,
            "shop-svc",
            json.dumps({"app": "shop"}, ensure_ascii=False),
            "原 Service：只用等值标签 app=shop 选择 Pod，就绪 Pod 才进入 endpoints 名单；"
            f"ClusterIP 固定为 {SEED_SHOP_CLUSTER_IP}",
            SEED_SHOP_CLUSTER_IP,
            shop_ip_int,
        ),
    )

    seed_net = parse_ipv4_cidr(SEED_BLOCK_CIDR)
    db.execute(
        "INSERT INTO ip_blocks(id, cidr, network_int, broadcast_int, prefix_len,"
        " status, seed, note) VALUES (?,?,?,?,?,'open',1,?)",
        (
            BLOCK_SEED,
            seed_net["cidr"],
            seed_net["network_int"],
            seed_net["broadcast_int"],
            seed_net["prefix_len"],
            "起始网段：与样例 Service shop-svc 配套；网段允许重叠",
        ),
    )

    db.execute(
        "INSERT INTO audit_log(ok, kind, message) VALUES (1, 'seed', ?)",
        (
            "已载入初始样例：2 个 ReplicaSet、5 个 Pod（4 个就绪）、1 个 Service"
            f"（ClusterIP {SEED_SHOP_CLUSTER_IP}）、起始网段 {SEED_BLOCK_CIDR}",
        ),
    )
    db.commit()


def seed_if_empty(db: sqlite3.Connection) -> bool:
    count = db.execute("SELECT COUNT(*) AS c FROM replicasets").fetchone()["c"]
    if count:
        return False
    _seed_data(db)
    return True


def reset_to_seed(db: sqlite3.Connection) -> None:
    """清空全部演练数据并恢复初始样例（供页面“重置”和测试使用）。"""
    db.executescript(
        """
        DROP TABLE IF EXISTS audit_log;
        DROP TABLE IF EXISTS plans;
        DROP TABLE IF EXISTS handovers;
        DROP TABLE IF EXISTS services;
        DROP TABLE IF EXISTS ip_blocks;
        DROP TABLE IF EXISTS pods;
        DROP TABLE IF EXISTS replicasets;
        """
    )
    init_schema(db)
    _seed_data(db)
