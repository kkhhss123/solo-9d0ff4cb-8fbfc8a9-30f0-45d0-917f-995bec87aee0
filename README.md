# ReplicaSet 换组交接演练台（Flask + SQLite）

本地演练“换 ReplicaSet 时，把正在接流量的就绪 Pod 安全交给新控制器”的小页面。
选择器**只使用等值标签**（`key=value`，多个条件 AND）。

新版本另带一套 **ClusterIP / IPv4 网段管理（IPAM）演练**：样例 `shop-svc`
已配好固定 ClusterIP `10.20.0.10` 与起始网段 `10.20.0.0/24`；值班员可在网页
添加 `/8 ~ /30` 的 CIDR（**允许重叠**）、停止/恢复某段分配、尝试撤除网段；
新建演练 Service 时填写等值标签选择器，即从开放网段按需分配**全局唯一** IP，
跳过所用网段的网络地址与广播地址（首尾），**不预展开大网段**。

## 启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:5000
```

- SQLite 数据放在命名卷 `drill-data`（容器内 `/data/drill.db`），重启不丢。
- 想回到完全初始状态：页面右上角“↺ 重置样例”，或 `docker compose down -v` 后重新 `up`。
- 健康检查：`GET /api/health`。

不想用 Docker 时也可以本地直接跑：

```bash
python3 -m pip install -r requirements.txt
python3 wsgi.py                 # 或：gunicorn --bind 127.0.0.1:5000 wsgi:application
```

## 初始样例

| 对象 | 选择器（等值） | 期望 | 归属 Pod |
| --- | --- | --- | --- |
| ReplicaSet `web-v1`（旧/蓝） | `app=shop, release=blue` | **4** | 3 个（2 Ready，1 NotReady） |
| ReplicaSet `web-v2`（新/绿） | `app=shop, release=green` | 2 | 2 个（均 Ready） |
| Service `shop-svc` | `app=shop` | — | 就绪 endpoints = 4，ClusterIP `10.20.0.10` |

IPAM 起始配置：网段 `10.20.0.0/24`（开放分配，可用 `10.20.0.1 ~ 10.20.0.254`，
首尾 `.0/.255` 跳过），样例 ClusterIP `10.20.0.10` 已在其中。

> 初始特意让 `web-v1` desired=4 / owned=3，方便直接生成 `+1` 计划并演练“交接后旧计划失效”。

## 页面能做什么

1. **Service 就绪名单**：只列出“选择器命中且 Ready”的 Pod（UID、归属、标签），并附带“命中但未就绪”列表。
2. **Pod 交接**：单选一个 Ready Pod + 目标 ReplicaSet。同一事务内：
   - Pod 行原地更新：**UID 不变、Ready 状态不变**，只改标签与 `rs_id` 归属；
   - 重算标签，保证**仍命中原 `shop-svc`**，且在所有 RS 中**只命中目标 RS**；
   - `web-v1.desired − 1`、目标 RS `desired + 1`；
   - 任何标签冲突 / 未就绪 / 期望数触底等“办不到”情况：**全部不写入**，页面红字说明原因。
3. **副本增删计划**：按某 RS 的当前 `desired` 与归属 UID 集合生成 `+N` / `-N`（缩容优先删未就绪 Pod），计划保存为 `pending`，可稍后执行。
   - 计划保存依据 `basis_desired` + `basis_uids`（排序后的归属 UID 快照）。
   - 页面实时比对依据，过期计划显示“⚠ 情况已变化，请重新生成计划”。
   - 此时若仍点击“执行旧计划（应被退回）”，后端在执行瞬间再次校验，不匹配则把计划置为 **`returned`（已退回）**、不增删任何 Pod，并提示重新生成。
4. **冲突演练**：一键构造
   - `web-canary-conflict`（选择器 `app=canary`，与 Service 的 `app=shop` 同键冲突，无解）；
   - `web-v1-copy`（与 `web-v1` 选择器完全重叠，无法做到“只命中新 RS”）。
5. **交接记录 + 审计日志**：保留每次成功 / 拒绝 / 退回的原因。

## ClusterIP / 网段管理怎么玩（页面 ② 区）

1. **加网段**：在 ② 的“IPv4 网段”卡片填 CIDR（只接受 IPv4 `/8 ~ /30`），可加互相重叠的段（例如先加 `10.0.0.0/24` 再加 `10.0.0.0/25`，甚至两个完全相同的 `/24`）。`/8` 也能秒加：系统只存网络地址/广播地址整数，**不会枚举 1600 万个地址**。
2. **新建演练 Service**：右侧卡片填名称（可空）+ 等值选择器，例如 `app=shop`，可指定从哪个网段分配（默认按添加顺序遍历所有开放网段）。成功后得到全局唯一 ClusterIP；选择 `app=shop` 时立刻能看到 4 个就绪后端。
3. **跳过首尾 + 用尽失败**：加一个 `192.168.7.0/30`，停掉其它网段后连续新建：只可能拿到 `.1`、`.2`（`.0` 网络地址、`.3` 广播地址永不分配），第 3 次红字 `address_exhausted`“创建失败”。
4. **删除即释放**：在 ① 的演练 Service 卡片或 ② 中删除它，ClusterIP 立即回到全局空闲池，之后新建会优先复用最低空闲地址。
5. **停止分配 / 恢复**：网段卡片上“⏸ 停止分配”后，新 Service 不再用它；已有 ClusterIP、endpoints、`/api/lookup/<ip>` 解析一切照旧。
6. **撤除的安全闸**：点“✂ 尝试撤除”。只有当该段可用范围内的**每一个现用 IP**，同时也是**另一个 `open` 网段**的“可用主机地址”（严格排除对方的网络/广播地址）时才允许撤除；否则返回 `block_in_use`，页面红框逐条列出挡住操作的 Service 与 IP，**网段保留**。注意：另一个重叠段若处于“已停止分配”状态，不算开放兜底。
7. **撤除/停用不影响数据面**：网段状态只决定“新地址从哪分”，Service 的就绪后端始终由标签选择器实时计算；撤除网段后原 ClusterIP 仍可在 ① 区和 `/api/lookup/<ip>` 查到同样的就绪 endpoints。

### 重叠网段撤除的最小复现

- 加 `10.9.9.0/29`，在其中建 3 个 Service → `.1 .2 .3`；
- 再加 `10.9.9.0/30`（可用仅 `.1 .2`，`.3` 恰好是它的广播地址）；
- 撤除 `/29`：只有持有 `10.9.9.3` 的 Service 挡路；删掉它（或再加更宽的开放重叠段）后即可撤除。

## 推荐演练脚本（页面点击路径）

1. 在 ④ 给 `web-v1` “生成增删计划”：得到 `+1` 计划 #1（先不要执行）。
2. 在 ⑤ 点“构造键值冲突”，回到 ③ 选择 `web-v1-a1`，目标选 `web-canary-conflict`，交接 → 红字报 `label_conflict`；刷新可见 UID、标签、归属、desired 全部未变。
3. （可选）构造“选择器重叠”，把某个 Ready Pod 交给 `web-v1-copy` → 报 `selector_overlap`，状态不变。
4. 在 ③ 选择 `web-v1-a1`，目标 `web-v2`，正式交接 → 成功；Service 就绪名单仍是 4 个 UID（`web-v1-a1` 还在），但归属变 `web-v2`，desired 变为 3/3。
5. 回到 ④，计划 #1 已显示“情况已变化（期望 4→3；归属集合变化）”。点“执行旧计划（应被退回）”→ 计划变“已退回”，顶部红字提示重算，Pod 总数仍为 5。
6. 点“重新生成计划”：desired=3 / owned=2，仍是 `+1`，执行 → 新增 1 个 Ready Pod，总数 6。

也可以直接跑自动化冒烟（服务启动后，另开终端）：

```bash
python3 scripts/smoke_api.py http://127.0.0.1:5000       # 交接/计划主流程，22 项
python3 scripts/smoke_ipam.py http://127.0.0.1:5000      # IPAM：重叠撤除 + 真实并发，37 项
```

## JSON API

| 方法与路径 | 说明 |
| --- | --- |
| `GET /api/health` | 健康检查 |
| `GET /api/state` | 全量快照（RS/Pod/Service endpoints/计划/审计，含计划 `stale` 标记） |
| `POST /api/handover` | body：`{"pod_uid": "...", "target_rs_id": "rs-v2"}` |
| `POST /api/rs/<rs_id>/desired` | body：`{"desired": 3}` |
| `POST /api/plans` | body：`{"rs_id": "rs-v1"}` 生成计划 |
| `POST /api/plans/<id>/execute` | 执行；依据失配返回 `409 stale_plan` 并把计划置为 `returned` |
| `POST /api/drill/conflict` | body：`{"kind": "app_key" | "overlap"}` |
| `POST /api/reset` | 恢复初始样例（含 IPAM 起始配置） |

IPAM / ClusterIP 相关（均为 JSON，错误结构同上；成功体的 `result` 字段也会平铺到顶层）：

| 方法与路径 | 说明 |
| --- | --- |
| `GET /api/state` | 全量快照，`state.ip_blocks[]` 含可用范围、占用、`blockers`、`removable`；`state.services[].cluster_ip/ip_covered` |
| `GET /api/ipam` | 网段 + Service + 计数的精简总览 |
| `GET/POST /api/ip-blocks` | 列网段 / 添加 CIDR（body `{"cidr": "10.0.0.0/24", "note": ""}`，仅 IPv4 `/8~/30`）。别名：`/api/pools`、`/api/cidrs`、`/api/segments`、`/api/subnets`、`/api/networks`、`/api/blocks`、`/api/ippools` |
| `POST /api/ip-blocks/<id>/stop` · `/open` | 停止 / 恢复分配（别名 `disable/enable/pause/resume`）；`POST .../status` body `{"status":"stopped|open"}` |
| `POST /api/ip-blocks/<id>/remove` · `DELETE /api/ip-blocks/<id>` | 撤除；被挡时 `409 block_in_use` 且 `error.blockers=[{service_id,name,cluster_ip}]`。动作别名 `delete/withdraw/teardown` |
| `GET/POST /api/drill/services`（同 `/api/services`、`POST /api/services/drill`） | 列 / 新建演练 Service。body：`{"name":"可选","selector":{"app":"shop"}}`，也支持 `selector_text:"app=shop,x=y"`、`matchLabels`、可选 `block_id`/`cidr` 定向网段 |
| `DELETE /api/services/<id>`（或 `POST .../delete`、`/api/drill/services/...`） | 删除演练 Service 并释放其 ClusterIP；删样例 `svc-shop` 返回 `400 protected_service` |
| `GET /api/lookup/<ip>`（或 `/api/lookup?ip=`、`/api/resolve`、`/api/ip/<ip>`、`/api/clusterip/<ip>`、`/api/services/by-ip/<ip>`） | 按 ClusterIP 返回 Service 与实时就绪 endpoints；停用/撤段后仍可查 |

并发保证：分配与撤除都在 SQLite `BEGIN IMMEDIATE` 写事务内“扫描 + 写入/校验”，
`services.cluster_ip` 上还有部分唯一索引（`WHERE cluster_ip <> ''`）兜底；
遇 `SQLITE_BUSY/LOCKED` 或唯一键冲突会有限退避重试。Compose 固定 1 worker + 多线程，
多 worker/多进程下同一套锁与唯一约束同样成立。

业务错误统一为：`HTTP 409/400/404` + `{"ok": false, "error": {"code": "...", "message": "中文原因"}}`。

## 跑测试

```bash
python3 -m pip install -r requirements-dev.txt
python3 -m pytest -v
```

当前 **42 个用例全部通过**：原有 `tests/test_drill.py` 12 个（交接/冲突/计划退回），
新增 `tests/test_ipam.py` 30 个（CIDR 校验、首尾跳过、/8 不展开、重叠网段、
用尽/释放复用、撤除阻挡规则、停用/撤段后 endpoints 仍在、网页表单链路、重置，
以及 4 个多线程并发用例：40 并发创建竞争 /27、8 并发删同一 Service、
12×8 创建/退役混合压力 + 覆盖巡检、20 删 /20 建同栅栏竞争）。

## 目录结构

```
app/
  __init__.py      # create_app、页面表单路由、JSON API（含 IPAM 与路径别名）
  domain.py        # 等值选择器/命中、交接标签规划、计划过期判定、CIDR/空闲 IP 纯逻辑
  db.py            # SQLite schema（ip_blocks、services.cluster_ip + 唯一索引）、样例、迁移、重置
  services.py      # 交接/计划事务、IPAM 分配/撤除事务与并发重试、快照组装
  templates/       # base.html / index.html（服务端渲染，无构建步骤）
  static/style.css
scripts/smoke_api.py    # 原有流程端到端冒烟（标准库，22 项）
scripts/smoke_ipam.py   # IPAM 真实 HTTP 冒烟（标准库，37 项，含真实并发）
tests/test_drill.py     # 12 个原有用例
tests/test_ipam.py      # 30 个 IPAM/并发用例
Dockerfile / docker-compose.yml
docs/                   # 交付说明与实测原始输出
```
