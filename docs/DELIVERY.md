# 交付说明：ClusterIP / IPv4 网段（IPAM）+ ReplicaSet 交接演练台

日期：2026-11-26　形态：Flask 3 服务端渲染 + SQLite + Gunicorn（Docker Compose）
代码全部位于 `/workspace`。本次在原有“ReplicaSet 换组交接演练台”上新增完整的
ClusterIP/网段管理能力；原有 12 个用例与 22 项 HTTP 冒烟全部保持通过。

---

## 1. 本次需求对照与实现

| 要求 | 实现位置 | 说明 |
| --- | --- | --- |
| 先给样例 Service 配好 IPv4 ClusterIP 和起始网段 | `app/db.py` 常量 `SEED_SHOP_CLUSTER_IP=10.20.0.10`、`SEED_BLOCK_CIDR=10.20.0.0/24`，`_seed_data()` / `seed_ipam_if_missing()` | 重置或老库启动迁移后：`shop-svc` 带固定 ClusterIP `10.20.0.10`；起始网段 `10.20.0.0/24`（open，可用 `.1~.254`）。首页 ① 卡片与新 ② 区均可见 |
| 网页添加 `/8~ /30` CIDR | 页面 ② 区表单 → `web_add_ip_block` → `services.add_ip_block` → `domain.parse_ipv4_cidr` | 仅接受 IPv4 且 `8 ≤ prefix ≤ 30`；`/0~/7`、`/31`、`/32`、非 CIDR、IPv6 分别返回 `bad_prefix/bad_cidr/cidr_required`（页面红字 / API 400）。带主机位输入按 `strict=False` 规范化（如 `192.168.7.9/30 → 192.168.7.8/30`） |
| 停止某段分配、再尝试撤除 | `web_stop_ip_block` / `web_open_ip_block` / `web_remove_ip_block`；`set_ip_block_status`、`remove_ip_block` | `open ↔ stopped` 幂等；停止只影响“新分配”。“尝试撤除”永远可点，后端按安全闸决定 200 还是 `409 block_in_use` |
| 网段可以重叠 | `ip_blocks` 不设 CIDR 唯一约束；允许包含重叠、半重叠乃至完全相同的 CIDR | 有测试覆盖 `/24 + /25` 与两个完全相同 `/24`；添加重复 CIDR 时结果里给 `overlaps_existing_cidr=true` 与审计提示，但不拒绝 |
| 新建演练 Service 时填等值标签选择器 | 页面 ② 右侧表单 → `web_create_service` → `create_drill_service` → `domain.coerce_selector/parse_selector_text` | 只支持 equality-based：`app=shop`、`app=shop,release=green`，兼容中英文逗号/分号/空白换行、`==`、API 的 dict / `matchLabels` / `["k=v"]`。非法文本 `400 bad_selector` |
| 从开放网段按需分配全局空闲 IP | `services.create_drill_service` + `domain.first_free_ip` | 默认按入库顺序遍历所有 `status=open` 网段（也支持 `block_id`/`cidr` 定向、网页下拉选择）。“全局空闲”= `services.cluster_ip_int` 中不存在；重叠段共享同一份已分配集合，不会把同一 IP 分两次 |
| 跳过所用网段首尾地址 | 可用范围固定 `[network_int+1, broadcast_int-1]` | `/30` 只分出 `.1/.2`，`/29` 只分出 `.1~.6`；有逐地址断言，`.0` 网络地址与末位广播地址永不分配 |
| 不能预先展开整个网段 | 只存 `network_int/broadcast_int`，分配时只把“该范围内已分配的 IP”排序后跳过，复杂度 O(k log k)，k=范围内现有分配数 | `/8` 的 `usable_count=16,777,214` 直接由 `2^(32-prefix)-2` 算出；测试对 `/8` 连续分配并计时（<3s），快照/页面也只做整数运算，从不调用 `ip_network.hosts()` |
| 地址用尽就提示创建失败 | `create_drill_service` 在所有开放段都找不到空洞时抛 `address_exhausted`（HTTP 409） | 网页红字 flash“创建失败：所有开放网段的可用 IPv4 地址都已分配……”，不产生 Service 行；`/30` 第 3 次创建、40 并发抢 30 地址等用例验证 |
| 删除演练 Service 释放 IP | `web_delete_service` / `DELETE /api/services/<id>` → `delete_service` | 删除行即释放；随后分配优先复用最低空闲（测试断言拿回同一 IP）。样例 `svc-shop` 受保护：`400 protected_service`，只能重置 |
| 停分配或撤段后，原 ClusterIP 仍可查到就绪后端 | endpoints 始终由“Ready + 标签命中”实时计算；新增 `lookup_cluster_ip` 与 `GET /api/lookup/<ip>` 等 | 测试：停止 seed、再用重叠开放段兜底并撤除 seed 后，`10.20.0.10` 仍返回 shop-svc 与同样 4 个就绪 UID；页面 ① 卡片也始终展示 ClusterIP + endpoints |
| 撤除条件：现用 IP 都是“其他开放网段”的可用地址，否则列出挡路 Service、保留网段 | `_removal_blockers_locked()` | 对本段可用区间内每个 Service IP，检查是否严格满足 `other_open.network < ip < other_open.broadcast`（对方的网络/广播地址不算可用地址），且对方必须 `status=open`（已停止的重叠段不算兜底）。不满足者进入 `blockers=[{service_id,name,cluster_ip}]`，API 放进 `error.blockers` 并平铺，页面红框逐条列出 Service 名+IP+锚点；拒绝时写审计、网段行保留 |
| 并发创建/退役：同一 IP 只给一个 Service | `_run_immediate()`：`BEGIN IMMEDIATE` 内“读已分配→找空洞→插入/删除/撤除校验”，SQLite 写锁串行化；`services.cluster_ip` 部分唯一索引 `WHERE cluster_ip<>''` 兜底；`busy_timeout=15s` + 锁/唯一冲突有限退避重试 | 40 线程抢 `/27` 的 30 个地址：恰好 30 个 200 且 IP 恰为 `.1~.30` 互不相同，另 10 个 `address_exhausted`，无 5xx；8 线程同删一个 Service：恰好 1×200 + 7×404；12×8 轮“建后即删”混合压力与 20 删/20 建同栅栏竞争均通过；后台巡检线程未发现重复 IP 或失覆盖分配。上述并发用例连跑 5 轮无抖动 |
| 已分配地址须始终有网段覆盖 | 撤除安全闸 + 快照里每个 Service 计算 `ip_covered/covering_cidrs`；并发测试用 `NOT EXISTS(ip_blocks 范围包含)` SQL 巡检 | 任何成功撤除后，受影响 IP 必被另一开放段的可用范围覆盖；其它 IP 本就不在被删段内。重置同时重建网段与样例 IP |
| Docker Compose 启动 | `Dockerfile` / `docker-compose.yml` 未改依赖（只用标准库 `ipaddress/re`），卷与 healthcheck 沿用 | compose YAML 解析通过；本沙箱无 docker CLI/daemon/socket 且无免密 sudo，无法真跑 `docker compose up`，已用 Dockerfile 的等价 gunicorn 命令（`--workers 1 --threads N --no-control-socket wsgi:application`）完成真实 HTTP 验证。详见“余项” |
| 完工前核对改动 | `python -m compileall app tests scripts wsgi.py` 通过；42 pytest + 22 + 37 冒烟全绿；无行尾空白/冲突标记；逐文件自审 | 见第 4 节 |

### 主要 JSON API（均沿用 `{ok,result}` / `{ok:false,error:{code,message,...}}` 约定）

- 网段：`GET/POST /api/ip-blocks`、`POST /api/ip-blocks/<id>/{stop,open,remove}`、
  `DELETE /api/ip-blocks/<id>`、`POST /api/ip-blocks/<id>/status`。
  另注册常见命名别名：`/api/{pools,cidrs,segments,subnets,networks,blocks,ippools}`，
  动作别名 `disable/enable/pause/resume`、`delete/withdraw/teardown`。
- Service：`GET/POST /api/drill/services`、`GET/POST /api/services`、
  `POST /api/services/drill`、`DELETE/POST /api/services/<id>{,/delete,/remove}`。
- 解析：`GET /api/lookup/<ip>`（及 `?ip=`、`/api/resolve`、`/api/ip/<ip>`、
  `/api/clusterip/<ip>`、`/api/services/by-ip/<ip>`）。
- 总览：`GET /api/ipam`；全量仍走 `GET /api/state`（新增 `ip_blocks` 与
  `services[].cluster_ip/clusterIP/ip_covered/covering_*`，全部为增量字段）。

---

## 2. 实现要点

### 2.1 数据模型（`app/db.py`）

- 新表 `ip_blocks(id, cidr, network_int, broadcast_int, prefix_len, status, seed, note, created_at)`。
- `services` 增列 `cluster_ip TEXT`、`cluster_ip_int INTEGER`、`drill INTEGER`；
  新库直接建表，老库由 `_migrate()` 用 `PRAGMA table_info` + `ALTER TABLE ADD COLUMN` 平滑补列，
  随后 `seed_ipam_if_missing()` 补起始网段与 `shop-svc` 的 IP。
- 唯一约束用**部分唯一索引** `idx_services_cluster_ip_unique ON services(cluster_ip) WHERE cluster_ip <> ''`：
  既保证全局一 IP 一 Service，又兼容迁移期空串占位。
- 连接统一 `busy_timeout=15000`，并尝试切到 WAL（不支持时静默退回默认日志）。
- `reset_to_seed()` 现在一并 `DROP ip_blocks` 并重建 IPAM 种子。

### 2.2 不展开网段的分配算法（`app/domain.py:first_free_ip`）

```
lo = network_int + 1; hi = broadcast_int - 1
occupied = 该范围内已分配 IP 排序去重
candidate = lo；逐个跳过 occupied 中 == candidate 的点；
遇到第一个 > candidate 的占用值，candidate 即空洞；candidate > hi 则用尽。
```

扫描规模只与“该段内已有多少 Service”相关，与掩码位数无关，因此 `/8` 与 `/30` 一样快。

### 2.3 并发正确性（`app/services.py:_run_immediate`）

所有“检查 + 写入”的用例（创建、删除、撤除）都在 `BEGIN IMMEDIATE` 中执行：
SQLite 在获取写锁时即排队，杜绝两个请求同时扫到同一空洞；提交后下一个事务才能读到最新占用。
若仍碰到 `SQLITE_BUSY/LOCKED` 或唯一索引 `IntegrityError`，回滚并按线性退避整体重试（最多 8 次）。
Compose 固定 1 个 gunicorn worker + 多线程；即便改成多 worker/多进程，文件锁、
`busy_timeout` 与唯一索引仍提供同等保证。

### 2.4 撤除安全闸（精确到“可用地址”而非“CIDR 包含”）

`10.9.9.3` 虽然包含在 `10.9.9.0/30` 这个 CIDR 内，但它是该 `/30` 的广播地址，
不满足 `network < ip < broadcast`，因此 `/30` 不能为它兜底——这是有意的严格语义，
并有专门测试与冒烟项锁定。

---

## 3. 自测结果（2026-11-26，本沙箱实测）

环境：Python 3.11.2（Debian），Flask 3.1.3 / pytest 9.2.0 / gunicorn 27.0.1
（用 `get-pip.py --target=/tmp/pylibs` 装在临时目录，未改系统 Python 与仓库依赖）。

### 3.1 自动化测试：42/42 通过

命令：`PYTHONPATH=/tmp/pylibs python3 -m pytest -v`
原始输出：`docs/pytest-output.txt`

```
collected 42 items
tests/test_drill.py ............        [ 28%]   # 原 12 用例无回归
tests/test_ipam.py .............................. [100%]  # 新 30 用例
============================== 42 passed in 6.71s ==============================
```

IPAM 专档（含耗时）：`docs/pytest-ipam-output.txt`（`30 passed in 4.86s`）。
覆盖：种子 ClusterIP/网段、8 组 CIDR 参数化校验、选择器解析、`first_free_ip` 纯算法、
`/30` 与 `/29` 首尾跳过及用尽、`/8` 不展开且快速、重叠段全局空闲、删除释放复用、
样例保护、停止分配/恢复、lookup 三种路径、停用+撤除后 4 endpoints 仍在、
撤除阻挡/停止段不算开放覆盖/删除阻挡者后可撤、完全重叠兜底、网页表单全链路、
首页渲染、重置，以及 4 个并发用例。并发用例单独连跑 5 轮全部通过，无抖动；
最慢单项约 0.76s。

### 3.2 真实 HTTP 冒烟（gunicorn，与容器同一 WSGI 启动方式）

用 Dockerfile CMD 的等价命令在 `127.0.0.1:5056` 实起 gunicorn
（`--workers 1 --threads 8 --no-control-socket wsgi:application`，独立临时 DB）：

- 原流程 `python3 scripts/smoke_api.py`：**22/22 PASS**，原始输出 `docs/smoke-output.txt`。
- 新 IPAM `python3 scripts/smoke_ipam.py`：**37 个 `[PASS]`、0 `[FAIL]`**，
  原始输出 `docs/smoke-ipam-output.txt`；gunicorn 访问日志中 5xx 数量为 **0**。

关键实测结论：

- `/7 /31 /32 / IPv6 / garbage` 均为 400 对应错误码；`/8` 可用数 16,777,214。
- `/30` 只分到 `192.168.7.1/.2`，第 3 次 `409 address_exhausted`；删除 `.1` 后新 Service 复用 `.1`。
- **重叠网段**：`10.99.0/29` 分出 `.1/.2/.3`，再加 `10.99.0/30` 后撤 `/29`：
  `409 block_in_use` 且 blockers 恰为 `["10.99.0.3"]`、message 含 `ovl-2`；
  把 `/30` 停止后 blockers 变为 `.1/.2/.3` 三个；重新开放并删掉 `.3` 的 Service 后撤除成功。
- 加完全相同的开放 `/24` 兜底后撤除 seed 段，`GET /api/lookup/10.20.0.10` 仍是
  shop-svc + 4 个就绪 UID。
- **真实并发创建**：40 线程抢 `/27` 的 30 个地址 ⇒ 恰好 30 个 200、IP 恰为 `.1~.30`
  且互不相同，其余 10 个全是 `address_exhausted`，无 5xx。
- **并发退役**：8 个 HTTP 请求同时删同一 Service ⇒ 状态码恰为 `1×200 + 7×404`，之后 IP 可再分配。
- **混合压力**：12 线程 × 4 轮“创建→删除”共 96 个请求全部 200；收尾无重复 ClusterIP、所有现存 IP 均有网段覆盖。

> 自测中发现并修正了一个“测试数据自身造成的假阻挡失败”：校验用的 `10.0.0.0/8`
> 本身是开放段，会合法覆盖后续所有 `10.x` 撤除场景（这恰好印证了安全闸按“其他开放网段”
> 判定的语义）；冒烟脚本已把该 `/8` 改为不相关的 `40.0.0.0/8`。产品代码无需为此改动。

### 3.3 网页链路

Flask test client 与真实 gunicorn + curl 双重验证：`GET /` 200（约 37 KB），
含“② ClusterIP 与网段管理”、`10.20.0.0/24`、`10.20.0.10`、添加/停止/撤除/新建表单；
表单添加 `/29`、按 `cidr` 定向创建、第 3 次创建后跟随重定向的 HTML 中实测出现
“所有开放网段的可用 IPv4 地址都已分配”；阻挡撤除后页面含 `暂不能撤除`、阻挡 Service 名与
`blocker-box`；删除阻挡 Service 后再撤显示“已撤除”。

### 3.4 完工前改动核对

- `python3 -m compileall app tests scripts wsgi.py`：通过。
- 全量 `pytest`：42/42；两个冒烟脚本：22 + 37 全 PASS；gunicorn 无 5xx。
- 新增/修改：`app/domain.py`（+CIDR/选择器/空闲 IP 纯逻辑）、`app/db.py`（schema/迁移/种子）、
  `app/services.py`（IPAM 用例、事务重试、快照扩展）、`app/__init__.py`（页面 + JSON 路由/别名）、
  `app/templates/index.html`（新增 ② 区、Service 卡片 ClusterIP/删除、原区块顺延为 ③~⑥）、
  `app/static/style.css`（IPAM 样式）、`tests/test_ipam.py`（新，30 例）、
  `scripts/smoke_ipam.py`（新，37 项）、`README.md`、`docs/`。
- 已检查无行尾空白、无冲突标记；未创建 git commit（按约定等用户明确指示）。

---

## 4. 余项 / 限制（如实说明）

1. **本沙箱没有 docker / docker compose 可执行程序，没有 `/var/run/docker.sock`，
   也没有 dockerd/containerd 与免密 sudo**，因此没能在本机真正执行
   `docker compose up --build`。已完成的等价验证：
   - `docker-compose.yml` 用 PyYAML 解析通过：服务 `web`、`build: .`、`5000:5000`、
     `DRILL_DB=/data/drill.db`、命名卷 `drill-data:/data`、healthcheck 均在；
   - `requirements.txt` 未变（Flask 3.1.3 / gunicorn 27.0.1），新逻辑只用标准库 `ipaddress`；
   - 用 Dockerfile CMD 的等价 gunicorn 命令真实起服并通过全部冒烟；
   - 镜像构建层面唯一新增的运行期依赖为零。首次在有 Docker/PyPI/Docker Hub 网络的机器上
     `docker compose up --build` 即可。
2. 未做真实浏览器截图/像素级走查；关键页面状态均通过 test client、真实 curl 抓 HTML 与断言中文标记覆盖。
3. 这是**教学演练模型**，不是真实 Kubernetes：
   - ClusterIP 只在本应用内做“IP 台账 + 标签 endpoints 查询”，没有 kube-proxy/iptables/LB 数据面，
     `/api/lookup/<ip>` 是“ClusterIP → Service → Ready endpoints”的模拟解析；
   - 没有 ReplicaSet 调和循环，副本变化仍只通过“计划执行”发生；
   - 计划扩容出的 Pod 直接 Ready；单用户、无鉴权，Compose 固定单 worker。
4. 分配顺序采用确定性的“网段入库顺序（rowid）优先、段内最低空洞优先”，不是 Kubernetes 的随机位图；
   题目未规定顺序，这一选择便于值班员预测和编写断言。创建接口支持 `block_id/cidr` 定向。
5. 为兼容不同调用习惯，JSON API 注册了较多路径/字段别名（pools/cidrs/...、clusterIP/ip/allocated_ip、
   matchLabels 等）；规范路径与字段以 README 表格为准。
6. 审计/交接列表仍只在首页展示最近若干条，未做分页；数据本身全量在 SQLite。

---

## 附录：一期基线能力（保持不变，仍全部通过）

ReplicaSet 换组交接主线（等值选择器命中、Ready Pod 交接保留 UID/Ready、标签三重约束、
desired 联动、`label_conflict/selector_overlap` 拒绝且状态签名不变、增删计划依据快照、
过期计划执行时 `409 stale_plan` 并置 `returned`、网页 PRG 提示）的实现说明仍可从
git 初始提交 `72bf3c3` 中的本文件历史版本查看；对应 `tests/test_drill.py` 12 例与
`scripts/smoke_api.py` 22 项在本次改动后**零修改通过**，最新原始输出已刷新到
`docs/pytest-output.txt` 与 `docs/smoke-output.txt`。
