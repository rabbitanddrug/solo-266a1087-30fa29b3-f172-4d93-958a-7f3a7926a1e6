# 制品分块仓 · 换库切流演示

构建机并发分块上传制品包时，换库**不停写、不硬切、失败可重试且收敛**：传半程的在途单
不缺块、两类编号（上传单号 / 制品号）跨库递增不碰撞、作废单绝不复活、定稿单不换号。
四个可离线启动的独立容器，一键 `docker compose up` 演示全过程。

## 需求与修复对照

| 验收点 | 本实现的保证 |
| --- | --- |
| 12 单 × 4 × 2MiB 并发下三进程峰值 RSS ≤ 180MiB | 切流分页+自适应页宽+字节限批 UPSERT；对账/定稿字节哈希全部在库进程内流式完成；web 不加载整表/整包 BLOB；大请求并发闸；`MALLOC_ARENA_MAX=2` |
| `/api/status`、他单开单/作废/≤64KiB 传块 < 0.5s | 读接口不取业务大锁；切流只在翻转瞬间取读写闸写锁且尾批定向同步；库端 WAL 读并发、写事务短；轻请求不经过大包并发闸 |
| 作废单对**一切**传块（含已收块重传）与定稿均 409 | 传块处理先判 `status='voided'` 再查块，作废单的任何块请求直接 409；定稿对 voided 409 |
| 切流中途新库报错 → 留用旧库，旧库合法请求零失败 | 切流 worker 捕获异常置 `error`，主库指针始终为 `old`；所有业务写同步落旧库后才记描述符 |
| 新库恢复后网页按钮与接口均可重试 | 错误态按钮变为红色“重试切流 → 新库”且可点；`POST /api/cutover` 在 `error` 态重新开一代切流 |
| 重试切流后失败窗口内的作废/定稿不回退 | 每代切流都从旧库做**全列 UPSERT 覆盖**全量同步（不是 `INSERT OR IGNORE`），新库上次残留的陈旧 `open` 行被旧库最新状态覆盖；失败窗口（`migrating=False`）的写全部在旧库，重试全量同步必然带上 |
| 停旧库后终态单保原态/原号/原字节，在途单可续传定稿 | 定稿走库侧原子 `assemble`（校验+拼字节+写制品+守卫翻状态+编号落库）；切流描述符只存紧凑键，追平时按批回捞旧库当前行；翻转用读写闸做线性化屏障 |
| 两类编号从 1 连续无缺口 | 编号由 web 单点分配，且**校验通过后才分配制品号**（422/409 不耗号）；对账校验 `min=1,max=count`；跨库只增不清零 |
| 对账逐笔一致（含落盘字节复核） | `/api/reconcile` 比对账本与库内元数据，并调用库侧 `/digest` 流式重算每个块、每个制品落盘 BLOB 的 SHA-256 |
| Docker Compose 四容器可启动 | `docker compose up --build -d`；全部仅 Python 标准库，基础镜像 `python:3.12-slim` |

## 架构

```
          ┌────────────┐  业务请求（JSON/HTTP）
          │    web     │  细粒度锁：同单锁 + 编号锁 + 建单锁 + 切流读写闸
          │ 网页控制台  │  切流引擎：自适应分页全量 UPSERT → 紧凑描述符批量追平
          │ 切流/对账   │  → 闸内收尾批并原子翻转主库指针
          └─────┬──────┘
        ┌───────┴────────┐
   ┌────┴────┐      ┌────┴────┐      ┌──────────┐
   │ db-old  │ ───→ │ db-new  │      │  stress  │
   │ 旧库容器 │ 同步  │ 新库容器 │      │ 并发压测端 │
   │ SQLite  │      │ SQLite  │      │ 回执账本   │
   └─────────┘      └─────────┘      └──────────┘
```

- **四个独立容器**：`web`（网页/业务/切流/对账）、`db-old`、`db-new`（同一 db 镜像、
  `DB_ROLE` 区分）、`stress`（压测与账本）。
- 库服务是 SQLite + 极简 JSON/HTTP：`POST /exec` 单事务批量 SQL（BLOB 用
  `{"__blob__": base64}` 包装）；另有 `POST /order_digest`（按块序算整包摘要）、
  `POST /assemble`（原子定稿，大包字节不出库）、`POST /digest`（流式落盘字节摘要）、
  `GET /blob/artifacts/{no}`（原字节下载，web 64KiB 分块代理）。
- 库端 WAL + 每请求连接：只读批次不加锁可并发，写批次经单写锁 + `BEGIN IMMEDIATE`；
  定稿的拼包/哈希在只读阶段完成，写锁内只剩短事务。

## 切流协议（v2，失败可收敛）

1. **全量同步**：从旧库按键集分页（orders/counters 每页 100 行；chunks/artifacts
   按上一页 BLOB 字节数在 1–32 行间自适应，MiB 级大包恒为每页 1 行），每批按
   原始字节 ≤3MiB 切分，以 `INSERT ... ON CONFLICT DO UPDATE` **全列 UPSERT**
   写入新库；counters 用 `MAX` 单调 UPSERT。
2. **增量追平**：切流期间每个已接受写在落旧库成功后，向内存日志追加一条**紧凑描述符**
   （只含单号/块号/制品号等键，不含 BLOB）。后台把描述符按类型分组、批量回捞旧库
   当前行（块键每组 ≤8、单据 ≤100、制品 ≤16）并 UPSERT 新库。
3. **屏障翻转**：日志排空后进入 `RWLock.write()` 排他临界区——等待所有在途写提交段
   结束，收掉最后一批描述符并同步，然后在同一临界区把 `S.primary` 置 `new`、
   `migrating=False`。此后写全部落新库。
4. **失败重试**：任一阶段新库异常 → 状态 `error`，主库仍是旧库，日志清空（旧库是
   全量事实源）。新库恢复后再次 `POST /api/cutover`（网页按钮同义）：新一代 worker
   重新全量 UPSERT，旧库当前最新状态覆盖新库任何残留/陈旧行，再走追平+翻转。
5. 翻转成功约 2s 后，web 经挂载的 docker.sock 执行 `docker stop db-old`
   （`AUTO_STOP_OLD_DB=0` 可关）；旧库停后新库独立承载全部读写。

## 快速开始

```bash
docker compose up --build -d
docker logs -f stress          # 观察压测/切流/对账全过程
# 网页控制台：http://localhost:8080
```

默认 `SCENARIO=demo`：`DURATION_SEC=60`、`WORKERS=10`，全场景小报文
（开单 → 乱序传块 → 原样重传 → 异字节冲突 → 作废 → 定稿 → 重提 → 下载），
含 3 个跨切流的“马拉松”在途单；40% 时点自动 `POST /api/cutover`。
压测端退出码 0 = 全部断言与对账通过；`docker inspect -f '{{.State.ExitCode}}' stress`
查看退出码。重新演示先 `docker compose down`（库数据在容器可写层，down 即清空）。

### 大规模验收场景（12 单 × 4 × 2MiB）

```bash
SCENARIO=big DURATION_SEC=30 WORKERS=12 BIG_CUTOVER_AT=6 docker compose up --build
# 或后台常驻后单独跑：
SCENARIO=big BIG_ORDERS=12 BIG_CHUNKS=4 BIG_CHUNK_MB=2 BIG_CUTOVER_AT=4 \
  docker compose run --rm -e SCENARIO=big stress
```

big 场景：12 单各 4 个精确 2MiB 随机块（共 96MiB），12 路线程并发；
其中 3 单传半程即作废（并断言已收块重传/缺失块/定稿全部 409）、7 单传齐定稿并
逐字节下载校验、2 单慢速“马拉松”跨切流后收尾；最后推全量账本对账并校验两类编号
连续性。

### 自治故障演练（可选）

`FAULT_INJECT=1` 时 stress 经挂载的 docker.sock 在切流进入同步后 `docker stop db-new`，
确认 web 留用旧库（`/api/status` 为 `primary=old, cutover=error`）且故障窗口开单/
作废成功，随后 `docker start db-new`、轮询 `new_db_reachable`、调用
`POST /api/cutover` 重试并等待 `done`。这与人工在网页点“重试切流”等价；
stress 服务已挂载 `/var/run/docker.sock`（与 web 相同的演示性挂载）。

## 接口（保持原契约）

| 方法/路径 | 语义 |
| --- | --- |
| `POST /api/orders` | `{idem_key,total_chunks,sha256}` → 递增上传单号；同号同参回原号（200），异参 409 |
| `POST /api/orders/{no}/chunks` | `{index,data_b64}` 0 起乱序非空块；同块原样重传回原回执（200），异字节 409 留原块；**作废单任何块请求（含已收块重传）一律 409**；定稿单新块 409、已收块重传仍回原回执 |
| `POST /api/orders/{no}/void` | 未定稿单作废（幂等）；定稿单 409 |
| `POST /api/orders/{no}/finalize` | 收齐+整包 SHA 校验通过才分配递增制品号并原子定稿；缺块 409、SHA 不符 422、作废 409；重提回原制品号 |
| `GET /api/artifacts/{no}` | 按制品号流式下载原字节（带 `X-Artifact-Sha256/Size`） |
| `GET /api/orders/{no}` / `GET /api/artifacts/{no}/info` | 单/制品状态 |
| `POST /api/cutover` | 切流（幂等；`copying/replaying` 返回 200 进行中，`done` 返回 200 已完成，`idle/error` 启动/重试并返回 202） |
| `GET /api/status` | 主库、切流状态/耗时/拷贝行数/回放操作数/错误、编号发生器、库统计、两库可达性、旧库容器提示、事件日志 |
| `GET /api/reconcile` | 最近一次对账结果 |
| `POST /api/reconcile` | 推回执账本，逐笔+落盘字节+编号连续性对账 |
| `GET /api/orders/recent` | 最近 20 单 |
| `GET /healthz` | web 就绪探针 |

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DURATION_SEC` | 60 | demo 压测总时长 |
| `WORKERS` | 10 | demo 并发线程数 |
| `TRIGGER_CUTOVER` | 1 | 压测端自动触发切流（置 0 仅网页手动/外部编排） |
| `CUTOVER_FRAC` | 0.4 | demo 触发时点比例 |
| `SCENARIO` | `demo` | `demo` 全场景小报文 / `big` 12×4×2MiB 规模场景 |
| `BIG_ORDERS` / `BIG_CHUNKS` / `BIG_CHUNK_MB` | 12 / 4 / 2 | big 场景单量、每单块数、每块 MiB |
| `BIG_CUTOVER_AT` | 6 | big 场景开跑后多少秒触发切流 |
| `FAULT_INJECT` | 0 | 1 时压测端自治演练新库故障与重试（需 docker.sock） |
| `AUTO_STOP_OLD_DB` | 1 | 切流完成后自动停 `db-old`（web 挂载 docker.sock） |
| `WEB_PORT` | 8080 | 宿主机网页端口 |
| `MALLOC_ARENA_MAX` | 2（Dockerfile 内置） | 限制 glibc arena 数，压低多线程进程 RSS 高水位 |

## 目录

```
docker-compose.yml      # 四容器编排（web / db-old / db-new / stress）
db/db_server.py         # 存储库：SQLite(WAL) + JSON/HTTP + 摘要/原子定稿/字节下载
web/app.py              # 网页服务：业务接口 + 切流引擎 + 对账 + 控制台页面
stress/stress.py        # 并发压测端：demo/big 两场景 + 严格断言 + 回执账本 + 对账
```
