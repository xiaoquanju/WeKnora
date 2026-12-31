# 空间级知识数据平面（Knowledge Data Plane）设计与实现

- 状态：已实现（2026-12-30 修订）
- 产品名：空间的「存储模式」——共享 / 隔离。代码里叫知识数据平面（`shared` / `dedicated`）。
- 读法：第 1 节讲为什么要做；第 2 节讲做到什么程度、不做什么；第 3 节讲整体怎么做；第 4 节逐条记录关键取舍——面对什么问题、选了什么、为什么不选别的、付出什么代价；第 5 节是已知遗留，第 6 节是验收方式。
- 相关文档：`pg-textsearch-multilingual.md`（关键词检索方言）、`knowledge-graph-postgres.md`（图谱存储）。

---

## 1. 背景：为什么要做

改造前，所有空间（tenant）的知识数据——文档、分块、向量、Wiki 页面、标签——都在同一个主库里，靠 `tenant_id` 列做逻辑隔离。这带来三个问题：

1. **隔离只是逻辑上的**。有数据驻留、合规或独立备份要求的客户，需要自己的知识数据落在自己的数据库里，逻辑隔离满足不了。
2. **性能互相影响**。一个空间批量上传几千篇文档，解析 worker 被它占满，其他空间的第一篇文档要排在它整个积压之后；它的大查询也和所有人共用同一个库的连接与 IO。
3. **单库容量上限就是全平台上限**。知识数据（分块、向量）是增长最快的部分，全部压在主库上，无法按空间水平拆出去。

而主库里的另一类数据——空间、用户、权限、知识库元数据、任务队列、处理轨迹——体量小、强关联、需要和队列一起事务性读写，不适合拆。

所以要做的是：**把"知识数据"做成可以按空间放到独立数据库的平面，同时不动控制数据，不改变不需要独立库的空间的任何行为。**

---

## 2. 目标与非目标

### 2.1 目标

1. **空间级隔离可选**：每个空间的知识数据（文档、分块、向量、Wiki、标签、图谱）要么落在共享主库（`shared`），要么落在空间所有者自己提供的 PostgreSQL（`dedicated`）。这是空间的一等属性，存于 `tenants.knowledge_data_plane_mode`，**在注册或新建空间时选择，之后不变**（D25）。
2. **路由只依赖 tenant**：不引入定位索引、不双写。拿到一个数据 ID 就能知道它在哪个库，不需要先查主库。
3. **共享空间零行为变化**：共享空间仍然只有一个库、一套事务边界，原子性、锁顺序和改造前完全一致。绝大多数空间是共享的，它们不能为少数独立空间付出正确性代价。两处有意接受的例外见 5 第 12 条。
4. **独立空间不出现"业务上写了一半"**：跨两个库的写入有统一的规则，任何中途失败都有确定的终态或兜底恢复路径。
5. **性能隔离**：一个空间的负载不能拖垮其他空间——连接池、慢查询、解析 worker 都要有边界。
6. **对外接口不暴露平面**：业务 API 形状不变；数据平面状态与托管生命周期只由系统管理端接口和空间指定的数据隔离接口操作，普通业务接口不感知模式。
7. **失败语义明确**：一个空间的库不可用只影响这个空间——平台级读和维护跳过它并明确报告，而不是整体失败或静默少数据；管理端不回显底层驱动错误。
8. **独立库能跟着版本升级**：新版本给知识面加的表和列，会自动应用到已经绑定的独立库上（D22）。

### 2.2 非目标

- **不做存量空间的数据搬迁**。模式在创建空间时确定；创建后只能补连接配置（`Manager.Bind`），不能切换模式、不能搬迁数据。
- **不做知识库级独立库**。隔离粒度固定为空间，一个空间只绑定一个知识数据库。
- **不支持运行时在 `shared` / `dedicated` 之间来回切换**。
- **独立库只支持 PostgreSQL**（DSN、驱动、扩展探测、检索器都按 PG 构建）。
- **平台不代建独立库**：库由空间所有者提供（建好库、装好扩展），平台只负责连接、迁移和探测。
- **不做跨平面 join**：任何一条 SQL 只引用一个平面。
- **sessions / messages 不迁入独立库**：它们属于对话产品数据，和知识数据的隔离诉求不同，本轮明确不做。

---

## 3. 整体方案

### 3.1 一句话架构

主库拆成两个逻辑平面：**控制面**永远在主库；**知识面**对共享空间仍在主库、对独立空间在它自己的 PG。所有知识面访问都经过一个按 tenant 选库的路由器；知识面实体的 ID 自带 tenant，所以按 ID 也能直接选库。跨两个平面的写入拆成若干"单平面步骤"，按固定顺序提交，每一步自身幂等、带条件写。

```
             ┌────────────────────── 主库（控制面，所有空间） ──────────────────────┐
请求/worker → │ tenants · knowledge_bases · 权限 · task_pending_ops · spans · wiki_ingest_* │
     │       └──────────────────────────────────────────────────────────────────────┘
     │  DataPlaneRouter（按 tenant / 可路由 ID / KB 所属租户 选库）
     ├── shared   空间 → 主库中的知识面表（与改造前相同）
     └── dedicated 空间 → 该空间独立 PG 中的知识面表（knowledges · chunks · wiki_* · embeddings …）
```

### 3.2 平面划分

**控制面（永远在主库）**

- 空间、用户、权限、组织共享、审计：`tenants`、`users`、`kb_shares` 等
- 配置与集成：`knowledge_bases`、`vector_stores`、`storage_backends`、模型、Agent、MCP、`data_sources` / `sync_logs`
- 对话：`sessions`、`messages`
- 资源：`resources`、`resource_bindings`
- 任务与轨迹：`task_pending_ops`、`task_dead_letters`、`knowledge_processing_spans`
- Wiki 摄入账本：`wiki_ingest_plans`、`wiki_ingest_page_progress`、`wiki_ingest_results`、`wiki_ingest_map_steps`（外键指向 `task_pending_ops`）
- 数据平面自身的路由状态：`tenant_data_stores`

**知识面（`migrations/dataplane/`；共享空间时这些表就是主库里原有的表）**

- `knowledges`、`chunks`、`chunk_revisions`、`chunk_images`
- `knowledge_tags`、`knowledge_tag_relations`
- `wiki_pages`、`wiki_folders`、`wiki_page_revisions`、`wiki_page_issues`、`wiki_page_contributions`（外键指向 `wiki_pages`）
- `embeddings`（Postgres 检索器）
- `graph_nodes`、`graph_edges`（知识图谱，见 `knowledge-graph-postgres.md`）

划分原则：**和队列、租户、权限一起读写的留在控制面；随文档数量线性增长的大表进知识面。** 两条硬约束决定了几张"看起来像知识数据"的表必须留在控制面，见 D2、D3。

### 3.3 可路由 ID（`internal/dataplaneid`）

- 格式：`<2 字符 kind><16 位小写十六进制 tenant_id>_<17 位 base62 随机>`，例如 `kg0000000000002710_9ZkQ2vLm8RbT4xN3a`，总长 36 字节，与 UUID 字符串等宽，**不改任何列**。
- kind：`kg`（knowledges）、`ck`（chunks）、`wp`（wiki 页面/目录/修订/问题）、`tg`（knowledge_tags）。`TenantIDForKind` 只认本族 kind，防止拿知识 ID 去路由分块查询。
- 随机段来自 `crypto/rand`，拒绝采样保证均匀，约 101 bit 熵。
- 旧 UUID 不可路由：`Parse` 返回 `ErrNotRoutable`，ID-only 查询回落主库（旧 ID 只可能属于共享空间）。
- ID-only 的批量查询按平面分组扇出（`groupIDsByDataPlane`），在应用层合并结果。
- 生成入口统一为 `dataplaneid.New*`；`types` 层 `BeforeCreate` 兜底，需要在落库前建立引用关系的 service 路径显式提前生成。

为什么这么设计见 D4。

### 3.4 路由层（`internal/dataplane`）

**路由器 `DataPlaneRouter`**（接口在 `internal/types/interfaces/dataplane.go`）

- 入口：`ForTenant`、`ForRoutedTenant`、`ForKnowledgeBase`、`ForKnowledgeID` / `ForChunkID` / `ForWikiPageID` / `ForTagID`、`Dedicated`、`Mode`、`Invalidate`、`Close`。
- 路由状态只有两处：`tenants.knowledge_data_plane_mode` 和 `tenant_data_stores`（一空间一行，状态只有 `active` / `disabled`，连接配置沿用 `ConnectionConfig` 的加密语义）。模式查询用 `Unscoped`：已软删的空间仍能查到模式，删除前入队的任务能正常收尾。
- 缓存：模式与 store 行同一 TTL（30s）；KB → 所属租户永久缓存（KB 不会换主人），上限 10 万条、溢出整体清空。`Invalidate` 依次退役连接池、清缓存、触发注册的失效钩子（检索器缓存随之丢弃）。**每个租户只有一个失效代数**，由连接池维护：目录读取和拨号开始前先采样，完成时代数变了就不回填缓存、不装池（拨号结果只给已在等待的调用方用，然后立即退役），所以本副本的失效不会被并发回填撤销。
- 哨兵错误：`ErrTenantNotFound`、`ErrStoreMissing`（即 `interfaces.ErrDataPlaneNotConfigured`）、`ErrNotReady`、`ErrDisabled`（即 `interfaces.ErrDataPlaneDisabled`）、`ErrTenantNotReachable`。
- 路由失败**不回落主库**：错误挂在返回的 GORM session 上，后续语句失败关闭。回落会让独立空间的写入落进主库，比报错危险得多。
- `dedicated` 空间在有 store 行之前**失败关闭**：路由器对"模式 dedicated 但没有 store 行"返回 `ErrStoreMissing`，因此绑定连接之前不会有任何知识写入落到主库。

**连接池**（`pool.go`，取舍见 D13）

- 每个独立空间一个池；最多 100 个池（`DATA_PLANE_MAX_POOLS`），LRU 淘汰；空闲 30 分钟回收（`DATA_PLANE_POOL_IDLE_TTL_MIN`）。默认值按"单副本 30 分钟内同时活跃的独立空间不超过 100 个"估算，超出时调大该变量。
- 连不上的库：建池失败时关闭刚创建的连接池（gorm 的 ping 失败不会替调用方关闭），并按空间记住这次失败 5 秒（`DATA_PLANE_DIAL_FAILURE_TTL_SEC`）：这段时间内的请求直接返回同一个错误，不再每个请求都等一次连接超时；`Invalidate` 或换了连接配置会立即重新拨号。
  - 上限只限制最坏情况，常态开销随**活跃**独立空间数增长。实测（pgx v5，paradedb）：空池约 90 KB + 2 个 goroutine；每条热连接约 420 KB（主要是 pgx 语句缓存），空闲 5 分钟关闭。100 个池全部冷时约 9 MB；全部热且各持 2 个空闲连接时约 95 MB / 副本。
  - 上限低于活跃独立空间数时，LRU 会反复淘汰仍在使用的池：每次重新拨号、语句缓存清空、检索引擎重建，被淘汰的池在退役宽限期内还占着连接。
  - 真正的约束在数据库侧：多个独立空间共用同一个 PG 实例时，该实例承受的空闲连接 ≈ 热空间数 × `DATA_PLANE_MAX_IDLE_CONNS` × 副本数，需对照其 `max_connections` 调整这两个变量。
- 每池默认最多 10 个连接、2 个空闲（`DATA_PLANE_MAX_OPEN_CONNS` / `DATA_PLANE_MAX_IDLE_CONNS`）。
- DSN 追加 `connect_timeout`（默认 5s，`DATA_PLANE_CONNECT_TIMEOUT_SEC`）、`statement_timeout`（默认 120s，`DATA_PLANE_STATEMENT_TIMEOUT_SEC`，`0` 关闭）、`application_name=weknora-dataplane`。迁移 URL 只加 `connect_timeout`，迁移不受语句超时限制。未填 `sslmode` 时默认 `require`。
- 拨号用 `singleflight` 合并并在锁外进行；被淘汰的池先退役、宽限 `statement_timeout + 30s` 后再关闭。
- **每一次拨号都过出站 SSRF 策略**（`dial.go`）：连接池（pgx `DialFunc`）、探测（lib/pq `Dialer`）、迁移（lib/pq connector）都用 `SSRFSafeDialContext`，所以 DNS 解析结果变化（DNS rebinding）也拦得住；host 字段拒绝逗号、斜杠和空白（pgx 会把它们解释成多主机列表或 Unix socket）。

**可达性粗过滤**（`ForRoutedTenant` + `access.DataPlaneReach`，取舍见 D6）

外部请求带来的可路由 ID / `kb_id` 指向别的独立空间时，先判断调用方能否触达该空间，再决定是否打开它的连接池。放行来源：系统管理员、开启跨租户访问的超管、本空间、ctx 中已解析的 KB 授权或共享 Agent 范围、组织共享（结果缓存 30s，上限 1 万条）。

### 3.5 仓储层：从哪里拿 tenant

仓储按以下优先级决定访问哪个平面，**永远不读 ctx 里的租户**（理由见 D5）：

1. 行或参数上已经有 tenant → 按显式 tenant（`dbForTenant`）；
2. 只有可路由 ID → 按 ID 解出的 tenant（`dbForIDSession` / `dbForPageID`）；
3. 只有 `kb_id` → 按 KB 所属租户（`dbForKB` → `ForKnowledgeBase`）。

平台级扫描（housekeeping、启动 pending 重置、文档进度列表）用 `DataPlanes` 枚举"主库 + 每个 `active` 的 store 行"逐个访问：还没绑定库或已停用的隔离空间不在清单里，也不开连接池（未绑定的库不可能有数据，停用的库不该被拨号）。打不开的平面带着错误留在清单里，由调用方决定跳过还是报告（D17）。housekeeping 每轮只枚举一次。独立平面上的扫描额外带 `tenant_id = ?` 条件，防止残留行被当成别人的。

写入行的 `TenantID` 一律取 **KB 所属租户**，不是调用方租户（见 D7）。

### 3.6 跨平面写入

**统一执行器 `runPlaneSteps(ctx, router, control, tenantID, steps...)`**（`internal/application/repository/dataplane.go`）

一个业务操作被写成一串 `controlStep` / `dataStep`：

- **共享空间**：所有步骤在同一个主库事务里顺序执行——和改造前一模一样。
- **独立空间**：相邻同平面步骤合并成一个事务，换平面就开新事务。因此每个步骤必须独立安全：
  - 数据面写入用行级 CAS（版本 / 状态 / 归属条件）并断言 `RowsAffected`，被别人抢先就变成 no-op；
  - "不能比失败的数据步骤活得更久"的控制面副作用排在数据步骤之后；
  - 少数必须先提交数据面的路径，在后续控制面步骤失败时执行显式补偿。补偿脱离调用方的取消（`context.WithoutCancel`）并限时 30 秒，失败打 ERROR——请求被取消恰恰是最需要补偿的时候。
- **每个数据组重新解析句柄**：数据步骤不是"整个操作解析一次"，而是每组都重新 `router.ForTenant`。长跨面操作（停用、DSN 轮换、空间退役）中途发生 `Invalidate` 时，下一个数据步骤必须失败，而不是继续用已退役的句柄写下去。

**提交顺序**：控制面授权 → 数据面 CAS → 控制面收尾（理由见 D8）。

**已按此规则落地的跨面路径**

| 路径 | 步骤 |
| --- | --- |
| 解析根分配（`knowledge_span_repo.go`） | 控制面取栅栏 → 数据面校验源 → 控制面**重取栅栏**并分配根 → 数据面盖章 `parse_attempt`；独立空间分配后再校验一次，失败撤销根（D10） |
| 重新解析（`knowledge_publication.go` `BeginReparse`） | 解析根分配（同上）→ 控制面清 Wiki 队列、取消旧 span → 数据面先 `fenceParseAttempt` 再重置为 `pending`；被更新尝试取代时返回 `ErrReparseSuperseded`（D12） |
| finalizing 种子（`task_queue.go`） | 控制面栅栏 + KB 守卫 → 数据面状态 CAS → 控制面写 outbox；独立空间 outbox 写失败时补偿回退状态，补偿条件带 `parse_attempt <= 本次尝试`（D11） |
| 停用 Wiki 时释放槽位（`task_queue.go` `drainUnclaimedForTenant`）/ Wiki 结算（`settleWikiClaim`） | 控制面删 op（并记录当时的最新尝试号）→ 数据面先 `fenceParseAttempt` 再 `finalizeSubtask`；被更新尝试取代则不扣减（D12） |
| Wiki 死信恢复（`wiki_recovery.go` `RetryDocuments`） | 控制面读归档 op（含当时的 `attempt`）→ 数据面先 `fenceParseAttempt` 再播种 `finalizing`；被更新尝试取代的文档既不播种也不入队，补偿同样带 `parse_attempt <= ?`（D12） |
| 后处理提交（`knowledge_publication.go` `commitPostProcess`） | 共享空间单事务；独立空间拆分并逐步 fencing，CAS 提交后的 outbox ack 尽力而为（D11） |
| Wiki 结算与回执（`wiki_ingest_progress.go`） | 控制面认领/结算 → 数据面按版本 + 快照 CAS 写页面 → 控制面标记已应用 |
| 草稿发布（`wiki_page.go`） | 控制面授权 → 数据面按回执版本 CAS 发布 |
| 页面创建 KB 守卫 | 共享同事务持锁；独立先在控制面校验再写数据面（D9） |
| 文档硬删除 | 数据面删行 → 显式清理控制面账本（D3） |
| 知识库删除 | 控制面先清队列与 Wiki 账本 → 数据面删行 → 返回前再兜底清一次控制面（与单文档硬删除顺序相反，见 5 第 14 条） |

**过期尝试的防护（fencing）**：解析尝试号在控制面 span 里分配，数据面行上的 `knowledges.parse_attempt` 记录"当前尝试"，每个数据面写入在同一数据面事务里校验它，被新尝试取代就放弃（见 D12）。

### 3.7 检索

优先级固定：

1. KB 绑定了**外部**向量库（Elasticsearch、Qdrant、Milvus 等有自己地址的库）→ 用该库，隔离空间也一样（D23）；
2. KB 绑定的是 Postgres / SQLite 这类"使用服务端数据库"的向量库，且空间为 `dedicated` → 用该空间独立 PG 上的 Postgres 检索器（D23）；
3. 未绑定且空间为 `dedicated` → 用该空间独立 PG 上的 Postgres 检索器；
4. 其余情况 → 原有的空间引擎 / `RETRIEVE_DRIVER` 流程。

`retriever.SetDataPlaneEngineResolver` 原子安装解析器；解析失败**失败关闭**，绝不用主库检索去替一个独立空间检索。容器侧 `dataPlaneRetrieverRegistry` 缓存引擎并记录失效代数（D15）。进程关闭时只清引擎缓存、**不卸载解析器**：卸载会让在飞请求读到"没有独立平面"而回落共享引擎；保留它则路由器关闭后独立空间解析直接报错。容器未配置路由器时显式卸载，避免残留上一个容器的解析器。

### 3.8 迁移

- `migrations/versioned/`（PG 主库）与 `migrations/sqlite/`（Lite）继续承载共享空间的知识面表。
- 新增 `migrations/dataplane/`，只含知识面与检索器对象，不建任何控制面表：
  - `000001_knowledge_plane`、`000002_retriever`、`000003_knowledge_parse_attempt`、`000004_wiki_page_contributions`、`000005_pg_graph`。
- 控制面链上的配套迁移：
  - `versioned/000148`、`sqlite/000062`：`tenant_data_plane`（模式列 + `tenant_data_stores`）；回退 `000148` 时若还有隔离空间直接报错；
  - `versioned/000149`：PG 上删除 `wiki_ingest_results → knowledges` 外键（D3）；
  - `versioned/000150`、`sqlite/000063`：`knowledges.parse_attempt`（D12）；
  - `versioned/000151`：图谱表（共享空间）。
- `RunDataPlaneMigrations` 只应用数据面组，**版本记在单独的 `dataplane_schema_migrations` 表**，不写进程级迁移状态，**不自动恢复 dirty**（D16）。`dataPlaneSchemaVersion = 5`。
- `Capabilities` 在迁移之后探测：`retriever_ready = has_vector && bm25_dialect != "" && has_bm25_index && schema_version >= 5 && !schema_dirty`。字段含义见 `pg-textsearch-multilingual.md` §4.6。
- **升级**（D22）：服务启动后在后台把落后的 `active` 独立库迁到最新版本（多副本在主库上认领、分摊，单副本并发 `DATA_PLANE_UPGRADE_CONCURRENCY`），之后每 `DATA_PLANE_UPGRADE_INTERVAL_MIN` 巡检一次，重试到期的失败库；管理端 `upgrade` 动作和 `enable` 也会迁移。失败时库继续按旧 schema 服务，能力信息里记 `upgrade_error`。
- 静态等价性测试逐表比对两条链的列集合（D16）。
- **演进规则**：给知识面表加列、加索引时，在 `migrations/dataplane/` **追加**新迁移并把 `dataPlaneSchemaVersion` 提到同一版本号；新迁移会在下次启动时自动应用到已绑定的库。`TestDataPlaneSchemaVersionIsLastMigration` 断言常量等于迁移组的最后版本，`TestDataPlaneMigrationGroupLoads` 列出整个迁移组，追加迁移时同步补上名字。

### 3.9 生命周期与管理接口

- **模式选择**（D25）：注册（`UserService.Register`，只在本次同时创建个人空间时生效，邀请注册不暴露）和新建空间（`POST /tenants`，前端「创建空间」弹窗里的「共享 / 隔离」选项）各自传 `knowledge_data_plane_mode`；**空值就是 `shared`，不从账号或其他空间继承**；非法值返回 400。选「隔离」时界面提示：建好后要在「设置 → 数据隔离」填写 PG 连接，填好之前这个空间的知识库功能不可用。
  - 管理员跨空间创建（`createTenantAdminRequest`）可在同一请求附带 `connection_config`：**带连接配置必须同时声明 `dedicated`**，否则返回 400（静默丢弃连接会让调用方以为数据已隔离）。
- **创建即 `dedicated`，绑定只补连接**：`dedicated` 空间在没有 store 行时知识面失败关闭（3.4），因此"先建空间、再绑定"之间不存在任何写入落到主库的窗口。管理员带有效 `connection_config` 时，空间落库后**立即**（在建 Owner 成员、设默认空间之前）调 `Manager.Bind`；失败只需删除刚建的空间，`ErrInvalidConfig` 映射 400，其余错误返回通用 500 文案、原始错误只进日志。
- **绑定（`Manager.Bind`）**：用于 `dedicated` 但还没有 store 行的空间。校验顺序：连接配置可解析（否则 `ErrInvalidConfig`）→ 空间存在且模式为 `dedicated`（否则 `ErrTenantNotFound` / `ErrNotDedicated`）→ 该空间还没有 store 行（否则 `ErrAlreadyConfigured`）→ 目标库没有被其他空间绑定（含已停用的，否则 `ErrInvalidConfig`）→ 控制面知识面表里没有该空间的数据（`requireEmptyControlPlane`）→ 目标前置校验 `validateTarget`（SSRF、目标库不得已含控制面表、BM25 前置条件，见 D20）。全部通过后在脱离调用方取消、限时 2 分钟的 ctx 上迁移并探测，**schema 达到当前版本且不 dirty** 才在事务中写入 `active` store 并 `Invalidate`；任何一步失败都不落 store 行，空间保持"已选隔离、未配置、可重试"。
- **生命周期动作**（都要求空间存在且为 `dedicated`）：`probe` 重新探测；`upgrade` 迁移到最新版本并探测（D22）；`disable` 置 `disabled` 并失效；`enable` 先迁移、探测、确认 schema 达标再置 `active`。写库一律列级更新，并发动作不会互相覆盖整行快照。
- **删除空间**：`TenantHandler.DeleteTenant` 成功后调 `Manager.Retire`：store 置 `disabled`、释放本副本连接池。store 行与凭据保留（空间是软删，数据要能恢复或离线清理）。
- **空间级数据平面接口**（`/api/v1/tenants/:id/data-plane`）：`GET` 返回 `StatusView`（模式、是否已配置、状态、能力、上次探测时间、脱敏连接配置，密码固定返回 `***`）；`PUT` 请求体为 `{connection_config}`，调用 `Manager.Bind`。JWT 需当前空间 Admin+ 或 SystemAdmin，且路径 `:id` 必须等于当前空间；API key 需 full-access 或 `manage_tenant_settings`，**平台 key 另需 `system_tenants_manage`（AND 语义，D21）** 并由 `X-Tenant-ID` 指定目标空间。
- **管理端**（SystemAdmin）：`GET /api/v1/system/admin/tenants/:id/data-plane` 同上；`PUT` 支持 `probe` / `upgrade` / `disable` / `enable` / `configure`（未传 `action` 但带了 `connection_config` 时默认 `configure`）。
- **两个接口共用一套错误映射**（`dataPlaneErrorStatus`）：空间不存在 404；没有配置独立库 404；空间不是隔离模式 409；已配置 409；连接配置非法 400；其余错误只记日志、返回通用文案（D18）。
- **管理器单例**：`dataplane.Manager` 由容器构造一次，注入两个接口的 handler、空间创建和启动升级任务。
- **设置页可见性**：「数据隔离」设置页按**当前选中空间**的模式显示（登录信息里每个成员关系都带上该空间的模式），仅隔离空间可见、最小角色 `admin`。未配置时展示连接表单（`sslmode` 默认 `require`）；已配置后只读展示脱敏连接信息、状态、向量/全文能力（含方言）、schema 版本和升级错误。

### 3.10 性能隔离

| 资源 | 机制 | 决策 |
| --- | --- | --- |
| 数据库连接 | 每空间独立池、池数上限、每池连接上限、锁外拨号 | D13 |
| 慢查询 | 独立库 `statement_timeout` 默认 120s | D13 |
| 解析 worker | 每副本、每空间并发上限，超限延后重试 | D14 |
| 外部伪造 ID 挤占连接 | 可达性粗过滤，先判断再开池 | D6 |

### 3.11 失败语义

| 场景 | 行为 |
| --- | --- |
| 文档进度列表（平台管理员的跨空间读） | 打不开或查询出错的独立平面跳过，响应里用 `unavailable_tenants` 列出这些空间，前端提示「以下空间暂不可用」；主库出错才整页失败；单个文档详情所在平面不可用时返回错误 |
| 跨空间只读查询（`SearchKnowledgeInScopes`、Wiki `SearchAcross`、按 ID 批量读 knowledge / chunk / 标签关系） | 某个独立平面打不开或查询出错 → 告警并跳过，它的行当作不存在，其余空间照常返回；主库出错才报错。共享空间都在主库，合并成一次查询。写入路径和单个 ID 的解析不跳过，照常报错（`skipUnavailablePlane`、`readIDGroups`） |
| housekeeping 各项清扫、启动 pending 重置（平台级维护） | 单个平面不可用或查询失败 → 告警并跳过该平面，其余继续；独立平面上的写条件额外带 `tenant_id` |
| `dedicated` 空间尚未绑定连接 | 知识面整体失败关闭（`ErrStoreMissing`），直到 `Bind` 成功；平台级扫描不列出它 |
| 独立库升级失败 | 继续按旧 schema 服务，能力信息记 `upgrade_error`（固定文案，细节在日志）；依赖新表的功能在该空间报错，直到升级成功。临时故障按 1 分钟起、最长 1 小时的退避自动重试；迁移中途失败（dirty）不自动重试，等管理员修复 |
| 解析任务超出空间并发份额 | 延后重试，不消耗重试次数；最后一次尝试强制放行 |
| 数据平面接口（空间级与管理端） | 见 3.9 的统一错误映射；其他错误只记日志、返回通用文案 |
| 绑定失败 | 不落 store 行，空间保持隔离、未配置状态，可修正配置后重试；外部 PG 上已建对象不清理（5 第 4 条） |
| 创建空间时绑定失败 | 删除刚建的空间，日志保留原始错误，响应不回显 |
| 检索器解析失败 | 失败关闭，不回落主库检索 |
| 外部 ID 指向不可达的独立空间 | 等同"行不存在"，不开池、不回落、不泄露存在性 |

---

## 4. 关键决策

每条按"问题 → 决策 → 为什么 → 代价"记录；"为什么"里包括被放弃的方案。

### 4.1 架构边界

#### D1 隔离粒度是空间，不是知识库

- **问题**：独立库按空间绑定，还是按知识库绑定？
- **决策**：按空间。一个空间只绑定一个知识数据库。
- **为什么**：隔离诉求（合规、驻留、计费、备份）的主体是客户，客户对应空间。知识库级会让连接池数随知识库数量膨胀；空间内跨知识库检索、文档移动、克隆都会变成跨库操作。
- **代价**：同一空间内无法让个别知识库单独落库。

#### D2 `knowledge_processing_spans` 留在控制面

- **问题**：处理轨迹是按文档记的，看起来应该跟文档走知识面。
- **决策**：留在控制面，独立库不建该表，span 仓储不做平面路由。
- **为什么**：两条硬约束。① `ExcludePendingPostProcess` 用同一条 SQL 的 `EXISTS` 把 span 与 `task_pending_ops` 关联，拆库后这条语句无法成立；② Wiki 源代次栅栏用 `pg_advisory_xact_lock`，advisory lock 是库级的，跨库不互斥，栅栏必须和它保护的队列行在同一个库。
- **代价**：解析尝试号在控制面，数据面写入无法和它同事务校验——这正是 D12 要解决的问题。

#### D3 `wiki_ingest_*` 留在控制面；账本外键改为显式清理

- **问题**：Wiki 摄入的计划、页面进度、结果账本跟文档走，还是留在控制面？`000142` 给 `wiki_ingest_results` 加了指向 `knowledges(id) ON DELETE CASCADE` 的外键怎么办？
- **决策**：三张表留在控制面。`000149` 在 PG 上删除该外键；SQLite 保留（Lite 是单库，级联仍然正确）；知识库删除路径通过 `WikiIngestResultCleaner` 显式、幂等地清理账本。
- **为什么**：这三张表以队列行为键，和 `task_pending_ops`、span、死信一起在控制面事务里读写；搬到知识面会把一次结算拆成跨库多事务。外键则必须删：独立空间第一次 Wiki 摄入就会因控制面没有文档行而外键失败，`ON DELETE CASCADE` 也永远够不到文档所在的库。
- **代价**：清理靠代码而不是数据库保证，新增删除入口必须记得调用（当前只有知识库删除一个调用点，见 5 第 14 条）；`down` 迁移以 `NOT VALID` 加回外键（期间写入的行可能没有主库文档行）。

#### D4 用"自带 tenant 的 ID"做路由，不建定位索引

- **问题**：只拿到一个文档 / 分块 / 页面 ID 时，怎么知道去哪个库？
- **决策**：把 tenant 编进 ID（3.3 的格式），长度与 UUID 相同。
- **为什么**：放弃的方案是"控制面定位表（id → tenant）"：每次 ID 查询多一次主库往返，且定位表和数据行分属两个库，写入必须双写，双写本身又是一个跨库一致性问题。编进 ID 则路由是纯计算，零额外 IO、零一致性问题。等宽 36 字节避免了改列和迁移存量数据。
- **代价**：旧 UUID 无法路由，只能回主库——前提是独立库只承载新 ID，这由"模式在创建时确定、绑定只补连接"保证。ID 暴露了 tenant 编号（不是机密，且有 D6 的粗过滤防滥用）。

### 4.2 路由与访问控制

#### D5 路由来源：显式 tenant > 可路由 ID > KB 所属租户，永不按 ctx

- **问题**：Wiki 仓储等很多方法只按 `knowledge_base_id` / `slug` 查询，原实现从 ctx 取租户选库。
- **决策**：按 3.5 的优先级选库；仓储层完全不读 ctx 租户。`ForKnowledgeBase` 用 `Unscoped` 查 `knowledge_bases.tenant_id`（软删的 KB 也要能解析，删除清理要找到行在哪个库），查不到不缓存、回主库。`SearchAcross` 按平面分组扇出，多平面时按 `match_rank DESC, updated_at DESC` 合并后截全局 top-N。
- **为什么**：ctx 租户在两种常见场景下是错的：后台 worker 往往没有 ctx 租户；请求访问"别的独立空间共享过来的知识库"时，ctx 是调用方，而数据在 KB 所属空间的库里。按 ctx 选库要么读不到，要么写进主库——后者会产生永远读不到的数据。
- **代价**：每个 KB 首次访问多一次主库主键查询，之后命中缓存。

#### D6 外部 ID 的可达性粗过滤

- **问题**：可路由 ID 的 tenant 由写入方决定，外部调用方可以伪造一个指向任意独立空间的 ID（或传入别人的 `kb_id`），在逐 KB 鉴权之前就让服务打开、并挤占那个空间的连接池。
- **决策**：`ForRoutedTenant` 在开池前做一次粗过滤（`forID` 与 `ForKnowledgeBase` 都经过它）。仅当同时满足"ctx 带请求守卫标记（`types.WithDataPlaneIDGuard`，由 `applyAuthSession` 给每个已认证请求打上）、目标既非调用方也非执行租户、目标为 `dedicated`"时才问策略。不可达等同"行不存在"：批量分组丢弃该租户，单 ID 返回 not-found 哨兵，`SearchAcross` 跳过该 KB。策略自身出错原样返回，不当作拒绝。
- **为什么**：鉴权在 service 层，但开池发生在仓储层，比鉴权早；不做这一层，鉴权再严也挡不住"让我替你开连接"的放大攻击。同时不能回落主库（写入会落错库），也不能区分"不存在"和"无权"（会泄露存在性）。由调度器或队列 worker 发起的后台流程不带守卫标记，不受限制；`ForTenant` 的显式 tenant 来自已鉴权的行，视为可信。
- **守卫随请求派生的后台工作传递**：守卫是 `types.DataPlaneIDGuardContextKey`，在 `contextCloneAcrossDetach` 里登记为 `true`，所以 `logger.CloneContext` 派生的异步 QA、摄入等工作仍受粗过滤。策略用到的输入（调用方、KB 授权、共享 Agent 范围、执行租户、系统管理员标记）本来就随克隆保留，保留守卫不会拒绝请求本身被允许做的事。
- **接线**：`initDataPlaneRouter` 直接用主库构造 `KBShareRepository`，不走 DI——router 被早期 `Invoke`（连接池清理、启动 pending 重置）解析，那时仓储层还没注册。
- **代价**：这只是粗过滤不是授权，逐 KB 权限检查照常执行；组织共享撤销后最多 30s 内该空间的池仍可能被打开（行数据仍受逐 KB 检查保护）。

#### D7 写入行的 `TenantID` 取 KB 所属租户

- **问题**：`WikiPageHandler.validateWikiKB` 从 Gin 上下文取调用方租户，经共享访问创建的 Wiki 页面/目录 `TenantID` 是调用方——KB 守卫按 `id + tenant_id` 校验会失败，或落到错误平面。KB 删除时账本清理和异步删除任务 payload 也用了 ctx 租户，共享调用方会清不到所属空间的账本。
- **决策**：`validateWikiKB` 返回 `kb.TenantID`；`DeleteKnowledgeBase` 用 `ownerTenantID = kb.TenantID`（缺失时退回 ctx）做账本清理和 `KBDeletePayload.TenantID`，`cleanupTasksForKnowledgeBase` 显式接收所属租户。审计仍记 ctx 租户——审计记录的是操作者。
- **为什么**：行的归属必须和它所在的库、所属 KB 一致，这三者都由 KB 决定。
- **为什么其他写入点没改**：知识创建、FAQ、标签等服务从**请求 ctx** 取租户，而 KB 访问中间件已用 `grant.Context`（`WithExecutionTenant`）把请求 ctx 改写成 KB 所属租户，这些路径本来就对；只有直接读 **Gin 键**的地方会拿到调用方租户。

#### D21 平台 API key 的平台级能力是 AND，不是 OR

- **问题**：空间级数据平面接口允许"full-access 租户 key / `manage_tenant_settings` / 平台 key 带 `system_tenants_manage`"任一即可。平台 key 能通过 `X-Tenant-ID` 触达**任意**空间，把它当成"任一满足即可"意味着一个只带 `system_tenants_manage` 的平台 key 可以操作别的空间的数据平面，而它本来只需要用于系统级租户管理。
- **决策**：路由策略新增 `PlatformCapabilities`：平台 key 必须**额外**具备其中全部能力（`WithPlatformCapability`），且这项检查在 full-access 短路**之前**执行；原有的 any-of `Capabilities` 仍然必须满足其一。
- **为什么**：any-of 描述"谁能用这条路由"，平台级能力描述"跨空间调用还需要什么"，两者是不同维度，混在一个列表里会让平台 key 绕过更严格的意图。
- **代价**：新增平台级路由时必须显式声明 `WithPlatformCapability`，否则平台 key 不会受额外约束。

### 4.3 跨平面一致性

#### D8 提交顺序：控制面授权 → 数据面 CAS → 控制面收尾

- **问题**：独立空间无法用一个事务覆盖两个库，先提交哪一边？
- **决策**：Wiki 结算、草稿发布等按"控制面授权/结算 → 数据面 CAS → 控制面收尾"；数据步骤失败时保留已提交的控制面状态。
- **为什么**：反过来（先在数据面释放计数、再去控制面结算），一旦结算失败，会把**下一轮**解析的计数提前扣掉，这种损失无法自动识别和修复；而按此顺序失败只会留下"文档停在 finalizing""页面已写但回执未标"这类**可识别的中间态**，housekeeping 能兜住。放弃的方案是 PG 两阶段提交（prepared transactions）：要求每个独立库开启 `max_prepared_transactions`，悬挂事务还需要协调者恢复，运维成本和故障面都更大。
- **兜底**：housekeeping Sweep A 把长时间停在 `pending` / `processing` / `finalizing` 的行置为失败，并写明停在哪个阶段。
- **代价**：阈值窗口内用户看到的是"处理中"而不是立即失败。

#### D9 页面创建的 KB 守卫：共享同事务，独立先校验

- **问题**：`knowledge_bases` 在控制面、页面行在知识面，"KB 还活着"的守卫放哪？
- **决策**：共享空间守卫与插入在同一事务（`SHARE` 锁串行化 KB 软删除，与改造前一致）；独立空间先在控制面校验，再在数据面事务里插入。
- **为什么**：共享空间不能退化；独立空间跨库无法持锁，接受一个极小窗口。
- **代价**：独立空间在"校验通过 → 插入"之间可能被 KB 删除抢先，结果是多一行随后被删除清理带走。

#### D10 解析根分配：独立空间分配后再校验，失败撤销根

- **问题**：独立空间的源校验事务在根分配前就已提交，中间可能插入一次手动编辑，过期的生产者会留下一个打开的尝试。
- **决策**：`rootSteps` 为独立空间追加一次数据面重校验；失败则把刚提交的根置为 `cancelled`（`SOURCE_CHANGED`）并返回原错误。共享空间同事务持锁到提交，不需要。
- **分配必须在栅栏内**：独立空间每个步骤是独立事务，第一步取的 advisory 锁随事务提交就释放了。分配步骤因此**重新取栅栏**再算 `MAX(attempt)+1`；否则并发分配会读到同一个最大值，得到同号的两个根（根的 `span_id` 随机，唯一键 `(knowledge_id, attempt, span_id)` 挡不住），fencing 无法区分。`AdoptLegacyParse` 同理，且在锁内重新读一次最新根：判定之后若已有新的有版本根落地，就让位而不是压过它。共享空间在同一事务里重入同一把锁，没有额外开销。真实 PG 上 16 路并发分配：修复前每轮出现 6 个重复号，修复后为 0。
- **代价**：多一次数据面往返；被撤销的尝试留在 span 树里供排查。

#### D11 拆分提交与补偿只属于独立空间

- **问题**：`commitPostProcess` 最初以"ID 可路由"判断是否拆分提交——但共享空间的新 ID 同样可路由，于是共享空间也被拆成两个事务，失去原子性。`SeedKnowledgeFinalizingWithPendingOp` 在 outbox 写失败时无条件调用 `revertFinalizingSeed`，而共享空间的状态 CAS 与 outbox 本在同一事务、已一起回滚，补偿反而会改写另一个 worker 刚写入的状态。
- **决策**：先判断平面是否 `dedicated`，非独立一律单事务；种子补偿只在 `dedicated && promoted && insertErr != nil` 时执行。
- **为什么**：这是目标 3（共享空间零行为变化）的直接要求。"ID 可路由"描述的是 ID 格式，"是否独立库"描述的是空间属性，二者不能混用。实现上"独立"判定以"ID 可路由"为前置（旧 UUID 解不出 tenant，一律按共享处理），这在语义上等价：独立库只承载可路由 ID（D4）。
- **独立空间的 ack 是尽力而为**：数据面 CAS 提交后，推进就是事实。若随后控制面 ack 失败仍返回错误，重试会看到行已不在 `processing`，把它当成"已取消"而跳过富化投递，文档带着未投递的子任务计数停在 `finalizing`。因此 ack 失败只记告警、照常返回 `promoted=true`（ack 也脱离调用方 ctx 执行）。残留的 outbox 行由 `rearmPostProcess` 的回放清理：文档已不在 `processing` 时直接删除——wiki 分支的 finalizing 种子一直靠这条路径清理 `publish` 行。
- **验证**：`internal/application/repository/dataplane_cross_plane_atomicity_test.go`、`dataplane_parse_attempt_test.go`（`TestSetFinalizingReportsPromotionWhenDedicatedAckFails`）。

#### D12 `knowledges.parse_attempt` 作为数据面 fencing token

- **问题**：解析尝试号在控制面 span 里（D2）。独立空间的数据面写入和控制面栅栏检查不在同一事务，被重新解析取代的旧 worker 可能在栅栏检查之后仍把旧结果写进数据面。
- **决策**：数据面行上增加 `parse_attempt`，只做 fencing 不做计数（GORM 只读 `<-:false`，业务代码无法误写）。
  - 盖章：根分配时单调写入（`parse_attempt < ?`）；`AdoptLegacyParse` **新分配**根时同样盖章（`stampParseAttempt`），复用已有 adopted 根时不盖章——若该根早于升级创建，行上仍是 0，按下方"兼容"规则处理，新尝试盖章后照样拦住它。
  - 校验：数据面写入在**同一数据面事务**里 `FOR UPDATE` 读该列，`stamped > attempt` 即放弃（`fenceParseAttempt` → `errSkipParseOwner`）。
  - 覆盖：`lockParseOwnerRow`（`withParseOwner` / `PublishKnowledgeIndex`）、`CancelParse`、`FailExhaustedParse`、`RestoreFileSource`、`SaveAttemptSummary`、`PublishTableChunks`、`FinishImage`、`StartImage`（条件 `parse_attempt <= ?`）、`commitPostProcess` 拆分路径、`FinalizeSubtask`、种子数据步骤、`BeginReparse` 的重置步骤、停用 Wiki 时的槽位释放（`drainUnclaimedForTenant`）与 Wiki 结算（`settleWikiClaim`）——后两者没有调用方的尝试号，用控制面步骤里观察到的最新尝试号做栅栏；种子补偿 `revertFinalizingSeed` 与 Wiki 死信恢复 `RetryDocuments`（播种与补偿）都带 `parse_attempt <= ?`。
  - 注意：`SaveAttemptSummary` 等 CAS 命中 0 行时返回 `nil` 而非错误，语义是"本次投递不再是所有者、跳过"，后续写入不会执行，调用方得到 `saved=false`。
- **为什么**：fencing 的检查和写入必须原子，所以 token 必须和被保护的行在同一个库。放弃的两个方案：① 把尝试计数整体搬到数据面——违反 D2 的硬约束；② 每次数据面写前回查控制面 span——检查与写入不在一个事务，窗口仍在。只搬"当前尝试号"这一个值，计数和历史仍留在控制面，两边各守其职。
- **兼容**：存量行 `parse_attempt = 0`，任何尝试都能写；`attempt <= 0` 的旧投递只依赖 span 栅栏。共享空间同样盖章（与控制面同事务，无额外往返）。
- **代价**：数据面写入多一次行锁读；三条迁移链各加一个迁移；**新增数据面写入口必须调用 `fenceParseAttempt` 或带 `parse_attempt` 条件**（当前覆盖面靠 review 保证，见 5 第 10 条）。

### 4.4 性能隔离

#### D13 连接池：锁外拨号、退役而非关闭、语句超时

- **问题**：原连接池在全局锁内拨号，一个连不上的独立库会让所有空间取池排队；淘汰时直接 `Close`，会打断正在使用该池的请求；独立库没有语句超时，一条慢查询可以长期占住连接。
- **决策**：`singleflight` 合并同空间拨号、拨号移到锁外；被淘汰或 DSN 轮换的池先退役（`SetMaxIdleConns(0)`），宽限 `statement_timeout + 30s` 后关闭；router 关闭时清空退役池，此后取池返回 `errPoolCacheClosed`；DSN 加连接超时、语句超时和 `application_name`（方便在租户 PG 侧识别和限流）；store 行与模式同 TTL 缓存，避免每次取池都查主库。
- **为什么**：隔离的目标是"一个空间的故障只影响它自己"。锁内拨号让单点故障变成全局阻塞；直接关池让正常的淘汰变成用户可见的报错。宽限期取"语句超时 + 30s"，是因为语句超时保证了在途查询的上界。
- **失效代数**：`invalidate` 递增该租户的代数；路由器在读目录、拨号之前采样一次并把它传给连接池，完成时若已变化则不装入缓存、直接退役（已在等待的调用方照常拿到句柄）。否则"拨号中被禁用"的平面会在失效后把池装回去。路由器的模式 / store 缓存用同一个代数，不再单独维护一份。
- **代价**：退役池在宽限期内仍占对端连接；超过 120s 的单条数据面语句会被 PG 取消，有需要时调 `DATA_PLANE_STATEMENT_TIMEOUT_SEC`。"最多 100 个池"只约束**缓存中**的池：退役池不计入上限，数量取决于宽限期内的失效 / 淘汰次数；退役池已 `SetMaxIdleConns(0)`，只持有在途连接，单个约 90 KB + 一个定时器。

#### D14 解析任务按空间限并发（副本级份额）

- **问题**：一个空间批量上传会占满 core / shared 池的全部解析 worker，其他空间的第一篇文档要排在它整个积压之后。
- **决策**：`internal/router/parse_fairness.go`，作为 asynq mux **最外层**中间件，只作用于 `document:process` / `manual:process`：
  - 每副本、每空间维护在飞计数，超过上限返回 `ErrParseThrottled`；
  - 服务端 `IsFailure` 把它判为非失败，**不消耗重试次数**；`RetryDelayFunc` 给出延后：基础 3s，按 30s 窗口内的被延后次数 / 上限递增，封顶 60s，再加不超过 50% 的抖动；
  - asynq 在 `Retried >= MaxRetry` 时先于 `IsFailure` 直接归档，所以**最后一次尝试强制放行**（仍计入占用），保证不会因限流丢任务；
  - 上限：`asynq.parse_tenant_max_concurrency` / `WEKNORA_PARSE_TENANT_MAX_CONCURRENCY`。未配置时自动取 `(core + shared) − max(1, ⌊(core + shared)/4⌋)`——默认 8 + 6 = 14 个槽，单空间最多占 11 个，至少留 3 个给其他空间；`0` 关闭；正数为显式值。
- **为什么**：
  - **最外层**：被延后的任务没有真正执行，不能进入死信、Langfuse、span 等内层，否则会产生假失败和假轨迹。
  - **副本级而不是全局**：每个副本拥有自己的 worker 槽，"任何空间最多占我 N 个槽"正是要的隔离；不需要 Redis 租约，也就不存在 worker 崩溃后租约泄漏、需要回收的问题。集群总上限随副本数线性增长，和容量同比。
  - **延后而不是阻塞等待**：在 handler 里等槽会占住 worker，等于没限；放回队列才能把槽让给别的空间。
  - **递增延后**：深积压如果每 3 秒全部回弹一次，会在 Redis 里高频空转。
- **默认值的取舍（已确认）**：保持自动值。单空间部署会在突发时损失约 1/5 解析吞吐，由运维显式设置 `WEKNORA_PARSE_TENANT_MAX_CONCURRENCY=0` 关闭；不做"按空间数量自动关闭"——空间是动态创建的，启动时的判断会随时间悄悄失效。
- **代价**：被延后的任务在任务监控里显示为 retry 状态，`LastErr` 是限流说明；housekeeping 的队列探测包含 retry 集合，不会误判为卡死。Lite 模式（进程内执行器）不启用。份额是副本级的，同一空间在多副本上的总并发 = 份额 × 副本数。

### 4.5 检索、迁移与失败语义

#### D15 检索器：解析器原子安装 + 缓存失效代数

- **问题**：检索器解析器原是包级变量（容器启动/关闭时写、请求并发读）；缓存的引擎在连接池失效后可能仍被返回。
- **决策**：解析器改为原子指针 + `SetDataPlaneEngineResolver`；缓存条目记录构建时的失效计数与全局 epoch，失效后丢弃在飞构建的引擎并重建，连续 3 次构建都被失效则失败关闭。
- **为什么**：路由失效会关闭底层连接池，旧引擎既不能被返回，也不能被一次慢构建重新塞回缓存。
- **先采样代数、再解析句柄**：每轮先读失效计数与 epoch，再 `router.Dedicated` 取句柄。反过来（先取句柄再采样）会让"取句柄之后、采样之前"落下的一次失效被漏掉，引擎就会以新代数缓存、却建立在刚被退役的池上，直到宽限期结束才暴露。
- **`Invalidate` 的顺序是先退役池、再跑钩子**：反过来的话，钩子清掉缓存后、池退役前，并发的重建会从仍在缓存里的旧池构建引擎并以新代数缓存，之后池被退役、宽限期结束即关闭，缓存却一直指向它。按现顺序，两步之间最多返回一个基于退役池的引擎，该池仍在宽限期内可用。
- **关闭期不卸载解析器**（见 3.7）。

#### D16 数据面迁移：不自动恢复 dirty，schema 快照必须有等价性测试

- **问题**：① `RunDataPlaneMigrations` 原本开启 `AutoRecoverDirty`；② `migrations/dataplane/` 是手工快照，不从控制面迁移链派生，控制面给知识面表加列时独立库会静默缺列；③ 两条迁移链原来共用 golang-migrate 默认的 `schema_migrations` 表。
- **决策**：① 关闭自动恢复，dirty 直接报错并给出版本号；② 静态等价性测试解析两条迁移链逐表比对列集合，并断言数据面没有知识面之外的表；另有可选的 PG 实测列对比（`WEKNORA_DATAPLANE_TEST_PG_URL` + `WEKNORA_DATAPLANE_TEST_CONTROL_PG_URL`）；③ 数据面迁移版本记在 `dataplane_schema_migrations`。
- **为什么**：自动恢复是"回退版本号 + 重跑"，会在**客户真实知识数据**上重复执行一个已部分生效的迁移，风险远大于停下来等人。快照漂移是静默错误，只能靠测试强制拦截。两条链各用一张版本表，从结构上就不会互相把对方的版本号当成自己的。
- **代价**：独立库迁移失败需要人工介入；新增知识面列必须同步写数据面迁移，否则测试失败——这正是目的。静态测试只比较**列集合**，索引、约束、默认值、触发器、列类型的漂移拦不住，只能靠 3.8 的演进规则和 review。已知的一处类型差异：数据面 `tenant_id` 为 `bigint`，控制面部分表为 `INTEGER`；数据面更宽、Go 侧为 `uint64`，功能无影响。
- **down 迁移**：数据面 `000001.down` 会删除 `chunks_seq_id_seq` / `knowledge_tags_seq_id_seq`（序列没有 `OWNED BY`，删表不会带走）；SQLite `000062_tenant_data_plane.down` 会删除 `tenants.knowledge_data_plane_mode`，否则回退后再升级会报重复列。两者已在真实 PG / SQLite 上做过 up → down → up 往返。

#### D17 一个平面不可用只影响它自己

- **问题**：某个独立库没绑定、被停用或连不上时，平台级的读和维护怎么办？原实现里文档进度控制台只要有一个平面打不开就整体 500，而"没绑定库"和"被停用"在新建隔离空间后是常态。
- **决策**：
  - 平面清单只列 `active` 的 store（3.5）：没绑定、已停用的空间根本不进清单，不开池。
  - 打不开或查询出错的独立平面：文档进度列表跳过并在 `unavailable_tenants` 里列出；housekeeping、启动 pending 重置跳过并告警（`sweepCandidates`、`sweepStuckSummaries`、`terminalKnowledgeStates` 在单平面失败时 `continue`）。
- **为什么**：控制台是平台管理员看全局的地方，一个客户的库挂了不能让所有人都看不到；但也不能静默少一块——少了会被读成"那个空间没有文档"，所以明确列出不可用的空间。平台维护如果因一个库挂掉而整轮中止，其他空间的卡死任务都得不到恢复；跳过是安全方向，下轮再试。
- **代价**：控制台对不可用的空间只能显示"暂不可用"，看不到它的文档。

#### D18 管理端不回显底层错误

- **问题**：数据平面接口和空间创建原本把 `err.Error()` 直接返回给调用方。
- **决策**：哨兵错误映射为明确状态（404 / 409 / 400 + 固定文案）；其他错误只记日志、返回通用文案；创建空间绑定失败不带 `details`。
- **为什么**：迁移、探测、驱动错误可能带主机名、用户名、DSN 片段。
- **代价**：排查需要看服务端日志。

#### D20 绑定目标的前置校验：SSRF、控制面库、重复绑定、BM25 前置条件

- **问题**：绑定一个独立库意味着服务端会去拨号一个**调用方指定**的地址，并在上面跑迁移。这是用户输入边界：① 可以借此探测内网（SSRF），绑定时校验过的域名之后也可能解析到别的地址；② 目标如果其实是控制面库，该空间的知识行会通过一个同时装着所有空间控制数据的句柄读写；③ 两个空间绑到同一个库，会通过不带 `tenant_id` 的扫描看到彼此的行。
- **决策**：
  1. 绑定时 `ValidateConnectionAddr` 对实际拨号地址（裸 host 补默认端口 5432）执行统一的出站 SSRF 策略；之后**每一次拨号**（池、探测、迁移）都经 `SSRFSafeDialContext` 再判一次（3.4）。
  2. `ControlPlaneTablesPresent` 探测目标库是否已有 `tenants` / `knowledge_bases`，有则拒绝。
  3. 目标库（host:port/dbname）已被其他空间绑定（含已停用）则拒绝。
  4. BM25 前置条件不满足则拒绝（见 `pg-textsearch-multilingual.md` §4.8）。
  任何一项失败都返回 `ErrInvalidConfig`，不落 store 行、不跑迁移。
- **为什么**：这是"由谁触发外部连接"的边界，和向量库 Base URL 属于同一类，必须复用同一套策略；只在绑定时校验挡不住 DNS rebinding，所以放到拨号层。控制面库和重复绑定都是静默且难以恢复的误配置，绑定时明确失败最好。
- **运维约束**：出站策略封禁 PostgreSQL 默认端口 5432，且拒绝裸 IP，因此专用库主机通常必须显式加入 `SSRF_WHITELIST` / `SSRF_WHITELIST_EXTRA`（白名单判定先于端口与 DNS 判定）。
- **代价**：白名单之外的专用库无法绑定；探测多一次目标库往返；两个空间同时绑定同一个库的并发窗口没有加锁（管理员操作，接受）。

### 4.6 生命周期、升级与产品边界

#### D19 创建即最终模式，绑定只补连接；不做运行时切换、不做 Redis 广播失效

- **问题**：
  1. 如果允许空间从 `shared` 切到 `dedicated`，其他副本在 30s 模式缓存内仍按 `shared` 把写入落进主库，切换后这些行永远读不到；存量数据还要搬迁。
  2. 删除空间后其独立连接池不释放，store 仍是 `active`。
- **决策**：
  1. **创建即最终模式**：空间按 `dedicated` 落库，在有 store 行之前知识面失败关闭（3.4），绑定连接只是补齐缺失的 store 行。生产路径上不存在 shared → dedicated 的窗口，也不需要等待模式缓存过期的屏障。原来作为"内部能力"保留的两阶段切换（`Manager.Provision`、`preparing` / `failed` 状态）没有调用方，已删除。
  2. **删除收尾**：`Manager.Retire` 把 store 置 `disabled` 并 `Invalidate` 本副本；其他副本 TTL 后对已删空间返回 `ErrTenantNotFound`，池随空闲回收。
- **为什么不做在线切换**：真正的难点是存量数据搬迁，不是缓存窗口；产品也没有这个需求。将来要做，应设计为异步任务 + 状态轮询。
- **为什么不做 Redis 广播失效**：唯一会改变"写入落在哪个库"的转换已不存在。`disable` / `enable` / `probe` / `upgrade` / 删除在其他副本上最多滞后一个 TTL，期间访问的是同一份数据或被拒绝，不会写错库。广播只能缩短窗口、不改变正确性，却要引入常驻订阅、重连处理。若将来产品要求"停用必须全网立即生效"，再单独给 `disable` 加。
- **代价**：`dedicated` 空间在绑定成功前完全不可用，这是"消除窗口"的必然结果。

#### D22 独立库自动升级与失败重试

- **问题**：独立库只在绑定时跑过一次迁移，之后永远停在当时的版本。新版本给知识面加表（例如 `000005_pg_graph`）后，已绑定的库会在运行时报 `relation does not exist`。
- **决策**：`Manager.Upgrade(tenant)` = 迁移到最新版本 + 重新探测 + 写回能力 + 失效。三个触发点：
  1. 后台巡检 `RunUpgrades`（每个副本都执行，不阻塞启动，SQLite 部署不执行）：启动时立即跑一次 `UpgradeAll`，之后每 `DATA_PLANE_UPGRADE_INTERVAL_MIN`（默认 5 分钟）再跑一次：
     - 只挑「到期」的 `active` store（`upgradeDue`）：记录的 schema 落后或上次升级失败，**不是 dirty**，并且已过 `next_upgrade_at`。已是最新的不连库，没有到期的巡检只花一次主库查询；
     - 打乱顺序，单副本最多 `DATA_PLANE_UPGRADE_CONCURRENCY`（默认 32）个库同时迁移；
     - 迁某个库前先在**主库**的 `tenant_data_stores` 行上写租约认领：`UPDATE … SET upgrade_lease_owner = <随机 ID>, upgrade_lease_until = now + DATA_PLANE_UPGRADE_LEASE_MIN（默认 30 分钟） WHERE tenant_id = ? AND status = 'active' AND (租约为空或已过期)`，更新到一行才迁，否则说明别的副本正在迁，直接跳过；认领后重读 store，别的副本已完成或已被停用的也跳过。升级结束只清自己的租约（按 owner 匹配），副本挂掉时租约到期自然释放。认领只是一条 UPDATE，之后不占主库连接；
  2. 管理端 `upgrade` 动作（不看记录的版本，直接迁，用于从旧备份恢复的库）；
  3. `enable`。
  失败时**不改 store 状态**：保留上一次的能力快照，额外写 `upgrade_error`（固定文案，细节只进日志），库继续按旧 schema 服务。`Bind` / `Enable` 只有 schema 达到当前版本且不 dirty 才写 `active`。
  失败后先读一次目标库的迁移状态，按两类处理（`failedUpgradeCapabilities`）：
  - **dirty**（某个迁移已经开始执行、中途失败）：记 `schema_dirty` 和停在的版本，`upgrade_error` 写明「停在第 N 个迁移、需要修复」，**不安排自动重试**（`next_upgrade_at` 为空），巡检跳过它；
  - **其他**（连不上、超时、探测失败，或连迁移状态都读不到）：按临时故障处理，`upgrade_attempts` 加一，`next_upgrade_at = now + 1 分钟 × 2^(次数-1)`，最长 1 小时；
  - 任何一次成功都会写入新的能力快照，次数和下次时间一并清掉。管理端 `upgrade` 不看退避和 dirty，点了立即执行。
  - 设置页按这两类显示：「升级失败，系统会在 X 自动重试」或「升级在第 N 个迁移中途失败，需要管理员修复后再执行升级」。
  - 修复 dirty 库：查日志定位失败的迁移，在目标库上确认这个迁移实际生效到哪一步。PG 的 DDL 在事务里，没生效就 `UPDATE dataplane_schema_migrations SET version = N-1, dirty = false`；已经生效就补完剩下的语句后 `SET version = N, dirty = false`。然后在管理端执行 `upgrade`。
- **为什么**：
  - 启动是新代码第一次运行的时机，在这里把库带到代码期望的版本最自然；后台执行，一个客户库慢或挂不影响服务起来。
  - 每个独立库是单独的库、多半在单独的实例上，迁移主要耗在网络上，适合并发；N 个副本靠主库上的认领**分摊**这些库，总并发约为 N × 单副本并发，每个库只迁一次。
  - 不用 golang-migrate 自带的锁来协调：它是阻塞锁、默认只等 15 秒，副本按相同顺序遍历时会挤在同一个库上排队（多副本不加速），迁移超过 15 秒时等待方还会把一次假的「升级失败」写进能力信息。它仍然保留，兜住 `upgrade` / `enable` 与启动升级撞在同一个库上的情况。
  - 并发有上限而不是一个租户一个协程：几个空间可能共用用户提供的同一个 PG 实例，同时跑 DDL / 建索引会压垮它。
  - 认领用租约列而不是主库上的 session advisory lock：advisory lock 要一直占住一条主库连接，持锁期间读写 store 又要再拿一条；设了 `DB_MAX_OPEN_CONNS` 且同时到期的库不少于上限时，所有在途升级都占着一条、等第二条，副本对主库的访问全部卡死。租约认领完不占连接；迁移跑得比租约还久也不会出错，目标库上 golang-migrate 自己的锁会让第二个迁移者排队。
  - 失败不停用：停用会让这个空间整个不可用；继续按旧 schema 服务，只有依赖新表的功能报错，影响面更小，运维看 `upgrade_error` 处理后再触发 `upgrade`。
  - 重试按失败类型区分，既不一直重试，也不只等下次重启：golang-migrate 在执行迁移前就把库标成 dirty，成功后才清掉，所以迁移 SQL 一旦报错（权限、数据冲突、缺插件）库就是 dirty，之后每次都会被直接拒绝，重试只会反复敲用户的库、刷日志；能靠重试恢复的只有迁移开始之前的故障（连不上、超时、库在维护），这类故障一般几分钟到几小时会自己好，退避重试最多一小时内就能恢复，不用等下次发版。
  - 退避状态放在 `capabilities` JSON 里，不加列；多副本靠同一个租约认领和认领后重读 store，一个到期的库只有一个副本会去重试。
- **代价**：升级失败期间该空间的新功能不可用；临时故障最晚约 1 小时（加上巡检间隔）后重试，dirty 库要人工修复后执行 `upgrade`；启动后有一段时间新旧版本并存（升级完成前），字段变更要按「先加后删」分两个版本做；跳过判断依赖记录的版本，库被从旧备份恢复时要手动 `upgrade`。

#### D23 隔离空间可以绑定外部向量库；"服务端数据库"向量库跟着空间走

- **问题**：知识库可以绑定一个向量库（`vector_store_id`）。隔离空间的知识库绑了外部向量库时向量存哪？绑的是 Postgres 向量库（`use_default_connection`，即"用服务端连着的那个库"）时又存哪？
- **决策**：
  - 不限制隔离空间绑定外部向量库（Elasticsearch、Qdrant 等）：向量按用户的选择存进那个库。
  - Postgres / SQLite 向量库没有自己的地址，用的是"服务端数据库"；对隔离空间来说，服务端数据库就是它自己的 PG，所以检索工厂把这类绑定解析为隔离空间的 Postgres 检索器（3.7）。
- **为什么**：外部向量库是用户显式选择的存储位置，限制它只会减少灵活性，实现上也不增加复杂度；而 Postgres 向量库如果按字面去连主库，隔离空间的向量会写进共享主库，检索时又因为分块在另一个库而返回空——这是一个必须消除的坑。
- **代价**："隔离空间的数据在哪"多了一种答案：绑定外部向量库时，向量在用户指定的外部库里，不在空间自己的 PG 里。

#### D24 `database_query` 只在隔离空间拒绝跨平面 JOIN

- **问题**：Agent 的 `database_query` 工具让模型直接写 SQL。`knowledge_bases` 在控制面，`knowledges` / `chunks` 在知识面；原实现对所有空间都拒绝把它们 JOIN 在一起，工具描述里却还给了一个 JOIN 示例。
- **决策**：先算出查询范围内知识数据所在的平面；只有落在独立库时才拒绝混用两类表，共享空间照常 JOIN。工具描述改成"隔离空间里不能 JOIN"。
- **为什么**：共享空间所有表都在一个库里，JOIN 一直是对的；为少数隔离空间让所有空间退化违反目标 3。
- **代价**：同一条 SQL 在共享空间能跑、在隔离空间会被拒绝，错误信息里说明原因和改法（分开查）。

#### D25 存储模式按空间选，不继承；隔离库由用户提供

- **问题**：原实现把注册时的选择存成账号偏好，之后新建的空间默认继承；新建空间弹窗里也没有选项。
- **决策**：删除账号偏好。注册和新建空间各自显式选择，不填就是共享；建空间弹窗增加「共享 / 隔离」选项。隔离库由空间所有者自己提供，平台不代建。
- **为什么**：存储模式是空间的属性，不是人的属性；继承会让用户在不知情的情况下建出一个"必须先配数据库才能用"的空间。平台代建库涉及容量、计费、备份责任，不在本期范围。
- **代价**：用户每次建隔离空间都要自己准备一个装好扩展的 PG，并让运维把它的地址加进 `SSRF_WHITELIST`。

---

## 5. 已知遗留与风险

1. 直接读 Gin 上下文租户键（而非请求 ctx）的 handler 仍可能拿到调用方租户；已修 `validateWikiKB`，新增 handler 需遵循 D7。
2. `dataPlaneSchemaVersion` 是硬编码，新增数据面迁移要同步修改（忘改会被 `TestDataPlaneSchemaVersionIsLastMigration` 拦下）。
3. `frontend/src/utils/citationMarkdown.ts` 的 UUID 正则不匹配可路由 ID（前端未改）。
4. 绑定失败时不会清理外部 PG 上已创建的对象。
5. 独立库只支持 PostgreSQL，且由用户提供；库地址必须在 `SSRF_WHITELIST` 里。
6. 跨面半提交残留（finalizing 文档、页面已写而回执未标）依赖 housekeeping Sweep A，阈值窗口内用户看到"处理中"。
7. 旧 UUID 不可路由，ID-only 查询对旧 ID 一律回主库；前提是独立库只承载新 ID。
8. 解析公平是副本级份额，不是全局严格公平；自动份额在解析容量 ≤ 1 时返回 1（没有可保留的槽位）。
9. 缓存失效在本副本即时生效且带代数，不会被并发回填撤销；其他副本靠 30s TTL（D19 说明了为何不影响正确性）。
10. D12 的覆盖面靠 review 保证，没有静态检查：通用列更新入口 `UpdateKnowledgeColumn` / `UpdateKnowledgeColumns` 不带 `parse_attempt` 条件，摘要生成与刷新、后处理等异步附属写入经由它们落库时不受栅栏保护；新增数据面写入口必须显式加栅栏。
11. PG 集成测试是可选的，CI 没有 PG 时不执行；静态等价性测试始终执行。
12. 目标 3 的两处有意例外：① 文档进度列表与详情有 router 时不再开 `RepeatableRead` 只读事务，并发写入时状态与总数可能短暂对不上；② D14 的解析限流同样作用于共享空间。
    - 文档进度列表的分页：主库上的共享空间文档仍是改造前那条 SQL（JOIN 知识库、空间、span、队列、死信，状态过滤、COUNT、OFFSET/LIMIT 都在库里做，见 `document_progress_sql.go`），没有 `active` 独立库时只走这一条，代价和改造前相同；独立库的文档在别的库里、无法 JOIN，读出候选后在内存里按同一套规则判断状态（`statusMatches`），再和主库按「创建时间倒序、ID 倒序」合并分页。合并时主库只取前 `offset+size` 行。两套状态判断由 `TestDocumentProgressSQLMatchesGoStatus` 在同一批数据上对拍，改其中一边必须同步改另一边。
13. 数据面 schema 等价性只覆盖列集合（D16），列类型漂移不会被测试拦下；独立库也缺少扩展升级迁移（只 `CREATE EXTENSION IF NOT EXISTS`）。
14. D3 的账本清理目前只有知识库删除一个调用点（`knowledgebase.go` 的 `cleanupTasksForKnowledgeBase`），单文档硬删除不清理账本；知识库删除是"先清控制面账本、再删数据面行、返回前再兜底一次"，与单文档硬删除的顺序相反，中途失败会留下"账本已清、数据行还在"。
15. 升级失败的独立库停在旧 schema，依赖新表的功能在该空间报"表不存在"：临时故障靠退避重试自动恢复，dirty 库要管理员按 D22 修复后重新 `upgrade`。取数据时不检查库的 schema 版本，所以这段时间报的是原始的 SQL 错误，而不是「升级中」。
16. 路由入口仍有 `ForTenant` / `ForRoutedTenant` / `ForKnowledgeBase` / 四个 `For*ID` 多个；收敛为"按租户 / 按 ID / 按 KB"三个，以及把 fencing 写法收成一个原语，是后续可做的简化，本期未做。

---

## 6. 验收

### 6.1 建议执行

```bash
go build ./...
go test ./internal/dataplane/... ./internal/dataplaneid/... \
  ./internal/application/repository/ ./internal/application/access/ \
  ./internal/container/ ./internal/router/ ./internal/middleware/ \
  ./internal/database/ ./internal/application/service/retriever/ \
  ./internal/agent/tools/ ./internal/handler/ -count=1
go test ./internal/dataplane/ ./internal/router/ -race -count=1
```

`internal/application/service` 单独执行。具备 PostgreSQL 环境时，设置 `WEKNORA_DATAPLANE_TEST_PG_URL`（指向一个空库）再跑 `./internal/dataplane/ ./internal/database/`，覆盖独立库的迁移与能力探测；PG 集成测试会拨号测试库，需要把测试库地址段加进 `SSRF_WHITELIST`。

### 6.2 关键测试与它们守护的决策

| 测试文件 | 守护 |
| --- | --- |
| `internal/application/repository/dataplane_cross_plane_atomicity_test.go` | D11：共享空间单事务、补偿只属于独立空间 |
| `internal/application/repository/dataplane_parse_attempt_test.go` | D12：盖章、过期尝试被拒、存量行兼容、`BeginReparse` 与 drain 让位新尝试；D10：分配在栅栏内、`AdoptLegacyParse` 让位；D11：独立空间 ack 失败仍报告推进 |
| `internal/application/repository/dataplane_kb_route_test.go` | D5：按 KB 所属租户路由；D4：旧 UUID 留在主库；D17：wiki 对不可达 KB 表现为不存在 |
| `internal/application/repository/dataplane_wiki_tag_test.go` | D4：独立空间读写共享空间旧文档的标签仍回主库 |
| `internal/dataplane/router_access_test.go` | D6：可达性粗过滤 |
| `internal/logger/logger_test.go` | D6：可达性守卫随 ctx 克隆保留 |
| `internal/container/dataplane_retriever_test.go` | 3.7 / D15：关闭期间独立空间检索仍失败关闭 |
| `internal/dataplane/pool_test.go` | D13：锁外拨号、退役宽限、关闭后拒绝、失效代数压过在途 catalog 读取与拨号 |
| `internal/dataplane/provision_test.go` | 绑定：校验失败不落 store、schema 不达标或 dirty 不写 active、成功写 active、控制面已有知识面行被拒；D20：SSRF、控制面库、重复绑定同一个库都被拒且不迁移；D22：升级失败保留旧能力并记 `upgrade_error`，再次成功后清除；Retire；`dataPlaneSchemaVersion` 与迁移组一致 |
| `internal/dataplane/upgrade_test.go` | D22：`UpgradeAll` 只迁落后 / 失败过的库，已是最新、已停用、被别的副本认领的不迁，认领都会释放，第二次运行不再认领；临时失败按 1、2 分钟退避、未到期不重试、成功后清零；dirty 失败不再自动重试、管理端 `upgrade` 仍立即执行；读不到迁移状态按临时故障；巡检循环会接住启动后才落后的库并在取消后退出；并发和间隔配置项；（opt-in，真实 PG）把库标 dirty 后真实迁移被拒、归为需要人工处理；（opt-in，真实 PG）主库认领每个租户只有一个持有者、释放后可再认领，两个副本同时 `UpgradeAll` 时 40 个库每个只迁一次 |
| `internal/application/service/document_progress_test.go` | D17：打不开的平面被跳过并在 `unavailable_tenants` 里列出 |
| `internal/application/service/retriever/factory_dataplane_test.go` | 3.7 / D23：Postgres 向量库跟着隔离空间走，外部向量库保持不变 |
| `internal/agent/tools/database_query_plane_test.go` | D24：共享空间可 JOIN，隔离空间拒绝混用两个平面的表 |
| `internal/router/data_plane_tenant_test.go` | 空间级 `GET/PUT /tenants/:id/data-plane`：权限与空间匹配、配置守卫、API key 策略（D21 的 AND 语义） |
| `internal/router/data_plane_admin_test.go` | 管理端状态、SystemAdmin 限制、action 校验、统一的哨兵错误映射 |
| `internal/middleware/api_key_gate_test.go` | D21：平台能力是附加的 AND 要求，full-access 也不能绕过 |
| `internal/application/service/user_provisioning_test.go` | 注册时 `knowledge_data_plane_mode` 生效与非法值拒绝 |
| `internal/handler/auth_register_invite_only_test.go`、`internal/handler/tenant_self_service_policy_test.go` | 注册/自助与管理创建空间时的模式请求；D25：不填即共享、不继承 |
| `internal/router/parse_fairness_test.go` | D14：限并发、不耗重试、强制放行、延后递增 |
| `internal/application/service/knowledge_housekeeping_plane_skip_test.go` | D17：只枚举 `active` 的 store，单平面失败跳过 |
| `internal/application/service/knowledgebase_task_cancel_test.go`、`internal/handler/rbac_lookups_test.go` | D7：取 KB 所属租户 |
| `internal/database/dataplane_migration_test.go`、`dataplane_schema_parity_test.go` | D16：迁移组完整、schema 等价性 |
