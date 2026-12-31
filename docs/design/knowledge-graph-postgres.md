# 知识图谱存到 PostgreSQL（去掉 Neo4j）

| 项目 | 内容 |
|---|---|
| 状态 | 已实现（2026-12-30） |
| 适用范围 | 知识图谱的写入（实体抽取）、检索（对话实体检索、`query_knowledge_graph` 工具、公开 graph-search 接口）、删除 |
| 读法 | 第 1–2 节讲为什么做、做到哪；第 3 节是方案；第 4 节逐条写决策（问题 → 选择 → 为什么 → 代价）；第 5–6 节是代码地图、验证和已知限制 |
| 相关文档 | 空间隔离存储：`tenant-knowledge-data-plane.md` |

> **一句话**：图谱的实体和关系存进空间的知识数据库（共享空间是主库，隔离空间是它自己的 PG），用两张普通表实现原来 Neo4j 提供的一跳检索；不再需要单独部署图数据库。

---

## 1. 背景

原来图谱存在 Neo4j（依赖 APOC 插件），带来三个问题：

1. **隔离空间的图谱落不到它自己的库里**。空间隔离存储要求一个空间的知识数据（文档、分块、向量、图谱）只在它自己的 PG；Neo4j 是全平台共用的一个实例。
2. **多一个有状态组件**。部署、备份、升级、Helm 都要单独维护一套 Neo4j 和它的持久卷。
3. **用到的能力很少**。业务只做「按名字找实体 → 展开一跳关系」，没有多跳遍历、路径算法这类真正需要图数据库的查询。

## 2. 目标与非目标

**目标**

1. 图谱数据跟着空间的知识数据库走：共享空间在主库，隔离空间在它自己的 PG，读写都经过数据面路由，路由失败不回落主库。
2. 对外行为与 Neo4j 版一致：实体身份、大小写敏感的子串匹配、种子排序、一跳展开、截断上限和截断原因。
3. 去掉 Neo4j 依赖（代码、`go.mod`/`go.sum`、compose、Helm、文档）。
4. 一个开关控制：`GRAPH_BACKEND=postgres` 打开，其他值关闭。

**非目标**

- 不迁移 Neo4j 里的老数据：这是新上线的功能，环境里没有需要保留的图谱。
- 不做多跳遍历、最短路径、图算法。
- Lite（SQLite）不支持图谱。

## 3. 方案

### 3.1 表结构

两张表，在 `migrations/versioned/000151_pg_graph`（主库）和 `migrations/dataplane/000005_pg_graph`（隔离空间的库）中定义，列完全相同，由 `dataplane_schema_parity_test.go` 保证：

```
graph_nodes
  id                 TEXT PRIMARY KEY   -- sha256(tenant, knowledge base, knowledge, name)
  tenant_id, knowledge_base_id, knowledge_id, name
  attributes JSONB   -- 字符串数组
  chunks     JSONB   -- 字符串数组（出处分块 ID）
  created_at, updated_at
  索引：gin(name gin_trgm_ops)；(knowledge_base_id, knowledge_id)

graph_edges
  id                 TEXT PRIMARY KEY   -- sha256(tenant, knowledge base, knowledge, source, target, type)
  tenant_id, knowledge_base_id, knowledge_id, source_node_id, target_node_id, rel_type
  created_at
  索引：(source_node_id)；(target_node_id)；(knowledge_base_id, knowledge_id)
```

实体的作用域是「一篇文档」：同名实体在不同文档里是不同的行。

### 3.2 写入

每个分块抽取完成后调用一次 `AddGraph`，在一个事务里发两条语句：

1. 节点：`INSERT ... SELECT ... FROM jsonb_to_recordset($batch) ORDER BY id ON CONFLICT (id) DO UPDATE SET attributes = 并集, chunks = 并集`；
2. 边：同样的批量写法，`ON CONFLICT (id) DO NOTHING`。

关系里引用了但没有作为节点抽取出来的实体会被隐式补建（与原 `apoc.merge.node` 一致）。

### 3.3 检索

`search` 由三条 SQL 组成，`SearchNode`（对话、工具）和 `SearchGraph`（公开接口）共用：

1. **找种子**：`name LIKE '%词%'`（pg_trgm GIN 索引做候选过滤）再用 `strpos(name, 词) > 0` 复核大小写敏感；排序为「名字完全相等优先 → 名字短的优先 → 名字 → 文档 → id」；多取一行用来判断是否截断。`SearchNode` 只要有关系的实体做种子（与原 Cypher 一致），公开接口保留没有关系的实体。
2. **展开一跳**：按种子顺序取关联的边，一条边只算在最早的那个种子名下；多取一行判断截断。
3. **取节点**：种子在前，边的端点按出现顺序在后。

截断时公开接口返回 `candidate_seeds` / `candidate_relations`，`SearchNode` 打 WARN 日志。

### 3.4 删除

`DelGraph` 接收一组命名空间（知识库，或知识库 + 文档），按数据面分组，每个库一个事务，先删节点、再删边。删除知识库时传一个不带文档的命名空间，一条语句删完整个知识库的图谱。

### 3.5 开关

| 条件 | 写入 / 检索 | 删除 |
|---|---|---|
| `GRAPH_BACKEND=postgres` 且数据库是 PostgreSQL | 执行 | 执行 |
| `GRAPH_BACKEND` 未设置或为其他值 | 不执行；公开接口返回「后端未配置」 | **照常执行** |
| `DB_DRIVER=sqlite`（Lite） | 不执行；若配置了 `GRAPH_BACKEND=postgres`，启动时打 WARN | 不执行（没有图谱表） |

前端是否展示图谱设置看系统接口返回的「图谱已启用」，Lite 下始终为否。

## 4. 关键决策

### 4.1 用两张关系表，而不是继续用图数据库

- **问题**：图谱要跟着空间的知识数据库走，Neo4j 怎么办？
- **选择**：去掉 Neo4j，图谱存进知识数据库的两张表。
- **为什么**：业务只用一跳检索，SQL 足够表达；表放在知识数据库里，隔离空间的图谱自然落在它自己的 PG，删除文档、删除知识库也和其他知识数据在同一个库里完成；少一个有状态组件。另一条路是「每个隔离空间配一个 Neo4j」，运维成本和连接管理都不可接受。
- **代价**：以后若需要多跳遍历或图算法，要另行设计（递归 CTE 或引入专门组件）。

### 4.2 主键就是作用域的哈希，不另建唯一约束

- **问题**：实体身份是（空间、知识库、文档、名字），关系身份是（空间、知识库、文档、起点、终点、类型）。用自增主键 + 唯一约束，还是直接用哈希做主键？
- **选择**：`id = sha256(作用域)`，主键是唯一的身份约束。
- **为什么**：公开 graph-search 接口要返回稳定的 ID，重新抽取图谱后 ID 不能变，哈希天然满足；`ON CONFLICT (id)` 一个索引就能完成去重。原来「主键 + 作用域唯一约束 + 作用域前缀索引」是同一身份建了两个唯一索引，外加一个冗余的前缀索引。
- **代价**：ID 是 64 位十六进制字符串，比整数主键占空间。

### 4.3 数组用 jsonb，在 `ON CONFLICT` 里做并集

- **问题**：同一个实体会从同一篇文档的多个分块里被抽到，`chunks` 和 `attributes` 要累加去重。原实现在 Go 里先读出整篇文档的全部节点，合并后整行覆盖写回。
- **选择**：两列改为 `jsonb`；合并在 `ON CONFLICT DO UPDATE` 里完成（保留已有顺序，追加新出现的值）。
- **为什么**：
  - 原做法每个分块都读整篇文档的全部节点，大文档是 O(分块数 × 节点数)；
  - 读在事务外、写是覆盖，正确性完全依赖调用方按文档串行的锁，不走那把锁的调用会丢分块 ID；
  - 在数据库里合并后，并发写同一实体是可交换的，不需要预读，也不依赖外部锁（集成测试用 16 路并发写同一实体验证）。
  - 选 `jsonb` 而不是 `text[]`：配合 `jsonb_to_recordset` 一个参数就能传整批数据，不依赖驱动的数组编码。
- **代价**：并集表达式比整行覆盖难读，集中在 `jsonbUnion` 一个函数里。

### 4.4 一批两条语句，按 ID 顺序写

- **问题**：原实现逐行 `Exec`，一个分块几十个实体就是几十次往返；写入先节点后边、删除先边后节点，两个方向的锁顺序相反，并发时可能死锁。
- **选择**：节点、边各一条批量语句，`ORDER BY id` 插入；写入和删除都是先节点、后边。
- **为什么**：往返次数固定为 2；所有写者按同一顺序加行锁，删除也按同一表顺序。
- **代价**：无。

### 4.5 删除不受开关控制

- **问题**：关闭 `GRAPH_BACKEND` 后，原实现的删除也变成空操作。
- **选择**：只要图谱表存在（PostgreSQL），删除就执行；写入和检索才看开关。
- **为什么**：数据一直留在库里；关闭期间删除的文档或知识库会留下孤儿实体，重新打开后会搜出已删除文档的内容。
- **代价**：关闭图谱时删除文档多两条 `DELETE`，命中索引，成本可忽略。

### 4.6 SQLite 强制关闭

- **问题**：Lite 没有图谱表，SQL 也用到了 `strpos`、`jsonb_*` 这些 PostgreSQL 专有函数。原实现在 Lite 下配了 `GRAPH_BACKEND=postgres` 时，前端会开放图谱设置，写入直接报错。
- **选择**：`DB_DRIVER=sqlite` 时 `GraphEnabled()` 恒为否，启动时对显式配置打 WARN；仓储按数据库方言判断表是否存在，删除在 SQLite 上也是空操作。
- **为什么**：给 Lite 维护一套图谱 SQL 和迁移不值得；关掉并说清楚比运行时报错好。
- **代价**：Lite 用户没有图谱。

### 4.7 读写都经数据面路由，失败不回落

- **选择**：每个方法都用 `ForKnowledgeBase` 找到知识库所属空间的库；路由失败直接返回错误。
- **为什么**：回落主库会把隔离空间的图谱写进主库，或从主库读到不属于它的数据，比报错危险。
- **代价**：隔离空间的库不可用时，它的图谱功能不可用。

### 4.8 迁移文件就地修改

- **选择**：直接修改 `000151` / `dataplane 000005`，不追加新迁移。
- **为什么**：功能还没上生产，没有需要兼容的已部署库；追加迁移只会留下一段「建了又改」的历史。
- **代价**：本地开发库若已跑过旧版本，需要手工 `DROP TABLE graph_edges, graph_nodes` 并把迁移版本回退一位后重跑。

## 5. 代码地图

| 关注点 | 位置 |
|---|---|
| 仓储（写入、删除、检索） | `internal/application/repository/retriever/postgresgraph/repository.go` |
| 开关 | `internal/types/graph_backend.go`（`GraphBackend`、`GraphEnabled`、`GraphBackendRequested`） |
| 容器注入与 Lite 告警 | `internal/container/container.go` 的 `initRetrieveGraphRepository` |
| 写入调用点 | `internal/application/service/extract.go` |
| 检索调用点 | `internal/application/service/chat_pipeline/search_entity.go`、`internal/agent/tools/query_knowledge_graph.go`、`internal/application/service/graph_search.go` |
| 删除调用点 | `knowledge_delete.go`、`knowledgebase.go`（按知识库）、`knowledge_publication.go`、`knowledge_clone_move.go` |
| 迁移 | `migrations/versioned/000151_pg_graph.*.sql`、`migrations/dataplane/000005_pg_graph.*.sql` |

**测试**（PG 集成测试需要 `WEKNORA_GRAPH_TEST_PG_URL` 和 `WEKNORA_GRAPH_TEST_DEDICATED_PG_URL`，分别指向已建好图谱表的两个库）

| 测试 | 验证什么 |
|---|---|
| `TestGraphRepositoryAcrossDataPlanes` | 共享/隔离两个库互不可见；分块并集；关闭开关后写入和检索不执行、删除照常执行 |
| `TestAddGraphConcurrentChunkUnion` | 16 路并发写同一实体，分块 ID 一个不丢 |
| `TestDelGraphGroupsNamespacesByPlane` | 删除按库分组，不跨库开事务，不误删其他知识库 |
| `TestGraphSearchParity` | 与 Neo4j 版一致的检索语义（完全匹配优先、最早种子展开、文档范围隔离） |
| `TestGraphSearchTruncationReasons` | 截断上限与截断原因 |
| `TestGraphSearchEscapesLikePattern` | 名字里的 `\`、`%`、`_` 按字面匹配 |
| `internal/types` 的 `TestGraphBackendIsOffOnSQLite` | Lite 强制关闭 |
| `internal/database` 的 schema 等价性测试 | 两条迁移链的图谱表列一致 |

## 6. 已知限制

- 只有一跳检索；子串匹配依赖 pg_trgm，查询词少于 3 个字符时 GIN 索引帮不上忙，退化为按知识库范围扫描。
- 图谱写入与分块、向量不在同一个事务里：抽取是分块入库之后的异步任务，失败由任务重试。
- 隔离空间的库如果升级失败停在旧版本（没有图谱表），图谱功能会报「表不存在」，直到管理员处理并重新升级（见 `tenant-knowledge-data-plane.md` 的升级部分）。
