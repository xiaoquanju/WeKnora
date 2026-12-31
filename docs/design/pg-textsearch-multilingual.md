# 让 `postgres` 检索跑在腾讯云 PG 上：pg_textsearch 方言与多语言配置

| 项目 | 内容 |
|---|---|
| 状态 | 已实现（2026-12-30 修订） |
| 适用范围 | `postgres` 检索驱动；主库，以及隔离空间的独立数据库；腾讯云 TencentDB for PostgreSQL（PG17/18，`pg_textsearch` 1.5.1） |
| 读法 | 第 1–2 节讲为什么做、做到哪；第 3 节是决定方案的硬事实；第 4 节逐条写决策（问题 → 选择 → 为什么 → 代价）；第 5–8 节是代码地图、验证依据、运维要点和已知限制 |
| 相关文档 | DBA 操作：`website-docs/06-development/07-pg-textsearch-setup.md`；排障：`website-docs/01-getting-started/05-troubleshooting.md`；隔离空间：`tenant-knowledge-data-plane.md` |

> **一句话**：数据库装的是哪种 BM25 扩展，应用就用哪种 SQL 方言；分词语言完全交给数据库配置，Go 代码只认一个固定的索引名。

---

## 1. 背景

WeKnora 默认跑在 ParadeDB 镜像上，关键词检索依赖它的 `pg_search` 扩展（`|||` 操作符、`paradedb.score()`）。

腾讯云托管 PG 没有 `pg_search`，提供的是 `pg_textsearch` 1.5.1、`pg_jieba`、`unaccent`、`vector`。直接把 WeKnora 指过去：

1. 主库迁移在 `000002_embeddings` 报 `extension "pg_search" is not available`，应用起不来；
2. 隔离空间的数据库在 `dataplane/000002_retriever` 同样失败；
3. 即使建出了表，关键词检索的 SQL 全是 `pg_search` 专有语法，跑不了。

业务还要求中文分词开箱可用，并希望以后支持越南语、印尼语等语言时不改代码、不发版。

## 2. 目标与非目标

**目标**

1. `postgres` 检索驱动按数据库实际能力自动选择 `pg_search` 或 `pg_textsearch` 的 SQL。
2. ParadeDB 部署零行为变化：生成的 SQL 一个字节都不改。
3. 云上默认中文分词（`pg_jieba`）。
4. 调整分词语言只需要 DBA 改数据库配置并重建索引，不改 Go 代码。

**非目标**

- 不追求与 `pg_search` 分数相等。
- 不做存量 ParadeDB 库到 `pg_textsearch` 的原地切换（运维动作，见 setup 文档）。
- 不做按知识库或按语言拆分的多索引。
- 不支持泰语、高棉语、老挝语、缅甸语等无词间空格语言的高质量召回（云上没有 ICU 词边界分词器）。
- 不改默认 compose 镜像，也不改 `RETRIEVE_DRIVER` 默认值。
- 不做扩展版本判断：目标环境就是 1.5.1，代码里不读、不比较扩展版本。

## 3. 两种扩展的差别（决定方案的硬事实）

| 维度 | `pg_search`（ParadeDB 0.25.11） | `pg_textsearch` 1.5.1 |
|---|---|---|
| 建索引 | `USING bm25 (多列) WITH (key_field, text_fields: chinese_lindera)` | `USING bm25 (content) WITH (text_config='...')`；`text_config` 必填，单列 |
| 匹配 | `WHERE content \|\|\| ?` | 没有匹配操作符；`ORDER BY content <@> to_bm25query($1, '<索引名>')` 走有序索引扫描，多词是 OR |
| 取分 | `paradedb.score(id)`，正数，越大越相关 | `<@>` 返回负数，越小越相关 |
| 排序 | `ORDER BY score DESC` | 必须对 `<@>` 原始表达式升序，否则用不上索引 |
| 其他过滤条件 | 可在索引内处理 | 索引扫描之后过滤；扫描会持续产出候选直到 `LIMIT` 被过滤后的行填满 |
| 分词语言 | 写死在索引 DDL 的 tokenizer 里 | 由 PG 的 Text Search Configuration 决定，可以 `ALTER` |

其他约束：

- `to_bm25query` 必须显式写出索引名。
- `search_path` 必须包含 `public`，否则 `to_bm25query` 和 `<@>` 都解析不到。
- 改了分词配置，已有索引不会自动重新分词，必须 `REINDEX`。
- 索引按配置的 OID 绑定：`DROP` 后重建同名配置会让索引失效（报 `cache lookup failed for text search configuration`）。

## 4. 关键决策

### 4.1 在现有 `postgres` 驱动里加一层方言

- **问题**：两种扩展的 SQL 形状完全不同，差异在哪一层吸收？
- **选择**：`postgres` 包内的 `keywordDialect` 接口（`dialect.go`），两个实现：`pgSearchDialect` 逐字保留原 ParadeDB SQL；`pgTextSearchDialect` 生成 `pg_textsearch` SQL。`KeywordsRetrieve` 只拼公共条件（知识库、标签、启用状态、分块存活），SELECT、匹配条件、排序、结果截断交给方言。
- **为什么不选别的**：
  - 新写一个检索驱动：要新增引擎类型、改容器注册、健康检查，重写 11 个仓储方法，`embeddings` 表和数据面迁移也复用不了。
  - 在数据库里伪造 `pg_search` 的操作符和函数：扩展本身伪造不了，索引参数不兼容，伪造的打分函数只能逐行算分、全表扫描。
- **代价**：多一层抽象；`pgSearchDialect` 必须与原 SQL 逐字一致，`keyword_score_test.go` 有断言。

### 4.2 一次目录查询决定方言

- **问题**：怎么知道当前库该用哪种方言？加配置项，还是自动判断？
- **选择**：第一次关键词检索时执行一条目录查询（`keywordDialectSQL`），结果按仓储实例缓存：
  1. 存在 `paradedb.score(anyelement)` 或 `pgsearch.score(anyelement)` → ParadeDB 方言（按函数判断，而不是按扩展名，因为部分 PolarDB 的 pg_search 只暴露 `pgsearch.score`）；
  2. 否则存在 `to_bm25query(text,text)` 且存在 `embeddings_search_idx` → `pg_textsearch` 方言；
  3. 有 `to_bm25query` 但没有索引 → 明确报「BM25 索引缺失」；
  4. 都没有 → 明确报「需要 pg_search 或 pg_textsearch」。
- **为什么**：
  - 不加配置项，ParadeDB 部署和 CI 不受影响，也不会出现配置与库里实际扩展不一致。
  - 检查函数签名和索引，而不只看 `pg_extension`：扩展装了一半或索引没建出来时，每次查询都会在运行时失败；在探测阶段就给出原因更好排查。
  - 迁移先看库里是否已装 `pg_textsearch`（DBA 的明确选择），装了就不再创建 `pg_search`；否则服务器上有 `pg_search` 包才创建它。两个扩展都注册名为 `bm25` 的 access method，同一个库里不能共存。
  - 一条查询拿到全部判断依据，比原来的多次往返简单。
- **代价**：探测失败（上下文取消、临时网络问题）不写缓存，下次重试；成功结果按实例缓存，主库和每个隔离空间的库各自探测，互不影响。

### 4.3 启动时探测一次主库

- **问题**：主库缺少 BM25 索引时（例如先启动了应用、后建的分词配置），迁移只打 WARNING，问题要等到第一次关键词检索才暴露。
- **选择**：容器注册 `postgres` 检索引擎后调用 `CheckKeywordSupport` 跑一次 4.2 的探测；失败打 ERROR 日志，写明关键词和混合检索在修好之前都会失败。不阻止启动。
- **为什么**：BM25 对主库是可选能力（向量检索仍可用），不应该让整个应用起不来；但必须在启动日志里一眼能看到。
- **代价**：只是日志，需要运维关注启动 ERROR。

### 4.4 SQL 形状：两次 `<@>`、SELECT 里取负、不加零分过滤

`pg_textsearch` 方言实际生成的 SQL：

```sql
SELECT -(content <@> to_bm25query($1, 'embeddings_search_idx')) AS score, id, content, ...
FROM embeddings
WHERE EXISTS (SELECT 1 FROM chunks live WHERE live.id = embeddings.chunk_id AND live.deleted_at IS NULL)
  AND knowledge_base_id IN (...) AND tag_id IN (...) AND (is_enabled IS NULL OR is_enabled = true)
ORDER BY content <@> to_bm25query($1, 'embeddings_search_idx')   -- 升序，不取负
LIMIT $topK
```

1. **SELECT 里取负**：上层统一假定关键词分数越大越相关（`normalizer.go` 透传关键词分数，融合时 `rescaleUnboundedScores` 把 `<= 0` 置 0）。不取负会让分数塌成 0 或排序颠倒。
2. **ORDER BY 用未取负的原始表达式、升序**：只有这样规划器才走 `Index Scan ... Order By`。写成 `ORDER BY score DESC` 或 `-(...)` 都会退化成全量打分再排序。
3. **零分行在 Go 里丢弃，不在 SQL 里过滤**：加 `WHERE (content <@> ...) < 0` 会引入第三次 `<@>`，计划退化为外层 `Sort`，实测约慢 20 倍。有序索引扫描本身不返回零分行；只有规划器先走 btree 过滤再逐行打分时零分行才出现，且一定排在命中行之后，所以 `keepMatches` 遇到第一个 `<= 0` 就截断。

- **代价**：计划退化时零分行会占用 `LIMIT` 名额，返回的命中可能少于 TopK。靠集成测试对实际发出的 SQL 做 `EXPLAIN` 断言（必须是有序索引扫描、没有外层 `Sort`）兜住。

### 4.5 语言交给数据库：固定索引名 + 固定配置名

| 契约 | 内容 | 含义 |
|---|---|---|
| C1：Go 只认索引名 | 运行时代码里唯一的方言常量是 `embeddings_search_idx` | Go 里没有分词配置名、语言名或语言判断 |
| C2：配置名冻结 | 分词配置固定叫 `public.weknora_bm25` | 迁移建索引时写死；调语言只 `ALTER MAPPING` + `REINDEX`，绝不 `DROP`，也不改名 |
| C3：探测方言，不探测语言 | 应用只看函数和索引是否存在 | 具体怎么分词对应用透明 |

云上初始化时 `public.weknora_bm25` 从 `public.jiebacfg` 复制，默认中文分词；要支持越南语等，给拉丁词元加 `unaccent` 再 `REINDEX`。

- **为什么只用一个配置、一个索引**：按语言建多个索引，Go 就得知道有哪些索引、分别查询再合并，还要给 `embeddings` 加语言列、改写入路径，直接违背「改语言不改代码」。
- **为什么不用 `@@`**：查询只走 `<@>` + 显式 `to_bm25query`，查询侧分词自动跟随索引的 `text_config`，不需要库级默认配置；`@@` 也会退化成逐行打分。
- **代价**：所有知识库共用一套分词规则和 IDF；语言切换是全局切换，切换前后分数不可比。

### 4.6 能力字段

- **问题**：隔离空间的能力探测原来只有 `has_pg_search`，前端据此判断是否支持全文检索。
- **选择**：能力字段改为 `bm25_dialect`（`pg_search` / `pg_textsearch` / 空）和 `has_bm25_index`；`retriever_ready = has_vector && bm25_dialect != "" && has_bm25_index && schema_version >= 当前数据面版本 && !schema_dirty`。前端改读 `bm25_dialect`。`has_pg_search`、`has_text_search`、`bm25_dialect_version` 已删除。
- **为什么**：这几个功能都还没上生产，没有兼容负担；字段名和语义一致，比沿用一个语义已变的旧字段清楚。扩展装了但索引没建，关键词检索一样会失败，所以 ready 要求索引存在。
- **代价**：无。

### 4.7 就地修改已有迁移

- **问题**：迁移里写死了 `CREATE EXTENSION pg_search`。
- **选择**：直接修改 `versioned/000002`、`000008`、`000011` 和 `dataplane/000002`，扩展和索引 DDL 按方言分支（`DO $$ ... IF ... $$`）。

| 迁移 | `pg_search` 可用 | 装了 `pg_textsearch` | 都没有 |
|---|---|---|---|
| 创建扩展（两处 `000002`） | `CREATE EXTENSION pg_search` | 跳过（NOTICE） | 跳过（WARNING） |
| 建 BM25 索引（两处 `000002`） | 原 ParadeDB DDL，逐字不变 | `USING bm25 (content) WITH (text_config='public.weknora_bm25')`；配置不存在则 WARNING 跳过 | WARNING 跳过 |
| `ALTER EXTENSION pg_search UPDATE`（`000008`、`000011`） | 照常执行 | 跳过 | 跳过 |

- **为什么**：golang-migrate 按版本顺序执行，全新库在 `000002` 就失败，追加新版本跑不到；`CREATE EXTENSION IF NOT EXISTS` 救不了服务器上根本没有该扩展的情况；golang-migrate 不校验 checksum，已跑过这些迁移的库不受影响。数据面迁移里的方言 DDL 用 `EXECUTE` 包裹，避免在另一种方言的库上解析失败。
- **为什么主库缺配置时只警告**：BM25 对主库是可选能力，不该让整个应用起不来；缺失由 4.3 的启动 ERROR 暴露。
- **代价**：违反「已应用的迁移不改」的直觉；可接受是因为工具不校验 checksum，且 ParadeDB 分支 DDL 逐字不变（`scripts/test_paradedb_upgrade.py` 继续通过）。

### 4.8 隔离空间绑定数据库前先校验 BM25 前置条件

- **问题**：迁移缺配置时只警告并跳过建索引；隔离空间的库一旦这样建出来，关键词检索就一直不可用。
- **选择**：绑定数据库时（`validateTarget` → `BM25Prerequisites`），在任何迁移执行之前检查：

| 目标库状态 | 结果 |
|---|---|
| 已有 `embeddings_search_idx`，或 `pg_search` 可用 | 通过 |
| 装了 `pg_textsearch` 且有 `public.weknora_bm25` | 通过 |
| 装了 `pg_textsearch` 但缺 `public.weknora_bm25` | 拒绝，提示先建配置 |
| 两种扩展都没有 | 拒绝，提示安装并预加载扩展 |

- **代价**：详细原因只写日志，接口返回通用的参数校验错误。

### 4.9 不在 Go 侧做 schema 限定

- **选择**：不写 `public.to_bm25query(...)` / `OPERATOR(public.<@>)`，作为部署约束要求 `search_path` 含 `public`（默认即满足）。
- **为什么**：操作符的 schema 限定让 SQL 难读；缺 `public` 时两者都会明确报错，好排查，已写进排障文档。

### 4.10 不做应用层分词

- **选择**：分词完全交给数据库，不在 Go 里预分词，不加 `search_text` / `lang` 列。
- **为什么**：要支持无空格语言只能应用侧预分词并回填全部存量数据，改动面过大。
- **代价**：放弃泰语、高棉语、老挝语、缅甸语的高质量召回。

### 被否决的方案

| 方案 | 否决原因 |
|---|---|
| 新写一个检索驱动 | 改动面大，且无法复用 `embeddings` 表和数据面迁移 |
| 在数据库里伪造 `pg_search` | 扩展无法伪造；伪造的打分函数只能全表扫描 |
| 配置项指定方言 | 增加误配；自动探测足够可靠 |
| 追加新迁移版本修复 | 全新库在 `000002` 就失败 |
| SQL 里加零分过滤 | 第三次 `<@>` 让计划退化，约慢 20 倍 |
| 按语言建多个索引 | Go 必须感知索引和语言 |
| `DROP` 后重建分词配置 | 索引按 OID 绑定，会失效 |
| 按扩展版本告警或拒绝 | 目标环境固定为 1.5.1，版本逻辑只增加复杂度 |
| 应用侧预分词 | 需要新增列并回填存量数据 |

## 5. 代码地图

| 关注点 | 位置 |
|---|---|
| 方言接口、两种实现、方言探测、启动探测 | `internal/application/repository/retriever/postgres/dialect.go` |
| 关键词检索主流程、零分行截断 | `internal/application/repository/retriever/postgres/repository.go` 的 `KeywordsRetrieve` |
| 启动探测调用点 | `internal/container/container.go` 的 `initRetrieveEngineRegistry` |
| 隔离空间库的能力探测、BM25 前置校验 | `internal/dataplane/config.go`（`Probe`、`Capabilities`、`BM25Prerequisites`） |
| 能力字段 | `internal/types/tenant_datastore.go` 的 `DataPlaneCapabilities` |
| 条件化迁移 | `migrations/versioned/000002_embeddings.up.sql`、`000008`、`000011`；`migrations/dataplane/000002_retriever.up.sql` |

**测试**

| 测试 | 验证什么 |
|---|---|
| `dialect_test.go` | `pg_textsearch` SQL 形状、零分行截断、探测缓存与重试、两种方言同时存在时 ParadeDB 优先 |
| `keyword_score_test.go` | ParadeDB 分支 SQL 不变；探测失败（无方言、数据库错误、缺索引）不污染缓存 |
| `keyword_score_integration_test.go` | 真实库上按函数签名识别 `paradedb.score` / `pgsearch.score` |
| `keyword_retrieval_pgtextsearch_integration_test.go` | 真实索引上的结果；对 `KeywordsRetrieve` 实际发出的 SQL 做 `EXPLAIN`；15 万行、索引合并后，在小比例知识库 + 标签过滤下 TopK=1/5/20 都能填满且分数降序 |
| `internal/dataplane/provision_test.go` | 隔离空间库的能力字段与 BM25 前置校验判定表 |
| `scripts/test_pg_textsearch_recall.py` | 在一次性库上人工复核召回与执行计划；中文查询要求中文行排第一（检验分词配置真的能切中文） |

带 `pg_textsearch` 的集成测试是 opt-in 的：设置 `WEKNORA_RETRIEVER_TEST_PGTEXTSEARCH_DSN` / `WEKNORA_DATAPLANE_TEST_PGTEXTSEARCH_URL` 指向预加载了扩展的 PG17 才运行。

## 6. 验证依据

| 结论 | 数据 | 支撑的决策 |
|---|---|---|
| 1.5.1 在过滤条件很选择性时召回正确 | 15 万行，目标知识库 5 万行中只有 200 行命中、且排在所有其他知识库命中之后；TopK=1/5/20 全部填满，结果集与精确打分一致，分数为正且降序（单次约 0.2 s） | 目标环境可用，不需要任何兜底 |
| 更早的 1.3.x 不满足 | 同一数据下返回 0 行（上游后续版本已修复）；上面的集成测试在 1.3.1 上失败 | 支持范围是 1.5.1 及以后 |
| 多词查询是 OR，排序与 ParadeDB 一致 | `alpha beta` 查询与 ParadeDB 的 Top100 交集 100/100，分数不相等（2026-12-25 在 1.3.1 上测得，SQL 形状相同） | Go 侧不拆词、不用 `@@`（4.5） |
| 两次 `<@>` 才走有序扫描 | 两次 `<@>`：`Index Scan ... Order By`，约 8 ms；三次 `<@>`：外层 `Sort`，约 169 ms（同上）；1.5.1 上集成测试对实际 SQL 的 `EXPLAIN` 断言通过 | SQL 形状（4.4） |
| 零分行只在退化计划出现，且排在最后 | 强制顺序扫描时 700 行中 109 行零分，全部排在命中之后；1.5.1 上对应集成测试通过 | Go 侧截断（4.4） |
| 改语言不改代码 | `ALTER MAPPING ... WITH unaccent, pg_catalog.simple` 后 `Café → Cafe`、`Nguyễn → Nguyen` | 配置名冻结（4.5） |
| 改分词后可在线重建索引 | `REINDEX INDEX CONCURRENTLY` 在 1.5.1 通过 | 语言调整流程（第 7 节） |
| `search_path` 必须含 `public` | 去掉后 `to_bm25query` 和 `<@>` 解析失败 | 部署约束（4.9） |

## 7. 运维要点（详见 setup 文档）

**初始化顺序不能颠倒**

1. 控制台 `shared_preload_libraries` 勾选 `pg_textsearch`、`pg_jieba`，重启实例；
2. `CREATE EXTENSION` 装 `pg_textsearch`、`pg_jieba`、`unaccent`；
3. `CREATE TEXT SEARCH CONFIGURATION public.weknora_bm25 (COPY = public.jiebacfg);`
4. 最后才启动 WeKnora（或给隔离空间绑定数据库），由迁移建索引。

先启动应用的话，主库迁移会跳过 BM25 索引，启动日志出现 ERROR；隔离空间绑定会被前置校验拒绝。

**调整语言**：只 `ALTER TEXT SEARCH CONFIGURATION public.weknora_bm25 ALTER MAPPING ...`，再 `REINDEX INDEX CONCURRENTLY embeddings_search_idx`。绝不 `DROP`，不改配置名。向量索引不受影响，不用重传文档。

## 8. 已知限制

- **零分行占位**：执行计划退化且命中很少时，返回结果少于 TopK，混合检索的 RRF 排名也可能受影响。
- **主库缺配置只告警**：迁移跳过索引，靠启动 ERROR 和关键词检索报错发现。
- **全局分词**：所有知识库共用一套分词规则与 IDF，语言切换影响全部数据。
- **无空格语言**：泰语、高棉语、老挝语、缅甸语召回质量无法保证。
- **上线前仍需在云上确认**：`pg_jieba` 的实际 token type 名（`ALTER MAPPING FOR ...` 要用）、账号权限、SSL 策略、`search_path`；生产数据量下的 `EXPLAIN` 与压测。
