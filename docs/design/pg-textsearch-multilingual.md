# 让 `postgres` 检索跑在腾讯云 PG 上：pg_textsearch 方言适配与多语言配置

| 项目 | 内容 |
|---|---|
| 状态 | 已落地（2026-12-25 设计并实测收敛，2026-12-28 在本机实例验证） |
| 适用范围 | `postgres` retriever；主库与「空间隔离存储」独立数据面；腾讯云 TencentDB for PostgreSQL（PG17/18） |
| 本文回答 | 为什么这样做、考虑过哪些方案、每个决策付出了什么代价 |
| 相关文档 | DBA 操作：`website-docs/06-development/07-pg-textsearch-setup.md`；排障：`website-docs/01-getting-started/05-troubleshooting.md` |

> **一句话总结**：数据库里装的是哪种 BM25 扩展，应用就说哪种 SQL「方言」；分词语言完全交给数据库配置，Go 代码只认一个固定的索引名。

---

## 1. 背景：问题出在哪

WeKnora 默认用 ParadeDB 镜像（`paradedb/paradedb:v0.25.11-pg17`），关键词检索依赖它的 `pg_search` 扩展。

腾讯云托管 PG **没有 `pg_search`**，只提供 `pg_textsearch`（1.3.1，部分内核 1.5.1）、`pg_jieba`、`unaccent`、`vector` 等扩展。直接把 WeKnora 指向云库会发生：

1. **主库起不来**：迁移跑到 `000002_embeddings` 报 `extension "pg_search" is not available`，迁移被标为 dirty，应用启动失败。
2. **独立数据面开不通**：`dataplane/000002_retriever` 同样失败；而数据面迁移**没有 dirty 自动恢复**，store 直接变成 `failed`，只能人工处理。
3. **就算建出表也搜不了**：关键词检索的 SQL 全是 `pg_search` 专有语法（`|||`、`paradedb.score()`）。

另外，业务需要中文分词开箱可用，并且后续希望支持越南语、印尼语等小语种——最好不用每次都改代码发版。

## 2. 目标与边界

**要做到：**

1. `postgres` retriever 能根据数据库实际装的扩展，自动选择 `pg_search` 或 `pg_textsearch` 的 SQL。
2. 现有 ParadeDB 部署**零行为变化**——生成的 SQL 一个字节都不改。
3. 云上默认中文分词（`pg_jieba`）。
4. 调整分词语言只需要 DBA 改数据库配置 + 重建索引，不改 Go 代码。

**明确不做：**

- 不追求与 `pg_search` 分数相等或排序完全一致（实测排序一致，但不作为承诺）。
- 不帮存量 ParadeDB 库原地切换到 `pg_textsearch`（这是运维动作，见 setup 文档）。
- 不做按知识库 / 按语言隔离的多索引。
- 不支持泰语、高棉语、老挝语、缅甸语等无词间空格语言的高质量召回（云侧没有 ICU 词边界分词器）。
- 不改默认 compose 镜像，也不改 `RETRIEVE_DRIVER` 默认值。

## 3. 两种扩展差在哪：决定方案的硬事实

理解下面这张表，就能理解后面几乎所有决策。

| 维度 | `pg_search`（ParadeDB 0.25.11） | `pg_textsearch`（1.3.1 / 1.5.1） |
|---|---|---|
| 建索引 | `USING bm25 (多列) WITH (key_field, text_fields: chinese_lindera)` | `USING bm25 (content) WITH (text_config='...')`；`text_config` **必填**，不支持多列 |
| 怎么匹配 | `WHERE content \|\|\| ?` | 没有匹配操作符；靠 `ORDER BY content <@> to_bm25query($1, '<索引名>')` 走有序索引扫描，多词是 OR 语义 |
| 怎么取分 | `paradedb.score(id)`，**正数**，越大越相关 | 没有 `score(id)`；`<@>` 返回**负数**，越小越相关 |
| 怎么排序 | `ORDER BY score DESC` | 必须对 `<@>` 原始表达式 `ASC`，否则用不上索引 |
| 过滤条件 | 可在索引内处理 | 其余 WHERE 全部是索引扫描之后的过滤（1.3.1/1.5.1 无下推） |
| 分词语言 | 写死在索引 DDL 的 tokenizer 里 | 由 PG 的 Text Search Configuration 决定，可 `ALTER` |

还有几条容易踩的约束：

- `to_bm25query` 必须显式写出索引名。
- `public` 必须在 `search_path` 里，否则 `to_bm25query` 和 `<@>` 都解析不到。
- 修改分词配置后，已有索引**不会**自动重新分词，必须 `REINDEX`。
- 1.7.0 之前，索引按配置的 OID 绑定：**DROP 后重建同名配置会让索引失效**（1.3.1 实测报 `cache lookup failed for text search configuration`）。
- 云上版本缺少上游后续修复：1.6.0 的 top-k/分数修复、1.6.1 的有序扫描排序修复、1.7.0 的多字段索引。

## 4. 关键决策

每条按「问题 → 选择 → 为什么 → 代价」展开。

### 4.1 在现有 `postgres` 驱动里加「方言层」

**问题**：两种扩展的 SQL 形状完全不同，在哪一层吸收差异？

**选择**：在 `postgres` 包内新增 `keywordDialect` 接口（`dialect.go`），两种实现：

- `pgSearchDialect`：原 ParadeDB SQL，逐字搬过来；
- `pgTextSearchDialect`：`pg_textsearch` 的 SQL。

`KeywordsRetrieve` 只负责拼公共条件（知识库、标签、启用状态等），方言相关的 SELECT、匹配条件、排序、结果过滤都交给接口。

**为什么不选别的**：

- *新写一个 retriever driver*：要新增引擎类型、改容器注册、SSRF 白名单、健康检查，还要重写 11 个 Repository 方法；`embeddings` 表结构和数据面迁移也没法复用。代价远大于收益。
- *在数据库里伪装成 `pg_search`*（自造 `|||` 操作符和 `paradedb.score()` 函数）：`pg_search` 需要服务端 `.control` 文件，伪造不了扩展本身；索引参数不兼容；更关键的是 `<@>` 的分数只有在有序索引扫描里才能高效产生，伪造的函数只能退化成逐行打分 + 全表扫描。

**代价**：包内多一层抽象；`pgSearchDialect` 必须保证与原 SQL 逐字一致，评审时按「零 diff」检查（`keyword_score_test.go` 有对应断言）。

### 4.2 按数据库实际能力自动探测方言

**问题**：怎么知道当前库该用哪种方言？加配置项让用户选，还是自动判断？

**选择**：首次关键词检索时自动探测，结果按 repository 实例缓存：

1. 查 `pg_extension`：有 `pg_search` → ParadeDB 方言（沿用原有的 `paradedb.score` / `pgsearch.score` 探测）。
2. 否则有 `pg_textsearch` → 再查 `pg_proc` 确认 `to_bm25query(text, text)` 真的存在 → `pg_textsearch` 方言。
3. 都没有 → 返回明确错误，提示检查扩展。

**为什么**：

- 不加配置项，ParadeDB 部署和 CI 基线完全不受影响，也不会出现「配置写的方言和库里装的不一致」。
- 只看 `pg_extension` 不够：扩展可能「装了一半」（例如未预加载或版本不匹配），那样每次查询都会在运行时报错，所以多查一步函数签名。
- 两种扩展同时存在时优先 `pg_search`，保证 ParadeDB 行为不变。

**代价**：探测失败（如上下文取消、临时网络问题）**不写缓存**，下次查询会重试；成功结果按实例缓存，不同数据库（主库 / 各独立数据面）各自探测互不污染。单测覆盖了缓存、重试、并发三种情况。

### 4.3 查询 SQL 的形状：两次 `<@>`、取负、不加零分过滤

这是性能和正确性上最敏感的一条。`pg_textsearch` 方言最终生成的 SQL 形如：

```sql
SELECT -(content <@> to_bm25query($1, 'embeddings_search_idx')) AS score, id, content, ...
FROM embeddings
WHERE knowledge_base_id IN (...) AND (is_enabled IS NULL OR is_enabled = true) ...
ORDER BY content <@> to_bm25query($1, 'embeddings_search_idx')   -- 升序，不取负
LIMIT $topK
```

三个要点及其原因：

**(1) SELECT 里取负，把分数变成正数。**
上层统一假定「关键词分数越大越相关」：`normalizer.go` 对关键词分数直接透传，`knowledgebase_search_fusion.go` 的 `rescaleUnboundedScores` 会把 `<= 0` 的分数置为 0。如果不取负，负分要么全部塌成 0，要么排序整体颠倒，去重和排序都会失效。

**(2) ORDER BY 必须用未取负的原始表达式，升序。**
只有这种写法规划器才会走 `Index Scan ... Order By`（有序 BM25 索引扫描）。写成 `ORDER BY score DESC` 或 `ORDER BY -(...)` 都会退化成全量打分后再排序。

**(3) 不在 SQL 里过滤零分行，改在 Go 里丢弃。**
直觉上应该加 `WHERE (content <@> ...) < 0` 只保留命中行，但这会引入第三次 `<@>`，在 1.3.1 上计划退化为外层 `Sort`：实测 **8.2 ms → 169 ms**，约 20 倍。
实际上，有序索引扫描本身就不返回零分行；只有当规划器先走 btree 过滤（例如按 `knowledge_base_id`）再逐行打分时，零分行才会出现，而且一定排在命中行之后。所以 `keepMatches` 在 Go 侧遇到第一个 `<= 0` 的分数就截断即可，成本可忽略。

**代价**：计划退化时，零分行会占用 `LIMIT` 名额，返回的命中数可能少于 TopK。靠集成测试里的 `EXPLAIN` 断言（必须是 `Index Scan ... Order By`、不能有外层 `Sort`）和慢查询监控兜底，不为此改动 SQL 形状。

### 4.4 语言交给数据库：固定索引名 + 固定配置名

**问题**：怎么做到「改分词语言不改代码」？

**选择**：约定三条契约，代码和数据库各管一半。

| 契约 | 内容 | 意味着什么 |
|---|---|---|
| **C1：Go 只认索引名** | 运行时代码里唯一的方言常量是 `embeddings_search_idx` | Go 代码里不出现任何分词配置名、语言名或语言判断 |
| **C2：配置名冻结** | 数据库侧分词配置固定叫 `public.weknora_bm25` | 迁移建索引时写死它；调语言只 `ALTER MAPPING` + `REINDEX`，**绝不 DROP 重建** |
| **C3：探测方言，不探测语言** | 应用只看 `pg_extension` / `pg_proc` | 具体怎么分词（`pg_ts_config` 的内容）对应用完全透明 |

云上初始化时 `public.weknora_bm25` 由 `public.jiebacfg` 复制而来，默认就是中文分词；要支持越南语等，只需给拉丁词元加 `unaccent` 再 `REINDEX`（实测 `Café → Cafe`、`Nguyễn → Nguyen`）。

**为什么只用一个配置、一个索引**：如果按语言建多个索引，Go 就必须知道有哪些索引、并对每个索引分别查询再合并，还要给 `embeddings` 加语言列、改写入路径、加配置表——直接违背「改语言不改代码」。

**代价**：所有知识库共用一套分词规则和 IDF 统计，混合语料下精度不是最优；语言切换是全局切换。

**为什么不用 `@@` / 不设 `default_text_search_config`**：查询只走 `<@>` + 显式 `to_bm25query`，查询侧分词自动跟随索引的 `text_config`，不需要库级默认配置；而且 1.5.x 上 `@@` 也会退化成逐行打分。将来若要用 `@@`，需要补库级设置并让缓存的执行计划失效。

### 4.5 能力位：保留 `has_pg_search` 字段名

**问题**：独立数据面的能力探测原来只有 `has_pg_search`，前端据此决定是否开启全文检索（`fullTextSupport`）。云库没有 `pg_search`，怎么办？

**选择**：

- `has_pg_search` **字段名不变**，语义改为「具备任一 BM25 方言」（`pg_search` 或 `pg_textsearch`）。
- 新增字段让运维看得清：`has_text_search`、`has_bm25_index`、`bm25_dialect`、`bm25_dialect_version`。
- `retriever_ready` 额外要求 `has_bm25_index=true`：扩展装了但索引没建出来，关键词检索一样会在查询时失败。

**为什么**：改字段名会让前端全文检索开关回退；新增字段是向后兼容的。

**代价**：字段名与语义不完全一致，已在类型注释（`internal/types/tenant_datastore.go`）和数据面设计文档中写明。

两处 ready 判断**刻意不合并**：

- `Probe`（开通前探测）只看数据库目录：`has_vector && 有BM25方言 && has_bm25_index`。
- `Capabilities`（迁移后探测）在此基础上还要求 `schema_version >= dataPlaneSchemaVersion && !dirty`，否则迁移没跑完或 dirty 的数据面会被误判为可用。

另外，索引存在性必须查 `pg_indexes`（`pg_index` 没有 `indexname` 列）。

### 4.6 就地修改已有迁移，而不是追加新迁移

**问题**：迁移脚本里写死了 `CREATE EXTENSION pg_search`，怎么改？

**选择**：直接修改 `versioned/000002`、`000008`、`000011` 和 `dataplane/000002`，把扩展和索引 DDL 改成按方言分支（`DO $$ ... IF ... $$`）。`dataPlaneSchemaVersion` 保持 4。

**为什么**：

- `golang-migrate` 按版本号顺序执行，全新库最先在 `000002` 失败，追加 `000xxx` 新版本根本跑不到。
- `CREATE EXTENSION IF NOT EXISTS` 救不了「扩展在服务器上根本不存在」的情况。
- `golang-migrate` 不校验 checksum，`schema_migrations` 只记版本号和 dirty。所以对已经跑过这些迁移的存量库，修改是 no-op；只有全新库会走到新分支。

各迁移的分支逻辑：

| 迁移 | `pg_search` 可用 | 装了 `pg_textsearch` | 都没有 |
|---|---|---|---|
| 扩展创建（`000002` 两处） | `CREATE EXTENSION pg_search` | 跳过（NOTICE） | 跳过（WARNING） |
| 建 BM25 索引（`000002` 两处） | 原 ParadeDB DDL，逐字不变 | `USING bm25 (content) WITH (text_config='public.weknora_bm25')`；配置不存在则 WARNING 跳过 | WARNING 跳过 |
| `ALTER EXTENSION pg_search UPDATE`（`000008`、`000011`） | 照常执行 | 跳过 | 跳过 |

数据面迁移里的方言 DDL 用 `EXECUTE` 包裹，避免在「另一种方言」的库上解析失败；先查 `pg_indexes` 保证幂等。由于整个文件是一次迁移，不能用 `CREATE INDEX CONCURRENTLY`。

**代价**：违反了「已应用的迁移不可修改」的常规直觉。之所以可接受：工具不校验 checksum，且 ParadeDB 分支的 DDL 保持逐字不变，`scripts/test_paradedb_upgrade.py` 继续通过。

**为什么缺配置时只警告不报错**：BM25 索引对主库来说是可选能力，不应该因为它让整个应用起不来；缺失会通过 `has_bm25_index=false` / `retriever_ready=false` 和关键词检索的错误信息暴露出来。

### 4.7 数据面开通前先校验 BM25 前置条件

**问题**：上一条让迁移在缺配置时「警告并跳过」。但数据面迁移不能重跑、也没有 dirty 恢复，一旦索引没建出来，就只能等到查询时才发现。

**选择**：在开通数据面的 `validateTarget` 里新增 `BM25Prerequisites` 检查，在**任何迁移执行之前**拦截：

| 目标库状态 | 结果 |
|---|---|
| 已有 `embeddings_search_idx`，或 `pg_search` 可用 | 通过 |
| 装了 `pg_textsearch` 且有 `public.weknora_bm25` | 通过 |
| 装了 `pg_textsearch` 但缺 `public.weknora_bm25` | 拒绝：提示先建配置 |
| 两种扩展都没有 | 拒绝：提示安装 / 预加载扩展 |

这张判定表与 `dataplane/000002` 的分支一一对应。

**代价**：详细原因只写日志，接口对外返回通用的参数校验错误（`ErrInvalidConfig`）。

### 4.8 老版本 `pg_textsearch` 只告警，不拒绝

**问题**：1.6.1 之前的版本有已知的有序扫描排序缺陷，要不要拒绝？

**选择**：版本低于 1.6.1 时打一条 WARN 日志，并通过 `bm25_dialect_version` 暴露版本，但照常提供服务。

**为什么**：腾讯云现网就是 1.3.1 / 1.5.1，硬拒绝等于不可用。实测 1.3.1 在推荐的 SQL 形状下排序正确（见第 7 节）。

**代价**：版本风险从「拦截」变为「可观测」；上线门槛是云上排序正确性的实测，而不是版本号。

### 4.9 不在 Go 侧做 schema 限定

**问题**：`to_bm25query` 和 `<@>` 依赖 `search_path` 包含 `public`，要不要在代码里写成 `public.to_bm25query(...)`？

**选择**：不写，作为部署约束（连接串的 `search_path` 必须包含 `public`，默认即满足）。

**为什么**：`<@>` 是操作符，schema 限定要写成 `OPERATOR(public.<@>)`，SQL 可读性明显变差，而且 `public` 在默认配置下总是存在。实测去掉 `public` 后两者都会解析失败，报错清晰、容易排查，已写入排障文档。

### 4.10 不做应用层分词

**选择**：分词完全依赖数据库；不在 Go 里预分词，不加 `search_text` / `lang` 列。

**为什么**：云侧没有 ICU 词边界分词器，要支持无空格语言只能应用侧预分词并回填全部存量数据，改动面过大。

**代价**：明确放弃泰语、高棉语、老挝语、缅甸语的高质量召回。

## 5. 被否决的方案汇总

| 方案 | 否决原因 |
|---|---|
| 新写一个 retriever driver | 改动面大（引擎类型、注册、SSRF、健康检查、11 个方法），且无法复用 `embeddings` 表和数据面迁移 |
| 在数据库里伪造 `pg_search` 的操作符和函数 | 扩展本身无法伪造；索引参数不兼容；伪造的打分函数只能全表扫描 |
| 用配置项指定方言 | 增加误配可能；自动探测已足够可靠 |
| 追加新迁移版本修复 | 全新库在 `000002` 就失败，后面的版本跑不到 |
| SQL 里加零分过滤 | 多一次 `<@>`，计划退化为外层 `Sort`，约慢 20 倍 |
| 按语言建多个索引 | Go 必须感知索引和语言，违背「改语言不改代码」 |
| `DROP` 后重建同名分词配置 | 1.7.0 之前索引按 OID 绑定，会导致索引失效 |
| 版本 < 1.6.1 直接拒绝 | 云上现网版本全部无法使用 |
| 应用侧预分词 | 需要新增列并回填存量数据，云侧也没有对应分词器 |

## 6. 代码地图

| 关注点 | 位置 |
|---|---|
| 方言接口、两种实现、自动探测、版本比较 | `internal/application/repository/retriever/postgres/dialect.go` |
| 关键词检索主流程（接入方言层、零分行截断） | `internal/application/repository/retriever/postgres/repository.go` 的 `KeywordsRetrieve` |
| 数据面能力探测、BM25 前置校验 | `internal/dataplane/config.go`（`Probe`、`Capabilities`、`BM25Prerequisites`） |
| 开通前校验入口 | `internal/dataplane/provision.go` 的 `validateTarget` |
| 能力位字段 | `internal/types/tenant_datastore.go` 的 `DataPlaneCapabilities` |
| 条件化迁移 | `migrations/versioned/000002_embeddings.up.sql`、`000008_migrate_untagged_faq.up.sql`、`000011_pg_search_update.up.sql`；`migrations/dataplane/000002_retriever.up.sql` |

**测试：**

| 测试 | 验证什么 |
|---|---|
| `dialect_test.go` | `pg_textsearch` 的 SQL 形状、零分行截断、探测缓存与重试、版本比较 |
| `keyword_score_test.go` | ParadeDB 分支 SQL 不变、探测失败不污染缓存、并发探测 |
| `keyword_retrieval_pgtextsearch_integration_test.go` | 真实索引上的检索结果、`EXPLAIN` 必须是有序索引扫描、零分行处理 |
| `provision_test.go`（`TestCapabilitiesOnPGTextSearchDataPlane`、`TestBM25PrerequisitesCheck`） | 数据面能力位与前置校验判定表 |
| `scripts/test_pg_textsearch_recall.py` | 在一次性库上人工复核召回与执行计划（事务内造数，不留痕） |

带 `pg_textsearch` 的集成测试是 opt-in 的：设置 `WEKNORA_RETRIEVER_TEST_PGTEXTSEARCH_DSN` / `WEKNORA_DATAPLANE_TEST_PGTEXTSEARCH_URL` 指向预加载了扩展的 PG17 才会运行；CI（`.github/workflows/app.yml`）已从仓库变量读取这两个值。

## 7. 实测依据

2026-12-25，PG17 + `pg_textsearch` 1.7.0 / 1.3.1 + ParadeDB 0.25.11，2040 行 `embeddings` 测试数据：

| 结论 | 数据 | 支撑的决策 |
|---|---|---|
| 多词查询是 OR，排序与 ParadeDB 一致 | `alpha beta` 查询，1.3.1 与 ParadeDB Top100 交集 **100/100**；分数不相等（4.25965 vs 4.264247） | Go 侧不需要拆词，也不需要 `@@`（4.4） |
| 两次 `<@>` 才能走有序扫描 | 两次 `<@>`：`Index Scan ... Order By`，**8.201 ms**；三次 `<@>` + 相关 `EXISTS`：外层 `Sort`，**169.162 ms** | SQL 形状（4.3） |
| 零分行只在退化计划中出现，且排在最后 | 强制 `Seq Scan` 时 700 行中 109 行零分，全部排在命中之后 | Go 侧截断而非 SQL 过滤（4.3） |
| 条件化迁移可用 | 数据面 `000002` 在 1.3.1 / 1.7.0 都建出 BM25 与 HNSW 索引，能力位 `has_vector`、`has_text_search`、`has_bm25_index` 均为真 | 就地改迁移（4.6） |
| 改语言不用改代码 | `ALTER MAPPING ... WITH unaccent, pg_catalog.simple` 后 `Café → Cafe`、`Nguyễn → Nguyen` | 配置名冻结（4.4） |
| 改分词后可在线重建索引 | `REINDEX INDEX CONCURRENTLY` 在 1.3.1 / 1.7.0 通过 | 语言调整流程（第 8 节） |
| DROP 配置会破坏索引 | 1.3.1 报 `cache lookup failed for text search configuration` | 只 ALTER 不 DROP（4.4） |
| `search_path` 必须含 `public` | 去掉后 `to_bm25query` 和 `<@>` 均解析失败 | 部署约束（4.9） |
| 迁移工具不校验 checksum | iofs source 无 checksum，`schema_migrations` 只有版本和 dirty | 就地改迁移安全（4.6） |

## 8. 运维要点（详见 setup 文档）

**初始化顺序不能颠倒**：

1. 控制台 `shared_preload_libraries` 勾选 `pg_textsearch`、`pg_jieba`，重启实例；
2. `CREATE EXTENSION` 装 `pg_textsearch`、`pg_jieba`、`unaccent`；
3. 建分词配置：`CREATE TEXT SEARCH CONFIGURATION public.weknora_bm25 (COPY = public.jiebacfg);`
4. **最后**才启动 WeKnora（或开通数据面），由迁移建索引。

若先启动应用，主库迁移会跳过 BM25 索引（只打 WARNING），数据面开通则会被前置校验拒绝。

**调整语言**：只 `ALTER TEXT SEARCH CONFIGURATION public.weknora_bm25 ALTER MAPPING ...`，然后 `REINDEX INDEX CONCURRENTLY embeddings_search_idx`。需要换配置时用 `ALTER INDEX ... SET (text_config=...)`，**绝不 DROP**。向量索引不受影响，也不需要重传文档。

## 9. 已知限制与风险

- **零分行占位**：执行计划退化且命中数远少于 TopK 时，返回结果会少于 TopK，混合检索的 RRF 排名也可能受影响。
- **老版本排序偏差**：1.6.1 之前可能存在偶发排序偏差，需靠 WARN 日志和上线前实测发现。
- **配置缺失只告警**：主库缺 `public.weknora_bm25` 时迁移只打 WARNING，要靠 `retriever_ready` 与关键词检索报错发现。
- **全局分词**：所有知识库共用一套分词规则与 IDF，语言切换影响全部数据；切换前后 BM25 分数不可比。
- **无空格语言**：泰语、高棉语、老挝语、缅甸语召回质量无法保证。

## 10. 上线前仍需确认

1. 云上 1.5.1 的排序正确性：覆盖有序扫描、相关 `EXISTS`、长文本、重复查询词四种查询形状，确认分数为正、降序、top-k 与分数对齐。
2. 生产数据量下，过滤条件（索引扫描后过滤）的 `EXPLAIN` 与压测结果。
3. 云上 `pg_jieba` 的实际 token type 名（`ALTER MAPPING FOR ...` 要用）、账号权限、SSL 策略、`search_path`。
4. CI 中带 `pg_textsearch` 的 PG 镜像选型（需要 `shared_preload_libraries`，目前通过仓库变量 opt-in）。

**长期护栏**：集成测试的 `EXPLAIN` 断言（有序索引扫描、无外层 `Sort`）；ParadeDB 分支 SQL 零 diff 与 `scripts/test_paradedb_upgrade.py`；`bm25_dialect_version` 与启动 WARN 暴露版本风险。
