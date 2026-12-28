# 腾讯云 PG 初始化与语言切换（pg_textsearch）

适用于托管 PostgreSQL 只提供 `pg_textsearch`、没有 `pg_search` 的部署。WeKnora 的 `postgres` 检索驱动会按数据库实际能力自动选择 BM25 方言；本文只涉及数据库侧（DBA）操作，不要求改应用代码，也不改变默认 ParadeDB 部署。

设计依据与实测记录见 `docs/design/pg-textsearch-multilingual.md`。

## 为什么要先做这些

- 迁移 `migrations/versioned/000002_embeddings.up.sql` 与 `migrations/dataplane/000002_retriever.up.sql` 已按方言条件化：只有 `pg_search` 可用时走原 ParadeDB DDL；`pg_textsearch` 分支用 `USING bm25 (content) WITH (text_config='public.weknora_bm25')`。
- `text_config` 必填，config 不存在时迁移会 `RAISE WARNING` 跳过建索引，数据面能力位表现为 `has_bm25_index=false`、`retriever_ready=false`。
- 数据面（空间隔离存储）没有 dirty 自动恢复，迁移失败后 store 会被置为 `failed`，只能人工介入，所以前置条件必须先满足。
- `public.weknora_bm25` 是**冻结契约名**：代码与迁移只认它；语言适配靠改它的 mapping，不靠换名字。

## 一次性初始化（DBA）

1. 控制台参数 `shared_preload_libraries` 勾选 `pg_textsearch` 与 `pg_jieba`，保存并重启实例（30~60s 闪断，应用需有重连机制）。确认内核为 PG17/18 且小版本满足 `pg_jieba` 要求。
2. 确认应用连接串的 `search_path` **包含 `public`**（默认即包含）。去掉 `public` 会让 `to_bm25query` 与 `<@>` 解析失败；不要靠 schema 限定绕过。
3. 在目标库执行：

```sql
CREATE EXTENSION IF NOT EXISTS pg_textsearch;
CREATE EXTENSION IF NOT EXISTS pg_jieba CASCADE;
CREATE EXTENSION IF NOT EXISTS unaccent;

-- 冻结契约名：之后所有语言调整都改它，绝不 DROP 重建
CREATE TEXT SEARCH CONFIGURATION public.weknora_bm25 (COPY = public.jiebacfg);

SELECT extname, extversion FROM pg_extension
 WHERE extname IN ('pg_textsearch','pg_jieba','unaccent','vector','pg_trgm','uuid-ossp');
SELECT * FROM ts_debug('public.weknora_bm25', '小明硕士毕业于中国科学院计算所');
SELECT * FROM ts_token_type('jieba');
```

`public.jiebacfg` 是腾讯云 `pg_jieba` 推荐的 Mix 分词策略，即**默认中文**；`ts_token_type('jieba')` 用来确认拉丁词元类型名（`ALTER MAPPING FOR ...` 要用），云侧不同内核版本可能不同。

4. **再**启动 WeKnora（或开通独立数据面），让迁移创建 `embeddings_search_idx` 与 HNSW 索引。顺序不可颠倒。

启动后确认能力位与索引：

```sql
SELECT extname || '=' || extversion FROM pg_extension
 WHERE extname IN ('pg_search','pg_textsearch');
SELECT indexdef FROM pg_indexes WHERE indexname = 'embeddings_search_idx';
SET enable_seqscan = off;
EXPLAIN SELECT id FROM embeddings
  ORDER BY content <@> to_bm25query('云数据库', 'embeddings_search_idx') LIMIT 10;
```

`EXPLAIN` 应出现 `Index Scan using embeddings_search_idx ... Order By`，且不应出现外层 `Sort`。也可用现成脚本复核：

```bash
python3 scripts/test_pg_textsearch_recall.py --container <PG容器> --db <库名>
# 或本机有 psql 时：
python3 scripts/test_pg_textsearch_recall.py --dsn 'postgres://user:pw@host:5432/db?sslmode=disable'
```

## 语言适配（纯配置）

给拉丁词元加去变音符，覆盖越南语 / 印尼语 / 马来语 / 他加禄语（token type 名以上一步 `ts_token_type` 结果为准，示例用 `eng`）：

```sql
ALTER TEXT SEARCH CONFIGURATION public.weknora_bm25
  ALTER MAPPING FOR eng WITH unaccent, pg_catalog.simple;

-- 必做：修改词典或 TS configuration 后已有索引不会自动重新分词
REINDEX INDEX CONCURRENTLY embeddings_search_idx;

SELECT * FROM ts_debug('public.weknora_bm25', 'Nhà hàng Phở Hà Nội');
COMMENT ON TEXT SEARCH CONFIGURATION public.weknora_bm25
  IS 'v1: jiebacfg mix + unaccent(eng); <日期>';
```

- 索引名不变、代码不变、不用重传文档、不用重算 embedding，向量 HNSW 索引不受影响。
- `REINDEX INDEX CONCURRENTLY` 在 1.3.1 / 1.7.0 实测通过；仍建议低峰窗口。切换前后 BM25 分数不可比，缓存的 prepared plan 可能需要 `DEALLOCATE` 或应用重连。
- 换 config 名或调 `k1`/`b` 不必 `DROP INDEX`：

```sql
ALTER INDEX embeddings_search_idx SET (text_config = 'public.weknora_bm25_v2');
REINDEX INDEX CONCURRENTLY embeddings_search_idx;
```

- **只 ALTER、绝不 DROP**：1.7.0 之前索引按 config OID 绑定，`DROP TEXT SEARCH CONFIGURATION ... CASCADE` 会让已有索引失效（1.3.1 报 `cache lookup failed for text search configuration`），`REINDEX` 后才能恢复。
- 大批量入库后可执行 `bm25_force_merge()`。

## 能力位与排障

开通独立数据面时，探测会返回 `has_vector=t`、`has_text_search=t`、`bm25_dialect=pg_textsearch`、`bm25_dialect_version=<实际版本>`、`has_bm25_index=t` 与 `retriever_ready=true`。为兼容前端，`has_pg_search` 字段名保留，语义已改为"具备任一 BM25 方言"。

1.6.1 之前版本存在 ordered-scan / correlated-filter 排序修复缺口，启动会打 WARN；上线前请用固定查询集复测分数与排序一致性。方言探测失败、零分行挤占 TopK、排序/分数不一致的排查顺序见[故障排查](../01-getting-started/05-troubleshooting.md#pg_textsearch-方言探测失败与排序分数不一致)。

## 边界

- `text_config` 是索引级属性，阶段 A 的语言切换是**全局规则切换**，所有知识库共用；按 KB/语言隔离属后续阶段。
- 泰语、高棉语、老挝语、缅甸语等无词间空格文字无法靠改配置获得高质量召回（需 ICU 词边界 parser 或应用侧预分词）。
- 存量 ParadeDB 库切换到 pg_textsearch 属运维动作（装扩展 → 建 config → `DROP INDEX embeddings_search_idx` → 用同名重建 → 应用重启），迁移不会代做。
