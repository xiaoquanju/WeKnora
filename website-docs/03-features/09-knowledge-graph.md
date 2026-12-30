# 知识图谱

知识图谱在文档入库时提取实体与关系，并在问答时沿关联关系检索更多相关片段。它可与向量和关键词检索共同使用，为回答补充关系上下文。

该功能适用于人物、组织、产品或条款之间关系较多的资料。启用后会增加入库阶段的模型调用。

图谱数据与知识数据存在同一个 PostgreSQL 平面，不需要额外部署图数据库或安装扩展。

## 开启配置

图谱功能需要**两级开关**同时满足：

### 全局开关：GRAPH_BACKEND {#_1-全局开关-graph-backend}

`GRAPH_BACKEND=postgres` 是知识图谱的唯一全局开关（`internal/types/graph_backend.go` 的 `GraphEnabled()`；缺省或 `none` 关闭）。任务入队、检索管线与系统信息都读取它。

| 名称 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `GRAPH_BACKEND` | string | `none`（关闭） | `postgres` 启用图谱；无需连接地址或凭据 |

图数据存放在**空间的知识数据面 PostgreSQL**：

- 共享空间（`knowledge_data_plane_mode=shared`）：图谱表在控制面主库，按 `tenant_id` / `knowledge_base_id` 逻辑隔离；
- 隔离空间（`dedicated`）：图谱表在该空间自己的独立 PG，物理隔离，与 `chunks` / `embeddings` 同库同事务。

仓库实现 `internal/application/repository/retriever/postgresgraph/repository.go` 每次调用通过 `DataPlaneRouter.ForKnowledgeBase(ctx, kbID)` 选平面；路由失败时**返回错误而不回落主库**。`graph_nodes` / `graph_edges` 由 `migrations/versioned/000151_pg_graph.up.sql` 与 `migrations/dataplane/000005_pg_graph.up.sql` 建立，两条链列集合必须一致；独立库需应用 `000005` 后才满足 `dataPlaneSchemaVersion=5` 的能力门槛。未启用时构建、删除与内部 `SearchNode` 降级为 no-op，独立公共查询接口返回 503。`GET /system` 信息接口通过 `getGraphDatabaseEngine()` 报告 `"PostgreSQL"` 或 `"Not Enabled"`（`internal/handler/system.go`）。

### 知识库级开关：IndexingStrategy + ExtractConfig {#_2-知识库级开关-indexingstrategy-extractconfig}

`internal/types/knowledgebase.go`：

```go
// IsGraphEnabled checks if knowledge graph extraction is enabled.
// Requires both the IndexingStrategy flag and a valid ExtractConfig.
func (kb *KnowledgeBase) IsGraphEnabled() bool {
    return kb != nil && kb.IndexingStrategy.GraphEnabled &&
        kb.ExtractConfig != nil && kb.ExtractConfig.Enabled
}
```

- `IndexingStrategy.GraphEnabled`（`internal/types/indexing_strategy.go`）：知识库索引策略里的图谱开关，默认 `false`；旧字段 `ExtractConfig.Enabled` 会在读取时向 `IndexingStrategy.GraphEnabled` 单向同步（`knowledgebase.go` 中的 legacy sync）。
- `ExtractConfig`（`internal/types/knowledgebase.go`）承载抽取的 few-shot 配置：

| 名称 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `enabled` | bool | false | 是否启用抽取 |
| `text` | string | 空 | few-shot 示例原文 |
| `tags` | []string | nil | 关系类型标签集合 |
| `nodes` | []*GraphNode | nil | 示例实体节点（name / attributes） |
| `relations` | []*GraphRelation | nil | 示例关系（node1 / node2 / type） |
| `custom_instructions` | string | 空 | 领域自定义抽取指令（追加进系统提示，结构化输出协议仍由系统控制） |

配置向导辅助 API（`internal/handler/initialization.go`，路由注册于 `internal/router/routes_infra.go`，需 Admin；API Key 需 `manage_models` 能力）：

- `POST /initialization/extract/text-relation`（`ExtractTextRelations`）：对一段文本（≤5000 字符）按选定标签试跑关系抽取，用于预览效果；
- `POST /initialization/extract/fabri-text` / `fabri-tag`（`FabriText` / `FabriTag`）：让 LLM 生成示例文本 / 推荐标签，帮助用户快速搭建 `ExtractConfig`。

## 实体关系抽取流程（构建）

### 触发与任务编排

文档解析完成后，`internal/application/service/knowledge_post_process.go` 在增强扇出阶段用 `selectGraphChunks` 选出抽取输入（`eff.GraphEnabled` 时 `graphChunkCount = len(graphChunks)`），并调用 `internal/application/service/extract.go` 的 `NewChunkExtractTask` 逐 chunk 入队。选取规则：

- 有正文的文本 chunk 参与抽取；只含图片链接的文本 chunk 跳过；
- 父文本 chunk 没有正文时（典型如扫描件 PDF 的页面图），改用它的 `image_ocr` 子 chunk，让 OCR 出的文字也能进入图谱；
- `image_caption` 子 chunk 不参与，避免与 OCR 内容重复。

```go
func NewChunkExtractTask(...) (bool, error) {
    if !types.GraphEnabled() {
        logger.Warn(ctx, "graph backend is not enabled, skip chunk extract task")
        return false, nil
    }
    ...
    task := asynq.NewTask(types.TypeChunkExtract, payload,
        asynq.Queue(types.QueueGraph), asynq.MaxRetry(3), asynq.Timeout(30*time.Minute))
    ...
}
```

任务走独立的 asynq `QueueGraph` 队列，每个 chunk 一次 LLM 调用（源码注释称其为"管线中最昂贵的增强扇出"），受模型级后台并发限流（limiter）约束；被取消 / 删除 / 被新解析尝试取代（`attemptSuperseded`）的任务会跳过执行并释放父任务的 `pending_subtasks_count` 计数。

### 抽取执行（ChunkExtractService.Handle）

`internal/application/service/extract.go`：

1. 加载 chunk、知识库与文件级 `ProcessOverrides`，用 `ResolveProcessConfig` 求出生效的 `ExtractConfig`（未启用则跳过）。
2. 组装结构化提示模板：系统协议部分来自 `config.ExtractManager.ExtractGraph`（`config/config.yaml` 的 `extract.extract_graph`，一个包含实体抽取 + 属性丰富 + 关系抽取步骤的多步指令），叠加知识库的 `custom_instructions`、`tags` 与 `ExtractConfig` 的 few-shot 示例（`Text/Nodes/Relations`）。
3. `chatpipeline.NewExtractor(chatModel, template).Extract(ctx, chunk.Content)` 调用 Chat 模型（`temperature 0.3`、`max_tokens 8192`、关闭 thinking；输出上限足以容纳较多节点与关系，避免 JSON 被截断），由 `Formater.ParseGraph` 解析为 `types.GraphData`（`internal/types/extract_graph.go`）：

```go
type GraphNode struct {
    Name       string   `json:"name,omitempty"`
    Chunks     []string `json:"chunks,omitempty"`
    Attributes []string `json:"attributes,omitempty"`
}
type GraphRelation struct {
    Node1 string `json:"node1,omitempty"`
    Node2 string `json:"node2,omitempty"`
    Type  string `json:"type,omitempty"`
}
```

4. 为每个节点回填 `node.Chunks = []string{chunk.ID}`，然后 `graphEngine.AddGraph(ctx, NameSpace{KnowledgeBase, Knowledge}, ...)` 写入该空间的知识数据面 PG。
5. 全程有 SpanTracker 追踪（`postprocess.graph.chunk[i]` 子 span，记录 nodes/relations 数量与样例）。

### 存储后端：PG 图对象

`internal/application/repository/retriever/postgresgraph/repository.go` 同时实现 `interfaces.RetrieveGraphRepository`（`AddGraph` / `DelGraph` / `SearchNode`）与 `interfaces.GraphSearchRepository`（`SearchGraph`）：

- **命名空间即列**：`NameSpace{KnowledgeBase, Knowledge}` 映射为 `graph_nodes` / `graph_edges` 的 `tenant_id`、`knowledge_base_id`、`knowledge_id` 列；实体名在 `name`，属性与来源分块以 JSON 文本存在 `attributes_json` / `chunks_json`。实体 ID 由 `(tenant, kb, knowledge, name)` 的 sha256 生成，重建图不改变公共 ID。`pg_trgm`（现有扩展）为 `name` 提供 GIN 索引。
- 写入是按 ID 排序后的 `INSERT ... ON CONFLICT DO UPDATE`，同名实体的 `chunks` 在应用层取并集，固定锁序避免并发 chunk 抽取互相死锁。
- 删除知识 / 知识库时（`knowledge_delete.go`、`knowledgebase.go`）调用 `DelGraph`，在同一平面事务中先删边再删点。
- `SearchNode` 的查询有两道上限，防止一个很短或很常见的实体名拉回整张图：
  - 只有至少有一条关系的实体才能作为展开起点，最多 200 个种子实体；按名称长度、名称、ID 稳定排序；
  - 返回的（实体, 关系）行最多 2000 条，按端点 ID 与关系类型稳定排序；触达上限时通过 `TruncationReasons` 标记截断。
- 实体名匹配是**区分大小写的子串**：`LIKE` 借 `pg_trgm` 做候选召回，再用 `strpos()` 精确复核（`GraphSearchRequest` 契约明确区分大小写）。

## 检索时的图谱增强（GraphRAG）

传统聊天管线（`internal/application/service/chat_pipeline`）中有两个插件：

1. **PluginExtractEntity**（`extract_entity.go`，挂在 `QUERY_UNDERSTAND` 事件）：`GRAPH_BACKEND=postgres` 时，先筛出 `ExtractConfig.Enabled` 的知识库（存入 `chatManage.EntityKBIDs` / `EntityKnowledge`），再用 `ExtractManager.ExtractEntity` 模板 + Chat 模型从**用户查询**里抽取实体名，存入 `chatManage.Entity`。
2. **PluginSearchEntity**（`search_entity.go`，挂在 `ENTITY_SEARCH` 事件）：对每个启用图谱的知识库 / 文件并行调用 `graphRepo.SearchNode`——以区分大小写的名称子串匹配实体并返回一跳邻居与关系，合并为 `chatManage.GraphResult`（查询上限见下文）；随后 `filterSeenChunk` 取出图谱节点携带的 `chunks`（去掉向量检索已命中的），从 `chunkRepo` 拉取原文并转换为 `SearchResult` 并入候选集，实现"实体 → 关联 chunk"的图谱补充召回。

Agent 模式则提供 `query_knowledge_graph` 工具（`internal/agent/tools/query_knowledge_graph.go`）：校验各知识库是否配置了图谱（`ExtractConfig.Nodes/Relations` 非空），并发对多库执行检索、按 chunk 去重排序，输出中附带各库的图谱配置状态（实体类型 / 关系类型清单）；未配置图谱的库回落为普通混合检索结果。该工具的能力要求是 `all_of: [graph]`，并且只有当 Agent 作用域内存在启用图谱的知识库时才会提供给模型——`agent_service.go` 装配工具白名单时会把它从没有图谱库的作用域中移除，避免模型反复调用一个只能返回退化结果的工具。

## 独立 JSON 查询

外部应用可使用 `POST /api/v1/knowledge-bases/{id}/graph-search`，按区分大小写的实体名子串读取实体、定向关系及有效来源分块。它是单 KB 的只读接口，不调用模型、不修改默认问答/检索管线，亦不是可执行任意图查询语言的入口。

该接口使用独立的有界读取契约：保留无关系实体，返回结果/候选/字段截断标记，并在输出属性与关系前验证完整来源。删除或禁用任一引用分块会使相关实体与关系被保守省略。权限、请求参数、响应字段和上限见 [graph-search API](../04-api/02-api-knowledge.md#graph-search)。

## 流程图

### 构建流程

```mermaid
flowchart TD
    A["文档解析完成<br/>(knowledge_post_process)"] --> B{"kb.IsGraphEnabled() 且<br/>GRAPH_BACKEND=postgres?"}
    B -->|"否"| Z["跳过图谱抽取"]
    B -->|"是"| C["selectGraphChunks 选输入<br/>逐 chunk 入队<br/>asynq QueueGraph / TypeChunkExtract<br/>(MaxRetry=3, Timeout=30m)"]
    C --> D["ChunkExtractService.Handle"]
    D --> E["组装结构化提示:<br/>ExtractManager.ExtractGraph 协议<br/>+ ExtractConfig few-shot (text/nodes/relations)<br/>+ tags + custom_instructions"]
    E --> F["Chat 模型抽取<br/>(temp 0.3, 关闭 thinking)"]
    F --> G["ParseGraph 解析为 GraphData<br/>(nodes: name/attributes, relations: node1/type/node2)"]
    G --> H["节点回填 chunks=[chunk.ID]"]
    H --> I["postgresgraph.AddGraph<br/>经 DataPlaneRouter 选平面<br/>graph_nodes / graph_edges UPSERT"]
    I --> J["FinalizeSubtask 释放<br/>pending_subtasks_count"]
```

### 查询流程

```mermaid
flowchart TD
    Q["用户查询"] --> U["QUERY_UNDERSTAND:<br/>PluginExtractEntity"]
    U --> U1{"GRAPH_BACKEND=postgres 且存在<br/>ExtractConfig.Enabled 的知识库?"}
    U1 -->|"否"| SKIP["跳过, 走常规检索"]
    U1 -->|"是"| U2["LLM 从查询抽取实体名<br/>(ExtractManager.ExtractEntity 模板)"]
    U2 --> S["ENTITY_SEARCH:<br/>PluginSearchEntity"]
    S --> S1["按知识库/文件并行<br/>PG 图对象 SearchNode<br/>(区分大小写的名称子串, 返回一跳邻居,<br/>种子 ≤200, 行 ≤2000)"]
    S1 --> S2["合并 GraphResult<br/>(nodes + relations)"]
    S2 --> S3["filterSeenChunk:<br/>取节点 chunks, 去掉已命中的"]
    S3 --> S4["chunkRepo 拉取原文<br/>转为 SearchResult 并入候选集"]
    S4 --> R["与向量/关键词结果一起<br/>进入重排与生成"]
```

## 可视化

- **Mermaid 图生成**：`internal/application/service/graph.go` 的 `graphBuilder` 是 `types.GraphBuilder` 接口的内存版实现（LLM 抽实体 → 抽关系 → PMI×0.6 + Strength×0.4 计算关系权重并归一到 1-10 → 计算实体度数 → 构建 chunk 关联图），其 `generateKnowledgeGraphDiagram` 用 DFS 找连通分量并输出 Mermaid `graph TD` 子图（高频实体高亮、强度 >7 的关系用粗箭头）。注意：`NewGraphBuilder` 目前没有被容器装配调用（仓库内无其他引用），属于独立/遗留的图构建与可视化实现；生成的 Mermaid 图输出到日志。
- **对外 API**：`POST /knowledge-bases/{id}/graph-search` 提供独立 JSON 数据，可用于外部可视化，不包含新的内置可视化页面；`query_knowledge_graph` 仍是 Agent 自己的工具输出。`GET /wiki/graph`（`wikiHandler.GetGraph`）是 Wiki 功能自己的图接口，与本文的实体关系图谱无关。
- **prompt 模板**：`config/prompt_templates/graph_extraction.yaml` 提供 `default_extract_entities` 等模板（实体类型枚举 Person/Organization/Location/... 与 JSON 输出协议），经 `internal/config/config.go` 的 `extract_entities_prompt_id` / `extract_relationships_prompt_id` 解析进 `Conversation.ExtractEntitiesPrompt` / `ExtractRelationshipsPrompt`，供上述内存版 `graphBuilder` 使用；生产异步抽取路径使用的是 `config.yaml` 中 `extract.extract_graph` / `extract.extract_entity` 模板（`ExtractManagerConfig`）。
