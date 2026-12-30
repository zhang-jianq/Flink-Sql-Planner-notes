> **AI 纯文本版说明**：本文件面向 AI 阅读——不含图片与交互内容；图形位置以〔图形｜…〕指针标注（要点已包含在上下文文字中），交互组件已线性化为文字步骤。人类可视化版本（图形 + 交互）见同章节 `site/` 目录。

# Flink SQL 编译与计划生成（三）：ExecNode 体系与计划持久化

> 源码基线：apache/flink @ `46cbe8bc9d9`（github.com/apache/flink，Flink 1.19-SNAPSHOT）；真机验证：/opt/flink 1.19.2。
> 核心目录：`flink-table-planner/.../plan/nodes/exec/`（体系）、`.../exec/serde/`（序列化）、`flink-table-api-java/.../internal/`（编译计划 API）。
> 前置阅读：00 篇《总览》、02 篇《逻辑优化与物理规则》（本篇的输入是 02 篇的出厂产物）。GFV 说明：本环节是 GFV 三仓的**核心接管点**，见 §7。

## 1. 本篇范围与全景

先把契约摆出来：

|          | 内容                                                                                                     |
| -------- | -------------------------------------------------------------------------------------------------------- |
| 输入     | `StreamPhysicalRel` DAG[1]——02 篇 ⑥-4 物理改写后的产物（trait 齐备：changelog/分布/mini-batch）              |
| 目的     | 把"Calcite 世界的物理计划"翻译成"Flink 自己的执行计划"，并在同一层提供**可持久化**与**图级后处理**两个能力 |
| 结果     | ① 执行路径：Transformation DAG → StreamGraph → JobGraph（提交运行）；② 编译路径：JSON 计划（落盘复用）    |

一条 SQL 到这里，离运行只剩三步翻译：

| 步 | 做什么 | 输入 → 输出 | 失败面 |
|---|---|---|---|
| ⑦ 生成 | 每个物理节点自翻成 ExecNode，拼成 ExecNodeGraph | `StreamPhysical*` → `StreamExec*` | 物理计划缺 trait（02 篇 ⑥-4 没跑完） |
| 图后处理 | 图级 processor（多输入合并/死锁消除等） | ExecNodeGraph → 优化后的图 | pipeline 死锁无法打破（批） |
| ⑧ 翻译 | 每个 ExecNode 生成 Transformation[2] | ExecNodeGraph → Transformation DAG[1] | codegen 失败（个别节点） |

入口与两条分叉（`PlannerBase.scala`）：普通执行走 `translate()`（:170，`isCompiled=false`）；**编译计划**走 `compilePlan()`（`isCompiled=true`，ExecNode 带稳定 id，可序列化落盘）。

〔图形｜框架图：物理计划 → ExecNodeGraph → Transformation → StreamGraph，含编译计划分叉（蓝=处理组件，紫=数据形态，橙=GFV 边界）——人类可视化版见 site/html/imgs/03-ExecNode链路框架图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

一个容易忽略的事实：**多输入合并、死锁消除这些图级优化发生在 ExecNode 层，不在 Calcite 优化器里**——02 篇的 phase 流水线完全不感知它们。排障时"为什么两个算子被塞进一个算子"要来本篇找答案，不是去 02 篇翻规则。

## 2. 贯穿示例：一棵物理树的三次变身

（交互组件内容见 site/html/widgets/，此处为 AI 纯文本版，组件内容已包含在上下文中）

还是那条贯穿示例（`INSERT INTO sink_q (auction, price) SELECT auction, price + 1 FROM orders WHERE bidder = 3`）。02 篇出厂时它是：

```
StreamPhysicalSink(table=[sink_q])
+- StreamPhysicalCalc(projects=[$0, +($2,1)], condition==($1, 3))
   +- StreamPhysicalTableSourceScan(table=[[default_catalog, default_database, orders]])
```

### 2.1 真机看 ExecNode 的样子：COMPILE PLAN

本篇最硬的证据来自编译计划——`compilePlanSql` 产物即 ExecNodeGraph 的 JSON（真机 /opt/flink 1.19.2 的输出，节选；为便于阅读调整了缩进与换行，内容未改动）：

```json
{
  "flinkVersion": "1.19",
  "nodes": [
    {
      "id": 1,
      "type": "stream-exec-table-source-scan_1",
      "scanTableSource": {
        "table": {
          "identifier": "`default_catalog`.`default_database`.`orders`",
          "resolvedTable": {
            "schema": {
              "columns": [
                { "name": "auction", "dataType": "BIGINT" },
                { "name": "bidder", "dataType": "BIGINT" },
                { "name": "price", "dataType": "INT" }
              ]
            }
          }
        }
      },
      "outputType": "ROW<`auction` BIGINT, `bidder` BIGINT, `price` INT>"
    },
    {
      "id": 2,
      "type": "stream-exec-calc_1",
      "projection": [
        { "kind": "INPUT_REF", "inputIndex": 0, "type": "BIGINT" },
        {
          "kind": "CALL",
          "internalName": "$+$1",
          "operands": [
            { "kind": "INPUT_REF", "inputIndex": 2, "type": "INT" },
            { "kind": "LITERAL", "value": 1, "type": "INT NOT NULL" }
          ],
          "type": "INT"
        }
      ],
      "condition": {
        "kind": "CALL",
        "internalName": "$=$1",
        "operands": [
          { "kind": "INPUT_REF", "inputIndex": 1, "type": "BIGINT" },
          { "kind": "LITERAL", "value": 3, "type": "BIGINT NOT NULL" }
        ],
        "type": "BOOLEAN"
      }
    },
    {
      "id": 3,
      "type": "stream-exec-sink_1",
      "targetColumns": [ [ 0 ], [ 1 ] ],
      "inputChangelogMode": [ "INSERT" ],
      "inputProperties": [
        {
          "requiredDistribution": { "type": "UNKNOWN" },
          "damBehavior": "PIPELINED",
          "priority": 0
        }
      ]
    }
  ],
  "edges": [
    {
      "source": 1,
      "target": 2,
      "shuffle": { "type": "FORWARD" },
      "shuffleMode": "PIPELINED"
    },
    {
      "source": 2,
      "target": 3,
      "shuffle": { "type": "FORWARD" },
      "shuffleMode": "PIPELINED"
    }
  ]
}
```

对着 01/02 篇的知识逐行读这份 JSON（每行都是旧相识）：

| JSON 字段 | 是什么 | 来自哪篇 |
| --- | --- | --- |
| `type` 节点名 | `@ExecNodeMetadata` 注册的类型名（`_1` 是版本号，serde[3] 兼容用） | 本篇 §3 |
| `targetColumns : [[0],[1]]` | INSERT 列清单的列下标——**01 篇 ④ `convertSqlInsert` 算的 columnIndices 一路传到了这里** | 01 篇 §4.3 |
| `inputChangelogMode : ["INSERT"]` | changelog trait 落进 JSON——**02 篇 ⑥-4 物理改写推导的 changelog 在这里固化为边属性** | 02 篇 §2④ |
| `projection`/`condition` | RexNode 的 JSON 形态（`INPUT_REF`/`CALL`/`LITERAL`）——01 篇 §4.3 "列名变序号"的持久化版本 | 01 篇 §4.3 |
| `inputProperties` 三件套 | 每个输入的运行时约束（分布/DAM 行为/优先级） | 本篇 §3.2 |
| `edges.shuffle` | 数据交换方式（FORWARD = 同链直传） | 本篇 §3.2 |

**这份 JSON 就是全库前两篇知识的"压缩包"**——一张图把 ①~④ 的每个决定都显影出来。

### 2.2 三个变身步骤

**⑦ 生成（translateToExecNodeGraph）**：`ExecNodeGraphGenerator`（exec/ExecNodeGraphGenerator.java:43）递归遍历物理树，对每个节点调它**自带**的 `translateToExecNode()`（02 篇 §4.1 埋的钩子），同时建边：

```
StreamPhysicalCalc       → StreamExecCalc(id=2, projection=[RexNode...], condition=[RexNode...])
StreamPhysicalTableSourceScan → StreamExecTableSourceScan(id=1, scanTableSource=Spec...)
StreamPhysicalSink       → StreamExecSink(id=3, targetColumns=[[0],[1]], inputChangelogMode=[INSERT])
```

注意自带的 changelog mode 变成了 sink 的**输入约束**（`inputChangelogMode`）——trait 从"节点声明"变成"边属性"。

**图后处理**：`PlannerBase` 按序跑 processor（`exec/processor/`），本例单链无合并空间、全部静默通过：

| Processor | 作用 |
| --- | --- |
| `MultipleInputNodeCreationProcessor` | 以 join 这类多输入节点为根，把它上游可合并的节点与根打包成一个 `StreamExecMultipleInput` 算子（数据源节点与 Exchange 节点不参与合并） |
| `DeadlockBreakupProcessor` | 检测 pipeline 死锁（Blocking 边依赖环）并插入 blocking exchange 打破 |
| `ForwardHashExchangeProcessor` | Forward 与 hash 交换冲突修复 |
| `DynamicFilteringDependencyProcessor` | 动态过滤依赖的边语义处理 |

进阶示例（接 02 篇 §2.4 的两 sink 语句集）：遇到 join 这类有多个输入的节点时，`MultipleInputNodeCreationProcessor` 会以它为根，把上游**可以合并的节点**和根一起打包成一个 `StreamExecMultipleInput` 算子——算子内部直接传递数据，减少算子数量。有两条硬性限制：数据源节点和 Exchange 节点都不能被合并进去，所以需要按 key 做 hash shuffle 的输入仍然经过 Exchange，留在算子之外。批模式另有 `DeadlockBreakupProcessor`，负责打破阻塞式数据交换之间互相等待形成的 pipeline 死锁。

**⑧ 翻译（translateToPlan）**：`ExecNodeTranslator` 逐节点调 `translateToPlanInternal`（普通节点 1:1，Union 等多输入节点 1:N），产出 Transformation：

```
SinkTransformation(name="sink_q")
+- OneInputTransformation(name="calc")
   +- SourceTransformation(name="orders")（datagen）
```

产出 `Transformation<RowData>` DAG 注册进 `StreamExecutionEnvironment`，由 `executor.createPipeline` 生成 StreamGraph（StreamPlanner.scala:233）。**这一步里发生 codegen**——`StreamExecCalc.translateToPlanInternal` 用 Janino 编译投影/条件表达式成字节码，包进 `OneInputTransformation` 的算子工厂。至此编译链走完，剩下的是 StreamGraph → JobGraph → 提交（运行期，00 篇 §4）。



## 3. ExecNode 是什么：动机与体系

Calcite 的 `StreamPhysicalXxx` 是**查询语义**的终点，但不是**运行时**的起点。中间插入这一层，动机有三个（每个都对应前两篇见过的限制）：

1. **表达运行时算子所需信息**：物理 rel 是纯代数对象（trait 声明"我要求什么"），但运行时需要**非代数**信息：InputProperty（输入怎么喂数据）、StateMetadata（状态描述）、动态表 spec（source/sink 怎么重建）。
2. **可持久化**：ExecNode 图序列化成稳定的 JSON（§2.1 真机所见），支持"编译一次，多处执行"——Calcite RelNode 带闭包和上下文，序列化不了。
3. **可后处理**：图级 processor（多输入合并、死锁消除）在 ExecNode 图上做——既不能在 Calcite 优化器做（它只认代数），也不能在 Transformation 上做（已经绑定运行时算子，改不动了）。

这三类非代数信息各自包含什么（字段名以 Flink 1.19 源码为准）：

- **InputProperty——这一路输入怎样喂数据**：节点的每一路输入挂一个，有三个属性：要求的数据分布、输入记录如何触发输出、读取优先级。各属性的取值见 §3.2。
- **StateMetadata——状态描述**：有状态的节点用它描述自己用到的状态；会产生双输入或多输入算子的节点，每一路输入各有一条。它有三个属性：`stateIndex` 表示这是第几路输入的状态（从 0 开始）；`stateName` 是状态的名称，如 `join-left-state`、`deduplicate-state`，用来标识不同的状态；`stateTtl` 是状态的保留时间。
- **动态表 spec——source / sink 怎样重建**：source 和 sink 节点保存的不是连接器对象本身，而是 `DynamicTableSourceSpec` 或 `DynamicTableSinkSpec`，恢复计划时据此重新创建 source 或 sink。spec 里有两部分：一是解析后的表定义（表名、列结构、连接器选项等），二是下推给连接器的能力列表——source 侧如过滤下推、分区下推、列裁剪、watermark 下推，sink 侧如分区写入、覆盖写。sink 的 spec 还带有目标列下标，就是 §2.1 JSON 里的 `targetColumns`。

与前两篇的分工：

| 层 | 归属 | 携带 |
|---|---|---|
| `StreamPhysical*` | Calcite 世界（02 篇） | 代数 + trait 声明 |
| `StreamExec*` | **Flink 自己的计划模型**（本篇） | 纯计划信息：输入约束、表达式、状态描述、表 spec——**无 Calcite 运行时依赖** |
| `Transformation` | Flink 运行时世界 | 算子实例 + codegen 产物 |

〔图形｜类图：ExecNode 体系（接口/基类/边/图/serde，流批两分支）——人类可视化版见 site/html/imgs/03-ExecNode类图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

### 3.1 节点：一个 ExecNode 由哪几部分组成

ExecNodeGraph 由点和边组成：点是 ExecNode（本小节），边是 ExecEdge 以及挂在边上的输入属性（下一小节）。

一个 ExecNode 可以按"它要回答的问题"拆成六部分：

| 要回答的问题 | 由什么承载 | 对应的方法或字段 |
|---|---|---|
| 我是谁 | 节点 id、类型名 | `getId()`；注解 `@ExecNodeMetadata` 中的 `name` 与 `version`，即 §2.1 JSON 里的 `type` |
| 我要计算什么 | 各节点自己的字段，例如 Calc 的 `projection`、`condition` | 各子类自己定义的字段 |
| 我的数据从哪里来、有什么要求 | 输入边的列表，以及每一路输入的要求 | 输入边列表与 `getInputProperties()`，见 §3.2 |
| 我怎样变成运行时算子 | 翻译方法 | `translateToPlanInternal()`，⑧ 的入口 |
| 我使用什么配置和状态 | 节点级配置、状态描述列表 | `ExecNodeConfig`、`StateMetadata` 列表 |
| 我怎样展示和保存 | 描述文字、类型元数据 | `getDescription()`（explain 用）；serde 通过 `@ExecNodeMetadata` 完成节点类型注册 |

接口、基类与子类三者各有分工：接口 `ExecNode<T>` 规定节点必须提供上述方法；基类 `ExecNodeBase` 实现所有节点共有的部分，持有输入边列表、节点级配置和状态描述列表；各个 `StreamExecXxx` 子类只添加自己的计算字段和翻译方法。节点的 id 在图内唯一，编译计划下是**稳定 id**（跨执行复用、缓存 key）。

### 3.2 边：ExecEdge 与 InputProperty

点讲完，讲边。这里有两个对象，分工不同：**ExecEdge 回答"谁连到谁、数据怎样交换"**，描述图上的结构；**InputProperty 回答"接收节点对这一路输入有什么要求"**，是挂在接收节点上的约束。

ExecEdge 保存四个字段：

| 字段 | 含义 |
|---|---|
| `source` | 输出数据的一方（上游节点） |
| `target` | 接收数据的一方（下游节点） |
| `shuffle` | 数据在这一路上的分发方式，如 FORWARD（直传）、HASH（按指定列哈希分发）、BROADCAST（广播） |
| `exchangeMode` | 数据交换模式，如 PIPELINED（逐条流水传输）、BATCH（攒批后传输） |

InputProperty 挂在接收节点上，每一路输入对应一个，包含三个属性（InputProperty.java:81-107）：

| 字段 | 取值 | 语义 |
|---|---|---|
| `requiredDistribution` | ANY / HASH / BROADCAST / SINGLETON / UNKNOWN | 读取这一路输入时要求的数据分布：ANY 不作要求；HASH 按指定的列哈希分发（带 keys）；BROADCAST 广播到每个实例；SINGLETON 只在单个实例上；UNKNOWN 尚未确定 |
| `damBehavior` | PIPELINED / END_INPUT / BLOCKING | 输入记录怎样触发本节点的输出：PIPELINED 来一条记录就可能触发输出；END_INPUT 只有上游结束（最后一条记录）才触发输出；BLOCKING 输入记录本身不触发输出，要等这一路输入全部到齐——**死锁检测与多输入合并的依据** |
| `priority` | int | 这一路输入的读取优先级：数值越小越优先，数值相同则优先级相同 |
两者的关系：接收节点的第几路输入，就对应第几个 InputProperty。属性提出的是"要求"，边上的 `shuffle` 则是满足这个要求的具体方式。

真机对照（§2.1 JSON）：sink 的 `inputProperties = [{requiredDistribution: UNKNOWN, damBehavior: PIPELINED, priority: 0}]`，边 `shuffle: FORWARD, shuffleMode: PIPELINED`——单链直传的平凡形态。

## 4. 计划持久化：JSON Plan

### 4.1 API 面（flink-table-api-java）

```
TableEnvironment
├── compilePlanSql(String): CompiledPlan        // 编译 INSERT → CompiledPlan
├── loadPlan(PlanReference): CompiledPlan        // 从 JSON（String/File）恢复
└── CompiledPlan#execute()                        // 执行（可多次）
```

- `compilePlanSql` 只接受**单条 INSERT**（"compilePlanSql() only accepts a single SQL statement of type INSERT"，TableEnvironmentImpl.java:765）——查询/DQL 走 `PlanCacheManager` 的内部缓存路径
- `CompiledPlan#execute()` 从 ⑦ 之后继续，**跳过 parse/validate/optimize**（01/02 篇的全部工作）
- `executeSql` 时按 SQL 文本 + 配置自动缓存（`PlanCacheManager` + `CachedPlan`）

### 4.2 serde 体系（exec/serde/，47 个类）

按职责分五组：图骨架（`JsonPlanGraph/Edge/Node`）、节点/边属性（`InputPropertyJson*`、`ChangelogModeJson*`）、动态表 spec（`ContextResolvedTableJson*`——表名 + catalog 对象引用 + schema）、表达式/类型（`RexNodeJson*`、`LogicalTypeJson*`）、类型解析（`ExecNodeTypeIdResolver`——节点类型名 ↔ id 的稳定映射，向前/向后兼容的保证）。

真机 JSON 的结构标注见 §2.1。

### 4.3 稳定性与约束（使用须知）

1. **版本绑定**：JSON 标记 `flinkVersion`，**跨大版本不保证兼容**（id resolver 只保证同版本内稳定）
2. **不可包含运行态**：serde 只存"纯计划信息"；敏感配置（密码类）被 `ConfigurationJsonSerializerFilter` 过滤
3. **表必须仍存在**：加载时按 identifier 重新 resolve catalog——schema 变了会在加载/执行时报错（不静默错算）
4. **UDF 约束**（RexNodeJsonSerializer.java:398-437）：legacy 函数定义不可序列化（直接抛错）；内联 UDF 按类名（要求无参构造可重建）；临时/永久函数按 catalog 标识——执行时依赖会话函数环境仍存在
5. **编译即固化**：执行时不会因统计变化重优化（批 CBO 统计在编译期定型）

## 5. 排查与调试

- **`EXPLAIN` 的 Execution 段**：Transformation 级视图（含 `Reused` 标注），与 §2.1 的 JSON 互补
- **Plan JSON 人工检视**：`compilePlanSql(sql).writeToFile(path)` 后直接读——关注 `type`、`edges` 的 `shuffle/shuffleMode`、`inputChangelogMode`
- **多输入/chain 问题**：查 processor 是否介入（`StreamExecMultipleInput` 在 explain 中是嵌套结构）
- **状态量评估**：`StateMetadata` 出现在 explain 与 JSON 中
- **plan 缓存**：以 SQL + 配置为 key；`SET` 改动换 key 重编译

扩展点：新 ExecNode 继承 `ExecNodeBase` + `StreamExecNode` + `@ExecNodeMetadata` 注册 + serde 注册（id resolver）；新 processor 实现 `ExecNodeGraphProcessor` 注入 planner。

GFV 相关排障：

| 现象 | 定位 |
|---|---|
| Web UI 出现 `gluten-calc`/`exchange-hash` | 覆盖类生效的直接证据（非优化规则变化，02 篇 §7） |
| source/sink 走了原生（explain 未见 gluten） | 工厂未认领 → 降级（§10.3，查 services 文件与 FACTORY_CLASS_NAMES） |
| jackson `ClassNotFoundException` / "Flink Table planner could not be found" | 部署层：官方 planner loader jar 没留在 `lib/`（01 篇 §6.3） |
| 数据/精度/RowKind 表现异常 | 映射载体层（04/05/06 篇 GFV 节） |

## 6. 本篇小结

- ExecNode = "物理 rel 的运行时形态 + 可序列化载体"：生成（⑦）→ 图后处理 → 翻译（⑧）→ Transformation → StreamGraph
- **InputProperty/changelog/targetColumns 在这一层物化**——真机 JSON 是前两篇所有决定的显影底片
- 多输入合并/死锁消除发生在本层而非 Calcite 优化器——排障别去 02 篇翻规则
- JSON plan：编译一次多次执行；受版本绑定、表存在性、纯计划信息三重约束；只支持 INSERT

## 7. GFV 接入点：核心接管点

GFV 对 Flink 的替换恰好落在 ExecNode 体系的**出口**（`translateToPlanInternal`）、**source/sink 两端**与 JobGraph 生成之后——01 篇 §8 的类加载 shadow 机制在此兑现。

### 7.1 覆盖类清单（15 个）

`gluten-flink/planner/.../plan/nodes/exec/` 下与 Flink 原包同名，已核实 14 个 `stream/` + 1 个 `common/`：

| 覆盖类 | 产出的 velox4j 计划节点 | 替换掉的 Flink 原生行为 |
|---|---|---|
| `StreamExecCalc` | `FilterNode` + `ProjectNode`（C++ 侧融合为 FilterProject） | Janino codegen 的 Calc 算子 → `GlutenOneInputOperator`（"gluten-calc"） |
| `StreamExecGroupAggregate` | `GroupAggregationNode` | 聚合 codegen → velox 聚合 |
| `StreamExecLocal/Global/WindowAggregate` | `StreamWindowAggregationNode` 等窗口系节点 | 窗口聚合 codegen → velox 窗口算子 |
| `StreamExecJoin` / `StreamExecWindowJoin` | `NestedLoopJoinNode` + `StreamJoinNode` 等 | join codegen → velox join |
| `StreamExecRank` | `StreamRankNode`/`StreamTopNNode` | rank codegen → velox TopN |
| `StreamExecDeduplicate` 系 | `DeduplicateNode` | 去重算子 → velox 去重 |
| `StreamExecExchange` | hash 分区以 `HashPartitionFunctionSpec` 表达 | Transformation 名 "exchange-hash" |
| `StreamExecWatermarkAssigner` | `WatermarkAssignerNode` | 水位线生成挪到 C++ 侧 |
| `StreamExecTableSourceScan` | 经 source 工厂（`TableScanNode`+`NexmarkTableHandle`） | 原生 source → `GlutenStreamSource` |
| `CommonExecSink` | 经 sink 工厂（`TableWriteNode`） | 原生 sink → C++ sink |

覆盖类与原类**逐字段一致**（构造器、`@ExecNodeMetadata`——注解里的 `name` 与 Flink 原类相同，这是 JSON plan 兼容的关键，§7.3），改动集中在 `translateToPlanInternal`，以 `// --- Begin Gluten-specific code changes ---` 标记。

### 7.2 改写套路（以 `StreamExecCalc` 为样板）

五步固定动作：

```
① inputEdge.translateToPlan(planner)     递归翻译上游（固定开头——保证可组链）
② 类型/表达式转换                        LogicalTypeConverter.toVLType / RexNodeConverter.toTypedExpr
③ 构造 PlanNode 子树                     source 位放 EmptyNode 占位（核心设计，下文）
④ 包进 GlutenOneInputOperator           此刻只持有计划，无任何 JNI 动作
⑤ createOneInputTransformation          挂进 StreamGraph，算子名 gluten-calc
```

**EmptyNode 占位设计**（③的核心，理解 GFV 组链的关键）：每个 gluten 算子只描述"自己这段"计算，**不引用上游计划**——上游可能是原生算子，也可能是别的 gluten 任务；运行时 `open()` 里占位被换成 `ExternalStream` 扫描节点，数据由 Flink 侧从共享 `BlockingQueue` 喂入。这样每个 Transformation 都是**独立自洽的计划片段**，可自由组链。

### 7.3 source/sink 两端支线与持久化兼容

两端与外部系统对接，走**"先原生、再整体换掉"**：

1. 覆盖类先走原生：`StreamExecTableSourceScan` 先 `super.translateToPlanInternal` 生成原生 SourceTransformation；`CommonExecSink` 尾部先走原生 `applySinkProvider`（**保留 04 篇的 changelog 协商结果**）；
2. 汇到 `VeloxSourceSinkFactory.buildSource/buildSink`：ServiceLoader 发现（META-INF/services，8 个工厂）→ 未命中再按硬编码 `FACTORY_CLASS_NAMES` 反射加载（7 个）逐个 match；
3. 工厂接手：反射取原生配置 → 造 `TableScanNode`/`TableWriteNode` → 包 `GlutenStreamSource` → 换回 Transformation（名字/并行度/有界性沿用原生那份）；
4. **无人认领 → 降级**：直接返回原生 Transformation + warn，查询照跑。对比 06 篇表达式映射的"无兜底直接报错"——两端语义相反，排障预期不同。
- **JSON plan 格式不变**：覆盖类声明面与原类一致（§7.1），ExecNode serde 照常反序列化，§7 的 `compilePlanSql`/`loadPlan`/plan cache 语义全部保留；
- **velox 计划树不进 JSON**：`PlanNode` 子树是翻译期由 ExecNode 持有的 RexNode 现算的产物，不随 ExecNodeGraph 序列化；JSON plan 恢复后重走一遍 §7.2 的翻译即可；
- **新增 ExecNode 的接入清单**：同包路径放覆盖类（无需注册）→ 注解与原类完全一致（否则 JSON 计划加载期就起不来）→ 换掉 §7.2 ③ 的计划子树为有对应能力的 velox4j 节点 → source/sink 类另需工厂（两处注册，不注册的后果只是静默降级）。

### 7.4 运行时延伸（TaskManager 侧，概览）

〔图形｜序列图：gluten 算子的运行时主循环（Task → GlutenOneInputOperator → velox4j JNI → C++ StatefulTask）——人类可视化版见 site/html/imgs/03-GFV运行时序列图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

- **JobGraph**：runtime 侧 shadow 的 `StreamGraphTranslator`/`TaskManagerRunner`（外层 classpath 前置生效）把 JobGraph 生成改走 `OffloadedJobGraphGenerator`。硬约束：**一个链切片只允许一个 gluten 算子**（每个 gluten 算子独立持有自己的 velox 任务）；§5 的 MultipleInput 合并在 GFV 路径下受限于此约束；
- **执行**：`open()` 即 `StatefulQueryExecutor` → `StatefulTask`（继承 `exec::Task`，固定 `kSerial` 单线程拉取式）→ `StatefulPlanner::plan` 把 `StatefulPlanNode` 树翻译成 velox 算子链；
- **状态/checkpoint**：velox stateful 扩展经 `StreamOperatorStateHandler` 走 **Flink 同款状态后端**（heap 显式快照；RocksDB 直接读写 Flink 实例）——GFV 换的是计算面，状态面仍与 Flink 生态对齐。

## 附录

### 附录 A：名词解释

正文右上角标对应本节条目（按首现顺序编号）。

**[1] DAG（有向无环图）**：节点 + 有方向的边、沿边走不回头。优化与 ExecNode 层内部的表达比"树"更一般——多 sink 共享子查询或一个节点多下游时，树退化为 DAG；本篇的图处理（多输入合并/死锁消除）作用在 DAG 上。

**[2] codegen（代码生成）**：把计划里的表达式在**编译期**直接生成 Java 字节码（Flink 用 Janino 编译器），运行时按字节码执行——比"每行数据解释执行表达式树"快一个量级。发生在 ⑧ 的 translateToPlanInternal 里（§6）。

**[3] serde（序列化/反序列化）**：serialize/deserialize 的合成缩写，工程圈惯用语。本篇 exec/serde/ 包负责把 ExecNodeGraph 与 JSON 互转（§7）——计划持久化的全部基础。

**[4] 编译计划（CompiledPlan）**：把一条 `INSERT` 语句"只编译、不执行"得到的产物——优化完成后得到的 ExecNodeGraph 被序列化成 JSON 保存下来（`compilePlanSql`，SQL 写法是 `COMPILE PLAN FOR …`），之后可以反复执行（`CompiledPlan#execute()`），执行时跳过 parse、validate、optimize，直接从 ExecNodeGraph 往下走。因为计划要落盘并在以后恢复，这条路径下 ExecNode 带稳定 id。目前只支持单条 `INSERT INTO`，批模式不支持。本篇用它拿到 ExecNode 的真实样子（§2.1）并讲解计划持久化（§4）；与之相对的是普通执行（[5]）。

**[5] 普通执行**：平时运行 `INSERT` 语句的方式——调用 `executeSql`（多个 sink 用 `StatementSet#execute`）后，一次走完 parse → validate → optimize → 翻译 → 提交作业；计划只在内存里存在这一次，不落盘，也不能留到下次复用。代码上是 `PlannerBase#translate`（`isCompiled=false`）这条分支（§1）。

**[6] 代数对象**：只用关系代数描述"做什么运算"的对象，例如"把这两列相加""按某一列过滤"。它只描述运算本身和输入输出的列结构，不涉及数据怎样到达、状态怎样保存、表怎样连接这些运行细节。本篇里 `StreamPhysicalCalc` 的 `projection`、`condition` 就是代数内容。

**[7] 非代数信息**：关系代数之外、算子在运行时必须知道的信息。本篇讲了三种：这一路输入要求的数据怎样分发和读取（InputProperty）、算子用到的状态有哪些、保留多久（StateMetadata）、source 和 sink 怎样根据表定义重建（动态表 spec）。物理 rel 只能通过 trait 间接声明其中一部分，ExecNode 把它们记录为节点的明确字段。

### 附录 B：源码索引

| 组件 | 路径（相对 `flink-table/`） |
|---|---|
| ExecNode 接口/基类/图 | `flink-table-planner/.../plan/nodes/exec/{ExecNode,ExecNodeBase,ExecNodeGraph,ExecNodeGraphGenerator}.java` |
| 边/输入属性 | `.../exec/{ExecEdge,InputProperty}.java` |
| 图处理器 | `.../exec/processor/` |
| serde（JSON plan） | `.../exec/serde/` |
| 编译计划 API | `flink-table-api-java/.../internal/{CompiledPlanImpl,PlanCacheManager,CachedPlan,DQLCachedPlan}.java` |
| planner 隔离 | `flink-table-planner-loader/.../loader/` |
| 生成/翻译调度 | `flink-table-planner/.../delegation/PlannerBase.scala`（translateToExecNodeGraph/translateToPlan） |

GFV 相关（各仓内相对路径；仓库基线见篇头）：

| 对象 | 位置 |
|---|---|
| ExecNode 覆盖类（15 个） | `gluten-flink/planner/.../plan/nodes/exec/{stream,common}/` |
| source/sink 分派 | `gluten-flink/runtime/.../velox/VeloxSourceSinkFactory.java`（工厂在 planner 模块） |
| 运行时算子壳 | `gluten-flink/runtime/.../operators/`（GlutenOneInputOperator 等） |
| JobGraph 生成 | `gluten-flink/runtime/.../client/OffloadedJobGraphGenerator.java`（shadow：`org/apache/flink/client/StreamGraphTranslator.java`） |
| velox4j 计划模型/serde | `velox4j/src/main/java/io/github/zhztheplayer/velox4j/{plan,expression,serde,serializable}/` |
| C++ stateful 执行 | `velox/velox/experimental/stateful/` |
| 部署物 | `/opt/flink/bin/config.sh`（GLUTEN_JAR 行）、`/opt/flink/gluten_lib/`、`/opt/flink/lib/` |
