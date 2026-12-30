> **AI 纯文本版说明**：本文件面向 AI 阅读——不含图片与交互内容；图形位置以〔图形｜…〕指针标注（要点已包含在上下文文字中），交互组件已线性化为文字步骤。人类可视化版本（图形 + 交互）见同章节 `site/` 目录。

# Flink SQL 编译与计划生成（四）：Changelog 推导与 Sink 协商

> 源码基线：apache/flink @ `46cbe8bc9d9`（github.com/apache/flink，Flink 1.19-SNAPSHOT）；真机验证：/opt/flink 1.19.2。
> 核心文件：`FlinkChangelogModeInferenceProgram.scala`、`CommonExecSink.java`、`ChangelogMode.java`。
> 前置阅读：00 篇《总览》、02 篇（本篇发生在 02 篇 ⑥-4 物理改写内部）、03 篇（协商结果在 ExecNode/JSON plan 的显影）。

## 1. Changelog 是什么

本篇是一个专题，不沿用前三章的贯穿示例。先建立三个概念：行类型、变更模式、三种常用模式。

### 1.1 四种行类型

动态表每次发生变化，都会在 changelog 流上发出一行带标记的数据。这个标记就是行类型 `RowKind`（`org.apache.flink.types.RowKind`），共有四种：

| RowKind | 简写 | 含义 |
|---|---|---|
| `INSERT` | `+I` | 新增一行 |
| `UPDATE_BEFORE` | `-U` | 某一行即将被更新，这是它更新前的旧值 |
| `UPDATE_AFTER` | `+U` | 某一行更新后的新值 |
| `DELETE` | `-D` | 删除一行 |

一次更新在流上有两种表达方式：先发 `-U` 再发 `+U`，即撤回旧值再发出新值；或者只发 `+U`，由下游按 key 直接覆盖旧值。

### 1.2 ChangelogMode：包含哪些行类型

`ChangelogMode`（`flink-table-common/.../connector/ChangelogMode.java`）是一组行类型的集合，用来描述"这条数据流上会出现哪些行类型"。数据源和 sink 都用它来声明自己产出或接受的内容。源码提供了三个常用的构造方法，对应三种常用模式：

| 模式 | 构造方法 | 包含的行类型 | 含义 | 典型场景 |
|---|---|---|---|---|
| 追加流（append-only） | `insertOnly()` | `+I` | 只新增，不修改已有的行 | 不含聚合和 join 的查询；窗口表值函数聚合的输出 |
| upsert 流 | `upsert()` | `+I`、`+U`、`-D` | 按 key 做幂等更新：收到 `+U` 就覆盖同 key 的旧行，所以不需要 `-U` | 声明了主键的 Kafka upsert sink；聚合结果只保留 `+U` 时 |
| 回撤流（retract） | `all()` | `+I`、`-U`、`+U`、`-D` | 完整表达每一次变化：更新前先撤回旧值 | CDC 数据源产生的变更流；需要完整回撤语义的 sink |

其中 `upsert()` 的源码注释说明它"描述按 key 的幂等更新，因此不包含 UPDATE_BEFORE"，这正是它不需要 `-U` 的原因。

### 1.3 谁产出什么、谁接受什么

changelog 流的两端各有自己的声明方式：

| 端 | 声明方式 | 位置 |
|---|---|---|
| 数据源（产出） | `ScanTableSource#getChangelogMode` | table-common `connector/source/ScanTableSource.java` |
| 查询中的各个算子（改变） | 聚合、join、去重等算子会改变流上的行类型 | 见下表 |
| sink（接受） | `DynamicTableSink#getChangelogMode(ChangelogMode requested)` | table-common `connector/DynamicTableSink.java` |

各算子对 changelog 的影响（排障时反推也用这张表）：

| 节点 | 产出 |
|---|---|
| source scan | = `ScanTableSource#getChangelogMode`（CDC source 可声明含更新） |
| **聚合** | I,-U,+U,D（retract）；或 upsert 形态 [I,UA] |
| 窗口聚合（TVF） | [I]——窗口关了才发，天然 append-only |
| join | 两侧模式合并（任意侧含更新则结果含更新） |
| interval join | 可保持 upsert 语义（有界删除） |
| lookup join | 事实侧透传（维表不产生更新） |
| deduplicate（Top-1） | first/last row → [I,+U]（upsert）或 [I,-U,+U] |
| calc / filter | **透传**（真机查询 A/B 均可见） |
| union | 所有输入模式并集 |
| rank | retract，带 RankProcessStrategy |
| sink | [NONE]（消费终点） |

有了这三张表，"协商"要做的事就很简单：比较查询这一侧最终产出的模式与 sink 那一侧接受的模式，两者一致就直接对接，不一致就要修正或者报错。

## 2. 协商：sink 的要求怎样传到查询

### 2.1 协商在哪里发生、解决什么问题

| | 内容 |
|---|---|
| 位置 | **不是独立 phase**——在 02 篇 `physical_rewrite` 内部执行（FlinkStreamProgram.scala:285-306），作用在物理 RelNode 上 |
| 目的 | 确定查询的数据流上会出现哪些行类型，并让"查询能产出的"与"sink 能接受的"协商一致 |
| 结果 | 每个物理节点带有 changelog trait；协商不一致时**插入修正算子**（如 `DropUpdateBefore`）或**报错** |

一句话心智模型：**每个节点既是"客户"（向上游提出要求）又是"供货方"（声明自己产出什么）**——整条计划从 sink 到数据源做一轮"协商"。

### 2.2 两个 trait 与两条 visitor

协商由 `FlinkChangelogModeInferenceProgram.scala` 实现（头注释的定位是 "An optimize program to infer ChangelogMode for every physical node"）。它的做法是：给每个物理节点带上两个 trait，再用两条 visitor 从 sink 出发把要求逐个节点传递下去。

**两个 trait 属于谁。** 它们都是**计划中每个物理节点**的属性，描述这个节点输出的数据流是什么样的，对应两个维度：

| trait | 回答的问题 | 取值 | 举例 |
|---|---|---|---|
| `ModifyKindSetTrait` | 输出中包含哪些**种类**的变更 | I、U、D 的子集 | 纯过滤的查询只有 I；聚合的结果包含 I 和 U |
| `UpdateKindTrait` | 更新采用哪种**形态** | NONE：没有更新；ONLY_UPDATE_AFTER：只有 +U；BEFORE_AND_AFTER：-U 和 +U 成对出现 | 同样是聚合，可以只发 +U，也可以 -U 和 +U 都发 |

第一个维度回答"有没有更新"，第二个维度回答"更新是什么样子"。节点不产生更新时，第二个 trait 为 NONE。

**两条 visitor 是什么。** visitor（访问者）指一个沿着计划树逐个节点走一遍、对每个节点做处理的对象。两条 visitor 携带的要求不同，所以分成两轮执行：

| | 第一条：`SatisfyModifyKindSetTraitVisitor` | 第二条：`SatisfyUpdateKindTraitVisitor` |
|---|---|---|
| 向下传递的要求 | 变更的种类（I / U / D） | 更新的形态（是否带 -U） |
| 起点 | sink：先算出查询的默认模式，再由 `sink.getChangelogMode` 得到 sink 接受的种类（程序 :48 发起，:127 得到起点） | sink：根据 sink 接受的形态，以及 sink 主键与查询的 upsert key 的比较结果得到（:72 发起，:812-848） |
| 走到每个节点时做什么 | 比较该节点产出的种类与上层要求的种类；不满足就报错，并点名该节点（:394-412）；走到数据源时对照 `ScanTableSource#getChangelogMode`（:333） | 要求只保留 +U 时，节点能自行不发 -U 就直接照办；不能就插入 `DropUpdateBefore`（:691） |
| 结果记录在哪里 | 写在节点的 `ModifyKindSetTrait` 上 | 写在节点的 `UpdateKindTrait` 上 |

两条 visitor 都从 sink 走向数据源。之所以需要两条，是因为种类和形态是两个独立的维度：种类不匹配会直接报错，形态不匹配则可以修正，两者的处理方式不同。

**与协商的关系。** 协商就是比较"sink 的要求"和"查询中每个节点能提供的内容"，这两条 visitor 正是完成比较的方式：它们把 sink 的要求逐个节点向下传递，每到一处就比较一次。其中"要求"由上层节点传下来，是 visitor 的参数；"能力"由节点自己声明，记录在它的 trait 上。这就是 2.1 节所说的"每个节点既是客户又是供货方"。`EXPLAIN CHANGELOG_MODE` 输出中每个算子后面的 `changelogMode=[I,UA]` 之类的标记，就是 visitor 走完后留在节点上的 trait。

**用附录 C 的查询 B 举例。** 查询 B 按 `auction` 聚合，计划自上而下是 sink、聚合、Exchange、Calc、扫描。

- **第一轮（种类）**：聚合会产生更新，所以查询产出的种类是 I 和 U。如果 sink 是接受 upsert 流的 Kafka sink，它接受 I、U、D，种类在它的接受范围之内，第一轮通过。于是扫描和 Calc 标为 [I]，聚合标为 [I, U]。如果换成只接受 I 的 filesystem sink，第一轮走到聚合节点时就会发现：上层只接受 I，而聚合产出 U。这时直接报错并点名 `GroupAggregate`，即附录 C 中查询 B′ 的报错。
- **第二轮（形态）**：sink 接受更新但不需要 -U，并且查询的 upsert key（`auction`）与 sink 的主键相等，于是 sink 要求只保留 +U。这个要求传到聚合节点，聚合节点可以只发 +U，最终标为 [I, UA]，即附录 C 中的真机输出。如果把 sink 换成需要完整回撤流的 sink，第二轮的要求变为带 -U，聚合节点会把 -U 和 +U 都发出来，标记变为 [I, UB, UA]。

### 2.3 决策流

决策流程分为两轮，行级 UPDATE / DELETE 则是另一条独立的分支：

〔图形｜决策流：第 1 轮确定变更种类，第 2 轮确定更新形态；行级分支单独处理——人类可视化版见 site/html/imgs/04-changelog协商决策流.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

- **第 1 轮：确定变更的种类**（I / U / D）。先由查询给出默认模式，sink 再表态自己接受哪些种类，然后把这个要求逐个节点向下传递。每个节点产出的种类都必须在 sink 接受的范围之内，否则报错，并点名产出该变更的节点。
- **第 2 轮：确定更新的形态**（是否带 -U）。查询有更新时进行。如果 sink 接受更新但不需要 -U，再比较 sink 声明的主键与查询的 upsert key：相等则要求只保留 +U，不相等则退回要求上游带 -U。
- **行级分支**：sink 是行级 UPDATE / DELETE 的目标时，走独立的处理流程，见下文。

**行级分支为什么独立。** 行级 UPDATE / DELETE 是直接修改表中已有数据的语句，例如 `DELETE FROM t WHERE k = 1`、`UPDATE t SET c = 5 WHERE k = 1`。数据流中没有"修改"或"删除"这样的动作，只有带行类型的行，所以 Flink 把这类语句实现成一条普通的数据流：

1. **扫描**：从表中读出满足 WHERE 条件的行；
2. **赋值**（仅 UPDATE 语句）：用一个 Calc 节点填入 SET 子句中的新值；
3. **打标记**：在 sink 前插入 `RowKindSetter` 算子，给每一行打上行类型。DELETE 语句打 `-D`，UPDATE 语句打 `+U`；
4. **写入**：由支持行级修改的 sink 在外部系统中执行真正的删除或更新。

标记的规则来自 `CommonExecSink#getTargetRowKind()`，算子由 `applyRowKindSetter` 插入。这条分支不经过上面的两轮协商，原因有四点：

| | 普通写入 | 行级 UPDATE / DELETE |
|---|---|---|
| 行类型由谁决定 | 由协商决定：查询的产出与 sink 的接受范围相互比较 | 由语句类型决定：DELETE 语句就是 `-D`，UPDATE 语句就是 `+U` |
| 查询部分产出的变更 | 聚合、join 等算子会产生更新 | 只有扫描和过滤，产出的全是 `+I` |
| sink 声明能力的方式 | `getChangelogMode`：能接受哪些变更 | `SupportsRowLevelUpdate` / `SupportsRowLevelDelete`：能执行哪些修改 |
| 处理发生的时机 | 物理改写阶段（02 篇的 ⑥-4） | 翻译阶段（⑧），此时才插入 `RowKindSetter` |

它与本篇仍有一处关联：执行 UPDATE 时，规划器同样要检查查询的 upsert key 与 sink 主键，确保打了标记的行能按 key 定位到。

图中还有一处容易误解：`ChangelogNormalize` 并不由 sink 协商插入。它在数据源扫描转换时自动包装，条件是数据源为 upsert 数据源，或者变更事件可能重复的 CDC 数据源（`StreamPhysicalTableSourceScanRule`）。

### 2.4 协商结果速查

| 查询产出 | sink 接受 | 结果 |
|---|---|---|
| `+I` | `+I`（`insertOnly()`） | 直接对接（真机记录见附录 C 查询 A） |
| 完整回撤流 | 完整回撤流（`all()`） | 直接对接 |
| 含更新或删除 | 只接受 `+I` | **报错**：`doesn't support consuming update changes`，并点名产出该变更的节点（附录 C 查询 B′） |
| 含 `-U` | upsert 流，且 sink 主键与查询的 upsert key 相等 | 要求只保留 `+U`：节点能自行不发 `-U`（如聚合）则直接对接；不能（如 CDC 数据源）则插入 `DropUpdateBefore` |
| 含更新 | upsert 流，但 sink 主键与查询的 upsert key 不相等 | 退回为要求上游带 `-U`（BEFORE_AND_AFTER）；按配置可能在 sink 内做 upsert 物化 |
| 任意 | 行级 UPDATE / DELETE 的目标 | 翻译时在 sink 前加 `RowKindSetter`，把行标记为 `-D` / `+U` |

## 3. 修正算子与 upsert key

### 3.1 修正算子

这些算子不出现在用户的 SQL 中，全部由规划器自动加入。在 EXPLAIN 结果中看到它们，就知道某处的模式需要进行转换：

| 算子 | 作用 | 代价 | 何时出现 |
|---|---|---|---|
| `StreamExecChangelogNormalize` | 把 upsert 流规整成回撤流：按 key 保存上一行，为每次更新补出 `-U` | **有状态**（状态的 key 是数据源主键，可配置 TTL） | 数据源是 upsert 数据源，或变更事件可能重复的 CDC 数据源时，在扫描节点处包装（`StreamPhysicalTableSourceScanRule`） |
| `StreamExecDropUpdateBefore` | 丢弃 `-U`，得到 `+I`、`+U`、`-D` | 无状态 | 上层要求只保留 `+U`，而节点无法自行停止产出 `-U`（如 CDC 数据源的扫描节点） |
| `upsert-materialize` | 在 sink 内按 key 物化当前行，把带回撤的输入转换成 sink 需要的 upsert 形态（CommonExecSink:100/:197，`applyUpsertMaterialize`:414） | 有状态 | 配置 `table.exec.sink.upsert-materialize` 为 FORCE；或为 AUTO 时 sink 有主键、输入含更新、且 sink 主键与查询的 upsert key 不匹配 |
| `RowKindSetter` | 把行标记为 `-D` / `+U`（`applyRowKindSetter`:423） | 无状态 | sink 是行级 UPDATE / DELETE 的目标 |

### 3.2 upsert keys：能否省掉 -U 的判断依据

`FlinkRelMetadataQuery#getUpsertKeys(rel)`（metadata 框架）回答："该子计划的输出中，哪些列集合可以**唯一决定一行**、支撑 upsert 语义"。

- 聚合：**group key 即天然 upsert key**（查询 B 的 auction）；
- 带 PK 的 CDC source scan：PK；
- calc/投影：随列映射传播；
- 普通 join/union：往往推导不出（null）→ 想 walk upsert sink 只能显式声明主键。

sink 侧的比对规则（`inferSinkRequiredTraits`，程序 :819-831）：sink 接受 upsert 且声明了主键时，查询的 upsert key 中必须**有一组与 sink 主键完全相等**；不相等时不能只保留 +U，而是退回要求上游带 -U（BEFORE_AND_AFTER），按配置还可能在 sink 内做 upsert 物化（§3.1）。这就是"Kafka upsert sink 必须在 DDL 里声明 PRIMARY KEY，且要与 group key 对齐"的编译期依据。

## 4. 排查手册

### 4.1 典型报错 → 根因

| 报错关键词 | 根因层 | 检查 |
|---|---|---|
| "doesn't support consuming update changes"（真机原文见附录 C） | sink 只收 [I] | sink 声明；换支持 retract 的 sink 或改窗口聚合 |
| "Query causes a non-deterministic update" | 非确定性守卫 | 开 mini-batch / 调整 key |
| upsert 不匹配 | upsert key 协商 | DDL PRIMARY KEY 与 group key / 源 PK 对齐 |
| explain 中出现 `ChangelogNormalize` | 数据源是 upsert 数据源，或变更事件可能重复的 CDC 数据源 | 属正常现象：它在扫描转换时自动包装（§2.3），与 sink 协商无关 |

### 4.2 定位工具

- **`EXPLAIN CHANGELOG_MODE <语句>`**（附录 C 的用法）：每个算子行尾标注 changelogMode——**自上而下读，找"模式在哪跳变"**；
- 断点：`FlinkChangelogModeInferenceProgram` 两个 visitor 入口，看 trait 变化；
- 最终裁决现场：`CommonExecSink#createSinkTransformation`（:140）与 `StreamExecSink#inputChangelogMode`（03 篇 JSON 里的 `inputChangelogMode` 字段即它的落盘）。

### 4.3 连接器实现侧要点（写 sink 的人）

- 实现 `getChangelogMode`：append 文件类 → `insertOnly()`；upsert 键值存储 → [I,+U,D]；全 retract → [I,-U,+U,D]；
- row-level 修改：声明 `SupportsRowLevelUpdate`/`SupportsDeletePushDown` 走 row-level 通路；
- source 侧**如实声明** `getChangelogMode`——提供的与要求的不符时推导程序直接抛错。

另有一条守卫：`StreamNonDeterministicUpdatePlanVisitor` 检测"非确定性更新"（同一输入两次运行产生不同更新序列——常见于无 key 的 update + 函数副作用），默认报错提示开启 mini-batch。

## 5. 本篇小结

- changelog 由四种行类型组成：`+I`、`-U`、`+U`、`-D`。常用的模式有三种：追加流（`insertOnly()`）、upsert 流（`upsert()`）、回撤流（`all()`）。
- 协商由两个 trait（ModifyKindSet 与 UpdateKind）从 sink 向数据源做两轮传播完成：第一轮确定变更的种类，第二轮确定更新的形态。它运行在 `physical_rewrite` 内部，不是独立的阶段。
- 协商的结果有四种：直接对接；报错并点名节点；插入 `DropUpdateBefore`；退回为要求上游带 `-U`。行级 UPDATE / DELETE 另走 `RowKindSetter`。
- `ChangelogNormalize` 来自数据源（upsert 数据源，或变更事件可能重复的 CDC 数据源），不是协商的结果。
- 排障主线：用 `EXPLAIN CHANGELOG_MODE` 找到模式发生变化的节点，然后检查 sink 的 `getChangelogMode`，再检查 upsert key 与 sink 主键是否匹配。

## 6. GFV 接入点：推导不参与，RowKind 换载体

GFV **不参与 changelog 推导与 sink 协商**——本篇全流程（推导程序、trait、upsert keys 协商、修正算子插入）都发生在物理 rel 层，早于 GFV 的接管点，全部在官方 planner jar 内完成。三仓只做两件事：

| 事项 | 事实 |
|---|---|
| 协商结果保留 | `CommonExecSink` 覆盖类前段照走原生 `applySinkProvider`（含本篇 §3.1 的 upsert-materialize/RowKindSetter 判定），拿到最终 sink Transformation 后才交 `VeloxSourceSinkFactory.buildSink` 分派（03 篇 §7.3）——**changelog 语义决策与原生完全一致** |
| RowKind 换载体 | `FlinkRowToVLVectorConvertor`（gluten runtime）把每行 RowData 转 Arrow RowVector 时**尾部补一列 TINYINT `$row_kind`**（源码注释明示与 C++ `velox/experimental/stateful/RowKind.h` 的 `kRowKindColumnName` 对应）——+I/-U/+U/-D 随数据进 velox，输出侧再还原 |

即本篇的推导结论以"数据自带行种类标记"的形式贯穿 velox 执行面；修正算子是 Flink 编译期产物，GFV 照单全收、不替换。

**排障分界**：changelog 标注、upsert 协商报错仍按本篇 §4 排查；只有当结果行的 RowKind 表现异常（丢 -U、种类错）时，才看 `$row_kind` 载体链路（`Gluten-Flink-Docs/src-intro/04-runtime-execution-chain.md` 输出桥部分）。

## 附录

### 附录 A：名词解释

正文右上角标对应本节条目（按首现顺序编号）。

**[1] upsert（按 key 幂等更新）**：同一条记录再次到达时，按 key 直接覆盖已有的内容，而不是先撤回旧值再写入新值，因此流中不需要 `-U`。`ChangelogMode.upsert()` 即由 `+I`、`+U`、`-D` 组成（§1.2）。

**[2] retract（回撤流）**：带 `-U`（撤回旧值）和 `+U`（发出新值）的更新语义，与 upsert（只用 `+U` 按 key 覆盖或删除）相对。§1.2 的三种常用模式即按此划分。

**[3] 物化（materialize）**：把"按需现算"的东西提前保存成一份**存储下来的数据**。本篇的 upsert-materialize 是指在 sink 内按 key 保存当前行，用来把带回撤的输入转换成 upsert 形态（§3.1），代价是占用状态。

**[4] 维表 / 事实表（dimension / fact table）**：数仓常用的建模术语。事实表记录业务事件，例如订单流水、点击流；维表描述实体属性，例如用户、品类，常在 lookup join 中用来补全事实表的字段（§1.3）。

### 附录 B：源码索引

| 组件 | 路径（相对 `flink-table/`） |
|---|---|
| ChangelogMode | `flink-table-common/.../connector/ChangelogMode.java` |
| 推导程序 | `flink-table-planner/scala/.../optimize/program/FlinkChangelogModeInferenceProgram.scala` |
| trait | `.../plan/trait/{ModifyKindSet,UpdateKind...}` |
| sink 协商/物化 | `.../exec/common/CommonExecSink.java` |
| 修正算子 | `.../exec/stream/{StreamExecChangelogNormalize,StreamExecDropUpdateBefore}.java` |
| upsert keys 元数据 | `.../plan/metadata/FlinkMetadata.java`、`FlinkRelMetadataQuery.java` |
| 非确定性守卫 | `.../optimize/StreamNonDeterministic{UpdatePlanVisitor,PhysicalPlanResolver}.java` |
| sink abilities | `flink-table-common/.../connector/sink/abilities/` |

`FlinkChangelogModeInferenceProgram.scala` 中的关键方法：

| 方法 | 行号 | 作用 |
|---|---|---|
| `deriveQueryDefaultChangelogMode(queryNode, name)` | :388 | 计算查询的默认 changelog 模式，作为协商的起点 |
| sink 表态 | :125-127（第一轮）、:819（第二轮） | `sink.getChangelogMode(...)`，得到 sink 接受的内容 |
| upsert keys 比对（`inferSinkRequiredTraits` 内） | :826-831 | 比较 `getUpsertKeys(sink.getInput)` 与 sink 主键，决定能否只保留 `+U` |
| `createNewNode` | :394-412 | 节点产出的种类不满足要求时，抛出 "doesn't support consuming … changes" |


GFV 相关（RowKind 执行载体）：

| 对象 | 位置 |
|---|---|
| RowKind 尾列注入 | `gluten 仓 gluten-flink/runtime/.../vectorized/FlinkRowToVLVectorConvertor.java` |
| C++ 侧对应常量 | `velox 仓 velox/experimental/stateful/RowKind.h`（`kRowKindColumnName`） |
| sink 覆盖类（保留协商后分派） | `gluten 仓 gluten-flink/planner/.../exec/common/CommonExecSink.java` |
| `ChangelogNormalize` 的插入点 | `flink-table-planner/scala/.../plan/rules/physical/stream/StreamPhysicalTableSourceScanRule.scala` |
| RowKind | `flink-core/.../types/RowKind.java` |

### 附录 C：真机验证记录

以下输出来自 /opt/flink 1.19.2，用来印证 §2.4 的协商结果。先通过交互组件对比同一个查询写到三种 sink 时的表现：

（交互组件内容见 site/html/widgets/，此处为 AI 纯文本版，组件内容已包含在上下文中）

用真机 `EXPLAIN CHANGELOG_MODE` 看两条查询（/opt/flink 1.19.2 逐字摘录）。

**查询 A（无聚合，追加式）**——与 01–03 篇的贯穿示例相同：

```
== Optimized Physical Plan ==
Sink(..., changelogMode=[NONE])
+- Calc(..., changelogMode=[I])
   +- TableSourceScan(..., changelogMode=[I])
```

全链 `[I]`：source 声明只产 INSERT，Calc 透传，Sink 消费（`[NONE]`——它不再向下游产出）。没有任何跳变。

**查询 B（带聚合）**——`SELECT auction, COUNT(*), MAX(price) FROM orders GROUP BY auction`：

```
== Optimized Physical Plan ==
Sink(..., changelogMode=[NONE])
+- GroupAggregate(groupBy=[auction], ..., changelogMode=[I,UA])          ← 跳变点
   +- Exchange(distribution=[hash[auction]], changelogMode=[I])
      +- Calc(..., changelogMode=[I])
         +- TableSourceScan(..., changelogMode=[I])
```

**跳变发生在聚合**：输入侧全 `[I]`，聚合输出 `[I,UA]`（INSERT + UPDATE_AFTER——更新流）。每个到达的行让分组计数加一，聚合节点用 +U 发"修正后的新值"。

**查询 B 的另一种结局**（换 append-only sink，真机原文）：

```
ERROR: Table sink 'default_catalog.default_database.fs_sink' doesn't support
consuming update changes which is produced by node GroupAggregate(groupBy=[auction], ...)
```

同一个查询、不同的 sink——直接报错，**且报错点名肇事节点**。这就是本篇要讲清楚的协商现场。
