# Flink SQL 编译与计划生成（四）：Changelog 推导与 Sink 协商

> 源码基线：apache/flink @ `46cbe8bc9d9`（github.com/apache/flink，Flink 1.19-SNAPSHOT）；真机验证：/opt/flink 1.19.2。
> 核心文件：`FlinkChangelogModeInferenceProgram.scala`、`CommonExecSink.java`、`ChangelogMode.java`。
> 前置阅读：00 篇《总览》、02 篇（本篇发生在 02 篇 ⑥-4 物理改写内部）、03 篇（协商结果在 ExecNode/JSON plan 的显影）。

## 1. 本篇范围与全景

先把契约摆出来：

|          | 内容                                                                                                                 |
| -------- | -------------------------------------------------------------------------------------------------------------------- |
| 位置     | **不是独立 phase**——在 02 篇 `physical_rewrite` 内部执行（FlinkStreamProgram.scala:285-306），作用在物理 RelNode 上    |
| 目的     | 决定"这条查询的数据流上会出现哪些行种类（I/U/D）"，并让"查询能产出的"与"sink 能接收的"协商一致                        |
| 结果     | 每个物理节点带 changelog trait；协商不匹配时**插入修正算子**（ChangelogNormalize 等）或**报错**                     |

一句话心智模型：**每个节点既是"客户"（向上游声明要求）又是"供货方"（声明自己产出什么行种类）**——整条计划从 sink 到 source 做一轮"讨价还价"。

三方契约（本篇的主角们）：

| 端 | 契约方法 | 位置 |
|---|---|---|
| source（提供） | `ScanTableSource#getChangelogMode` | table-common `connector/source/ScanTableSource.java` |
| **查询本身**（变形） | 聚合/join/去重会"升级"或"变形"流上的行种类 | 本篇 §6 各算子物理学 |
| sink（要求） | `DynamicTableSink#getChangelogMode(ChangelogMode requested)` | table-common `connector/DynamicTableSink.java` |

裁判是 `FlinkChangelogModeInferenceProgram`——两轮 trait 传播（§4）。

## 2. 贯穿示例：changelog 在哪个节点跳变

<!-- widget: html/widgets/三sink对照.html -->

用真机 `EXPLAIN CHANGELOG_MODE` 看两条查询（/opt/flink 1.19.2 逐字摘录）。

**查询 A（无聚合，追加式）**——贯穿示例本身：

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


```
+I    INSERT          只追加
-U / +U   UPDATE_BEFORE / UPDATE_AFTER    更新（撤回旧值/发出新值）
-D    DELETE          删除
```

三类典型组合[[1]](#gloss-1)（后面反复出现）：

| 组合 | 含义 | 典型来源 |
|---|---|---|
| `insertOnly()` = [I] | append-only 流 | 无聚合的 source scan、窗口 TVF 聚合 |
| [I,-U,+U,D] | **完整 retract 流** | 普通 retract 聚合（sink 需要 -U 时） |
| [I,+U,D] | **upsert 流**（无 -U，按 key 覆盖/删除） | Kafka upsert sink、upsert 形态聚合（真机查询 B 的 [I,UA] 即此形态不含 D） |

## 3. 推导程序与协商


`FlinkChangelogModeInferenceProgram.scala`（头注释即定位："An optimize program to infer ChangelogMode for every physical node"）。两个核心 trait：

| Trait（`plan/trait/`） | 语义 | 取值 |
|---|---|---|
| `ModifyKindSetTrait` | 节点会产出哪些**修改种类** | I / U / D 的子集 |
| `UpdateKindTrait` | update 用哪种**形态** | NONE / ONLY_UPDATE_AFTER / BEFORE_AND_AFTER |

两条 visitor，都从 **sink（计划树的根）**出发向 source 方向递归：

```
① SatisfyModifyKindSetTraitVisitor（程序 :48 从 root 发起）
   起点：sink 期望模式（tableSink.getChangelogMode(queryDefault)，:127）
   逐节点把"要求的 ModifyKindSet"写进 trait；source 处对照
   ScanTableSource#getChangelogMode 校验"提供 vs 要求"（:333）

② SatisfyUpdateKindTraitVisitor（:72 发起，:424 定义）
   精化 update 形态（ONLY_AFTER vs BEFORE_AND_AFTER）——
   "只能产 +U 的节点"与"需要 -U 的 sink"之间，决定是否插修正算子
```

决策流全貌（含每条出口的真机对应）：

<!-- fig: html/imgs/04-changelog协商决策流.svg | 决策流：查询默认模式 → sink 表态 → 直接对接 / 报错 / 插修正算子 -->

关键子程序：

- `deriveQueryDefaultChangelogMode(queryNode)`（:388）：先算"查询天然能给出的默认模式"——作为与 sink 协商的**初始报价**；
- **sink 表态**（:819 附近）：`sink.getChangelogMode(查询默认模式)`；
- **upsert keys 比对**（:831、:877）：`FlinkRelMetadataQuery#getUpsertKeys(sink.getInput)` 推导的 key 与 sink 主键比对——决定能否走 upsert 通路（§7）。

### 3.1 协商矩阵（行为速查）

| 查询产出 | sink 接受 | 结果 |
|---|---|---|
| [I] | [I] | 直接对接（真机查询 A） |
| 完整 retract | 完整 retract | 直接对接 |
| 有更新 | 只收 [I] | **报错**（真机查询 B 换 filesystem sink——"doesn't support consuming update changes"，§2） |
| [I,-U,+U,D] | [I,+U,D]（upsert sink，key 匹配） | 插 `DropUpdateBefore`（丢弃 -U） |
| upsert key 不满足 | upsert only | 插 `ChangelogNormalize`（有状态规整） |
| 查询 [I] | row-level UPDATE/DELETE 目标 | `RowKindSetter` 强设 -D/+U |

### 3.2 修正算子（协商的"伤疤"）

这些算子不在用户 SQL 里，全部由推导程序/物理改写插入——**explain 里看到它们 = 某处协商没对齐**：

| 算子 | 作用 | 代价 |
|---|---|---|
| `StreamExecChangelogNormalize` | 把 upsert/任意更新流规整成 retract 流（-U/+U），按 key 存上一行 | **有状态**（state key=upsert key，可配 TTL） |
| `StreamExecDropUpdateBefore` | 丢弃 -U，得到 I/+U/D | 无状态 |
| `upsert-materialize` | sink 需要 I,+U,D 但输入含 -U 且 sink 自身处理不了时，在 sink 内物化[[2]](#gloss-2)（CommonExecSink:100/:197，`applyUpsertMaterialize`:414） | 有状态 |
| `RowKindSetter` | row-level DELETE/UPDATE 场景把行改成 -D/+U（`applyRowKindSetter`:423） | 无状态 |

### 3.3 upsert keys：协商的第三要素


`FlinkRelMetadataQuery#getUpsertKeys(rel)`（metadata 框架）回答："该子计划的输出中，哪些列集合可以**唯一决定一行**、支撑 upsert 语义"。

- 聚合：**group key 即天然 upsert key**（查询 B 的 auction）；
- 带 PK 的 CDC source scan：PK；
- calc/投影：随列映射传播；
- 普通 join/union：往往推导不出（null）→ 想 walk upsert sink 只能显式声明主键。

sink 侧主键 `sinkPks` 与推导的 `changeLogUpsertKeys` **必须相等（upsert sink）或包含（row-level）**（程序 :836、:881），否则退回 materialize/normalize 路径——**这是"为什么 Kafka upsert topic 必须在 DDL 里声明 PRIMARY KEY"的编译期根因**。

## 4. 排查手册


### 4.1 典型报错 → 根因

| 报错关键词 | 根因层 | 检查 |
|---|---|---|
| "doesn't support consuming update changes"（真机原文见 §2） | sink 只收 [I] | sink 声明；换支持 retract 的 sink 或改窗口聚合 |
| "Query causes a non-deterministic update" | 非确定性守卫 | 开 mini-batch / 调整 key |
| upsert 不匹配 | upsert key 协商 | DDL PRIMARY KEY 与 group key / 源 PK 对齐 |
| explain 凭空多出 `ChangelogNormalize` | 协商补偿 | 查 sink `getChangelogMode`；确认 -U 需求来自哪侧 |

### 4.2 定位工具

- **`EXPLAIN CHANGELOG_MODE <语句>`**（真机 §2 的用法）：每个算子行尾标注 changelogMode——**自上而下读，找"模式在哪跳变"**；
- 断点：`FlinkChangelogModeInferenceProgram` 两个 visitor 入口，看 trait 变化；
- 最终裁决现场：`CommonExecSink#createSinkTransformation`（:140）与 `StreamExecSink#inputChangelogMode`（03 篇 JSON 里的 `inputChangelogMode` 字段即它的落盘）。

### 4.3 连接器实现侧要点（写 sink 的人）

- 实现 `getChangelogMode`：append 文件类 → `insertOnly()`；upsert 键值存储 → [I,+U,D]；全 retract → [I,-U,+U,D]；
- row-level 修改：声明 `SupportsRowLevelUpdate`/`SupportsDeletePushDown` 走 row-level 通路；
- source 侧**如实声明** `getChangelogMode`——提供的与要求的不符时推导程序直接抛错。

### 4.4 各算子的 changelog 物理学（排障反推用）

| 节点 | 产出 |
|---|---|
| source scan | = `ScanTableSource#getChangelogMode`（CDC source 可声明含更新） |
| **聚合** | I,-U,+U,D（retract）；或 upsert 形态 [I,UA]（真机查询 B——sink 不需要 -U 时） |
| 窗口聚合（TVF） | [I]——窗口关了才发，天然 append-only |
| join | 两侧模式合并（任意侧含更新则结果含更新） |
| interval join | 可保持 upsert 语义（有界删除） |
| lookup join | 事实侧透传（维表[[3]](#gloss-3)不产生更新） |
| deduplicate（Top-1） | first/last row → [I,+U]（upsert）或 [I,-U,+U] |
| calc / filter | **透传**（真机查询 A/B 均可见） |
| union | 所有输入模式并集 |
| rank | retract，带 RankProcessStrategy |
| sink | [NONE]（消费终点） |

另有一条守卫：`StreamNonDeterministicUpdatePlanVisitor` 检测"非确定性更新"（同一输入两次运行产生不同更新序列——常见于无 key 的 update + 函数副作用），默认报错提示开启 mini-batch。

## 5. 本篇小结

- changelog 推导 = 两个 trait（ModifyKindSet / UpdateKind）**自 sink 向 source 的两轮传播** + update 形态精化，运行在 `physical_rewrite` 内部（不是独立 phase）
- 协商三要素：查询默认模式、sink `getChangelogMode`、upsert key 与 sink PK 匹配
- 四类修正算子（Normalize / DropUpdateBefore / upsert-materialize / RowKindSetter）= 协商的伤疤，**出现即意味着模式不匹配**
- 排障主线：`EXPLAIN CHANGELOG_MODE` 找跳变节点 → sink 契约 → upsert key 匹配

## 6. GFV 接入点：推导不参与，RowKind 换载体

GFV **不参与 changelog 推导与 sink 协商**——本篇全流程（推导程序、trait、upsert keys 协商、修正算子插入）都发生在物理 rel 层，早于 GFV 的接管点，全部在官方 planner jar 内完成。三仓只做两件事：

| 事项 | 事实 |
|---|---|
| 协商结果保留 | `CommonExecSink` 覆盖类前段照走原生 `applySinkProvider`（含本篇 §3.2 的 upsert-materialize/RowKindSetter 判定），拿到最终 sink Transformation 后才交 `VeloxSourceSinkFactory.buildSink` 分派（03 篇 §7.3）——**changelog 语义决策与原生完全一致** |
| RowKind 换载体 | `FlinkRowToVLVectorConvertor`（gluten runtime）把每行 RowData 转 Arrow RowVector 时**尾部补一列 TINYINT `$row_kind`**（源码注释明示与 C++ `velox/experimental/stateful/RowKind.h` 的 `kRowKindColumnName` 对应）——+I/-U/+U/-D 随数据进 velox，输出侧再还原 |

即本篇的推导结论以"数据自带行种类标记"的形式贯穿 velox 执行面；修正算子是 Flink 编译期产物，GFV 照单全收、不替换。

**排障分界**：changelog 标注、upsert 协商报错仍按本篇 §4 排查；只有当结果行的 RowKind 表现异常（丢 -U、种类错）时，才看 `$row_kind` 载体链路（`Gluten-Flink-Docs/src-intro/04-runtime-execution-chain.md` 输出桥部分）。

## 附录

### 附录 A：名词解释

正文右上角标对应本节条目（按首现顺序编号）。

**[1] retract（回撤流）**：带 -U（撤回旧值）+ +U（发出新值）的更新语义，与 upsert（只用 +U 按键覆盖/删除）相对——§3 的三类典型组合即按此划分。

**[2] 物化（materialize）**：把"按需现算"的东西提前落成一份**存储下来的实体**。本篇的 upsert-materialize：sink 需要 [I,+U,D] 但输入流含 -U 且 sink 自身处理不了时，在 sink 前物化一份"按 key 的当前行"来补出 -U（§3.2）——代价是占状态。

**[3] 维表 / 事实表（dimension / fact table）**：数仓经典建模词。事实表 = 记录业务事件的大表（订单流水、点击流）；维表 = 描述实体的瘦身小表（用户、品类）——常被 lookup join 拿来补全事实表的属性（§6）。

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

GFV 相关（RowKind 执行载体）：

| 对象 | 位置 |
|---|---|
| RowKind 尾列注入 | `gluten 仓 gluten-flink/runtime/.../vectorized/FlinkRowToVLVectorConvertor.java` |
| C++ 侧对应常量 | `velox 仓 velox/experimental/stateful/RowKind.h`（`kRowKindColumnName`） |
| sink 覆盖类（保留协商后分派） | `gluten 仓 gluten-flink/planner/.../exec/common/CommonExecSink.java` |

## 系列地图

| 篇 | 位置 | 内容 |
|---|---|---|
| [00 总览](../../../00-总览/site/html/00-总览：编译期与运行期.html) | 系列入口 | 进程与集群、四个阶段、Calcite 角色、四层计划产物、GFV 两端接管 |
| [01 解析与校验链](../../../01-SQL解析与校验链/site/html/01-SQL解析与校验链.html) | 主链第 1 段（parse + validate + 转换为 Operation/RelNode） | 解析与校验链；双轨解析；Calcite 定制 |
| [02 逻辑优化与物理规则](../../../02-逻辑优化与物理规则/site/html/02-逻辑优化与物理规则.html) | 主链第 2 段（optimize） | 逻辑优化与物理规则；流/批两套程序；trait |
| [03 ExecNode 体系与计划持久化](../../../03-ExecNode体系与计划持久化/site/html/03-ExecNode体系与计划持久化.html) | 主链第 3 段（ExecNode → Transformation → JobGraph） | ExecNode 体系；JSON plan 持久化；GFV 核心接管点 |
| **04 Changelog 推导与 Sink 协商**（本篇） | 横切（02 篇 `physical_rewrite` 内） | changelog 推导与 sink 协商 |
| [05 类型系统与时间属性](../../../05-类型系统与时间属性/site/html/05-类型系统与时间属性.html) | 横切（01 篇校验期 + 02 篇优化期） | 类型系统与时间属性 |
| [06 内置函数面与校验期改写](../../../06-内置函数面与校验期改写/site/html/06-内置函数面与校验期改写.html) | 横切（01 篇校验期 + 03 篇翻译期） | 函数面与校验期改写 |
