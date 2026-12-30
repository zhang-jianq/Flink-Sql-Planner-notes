> **AI 纯文本版说明**：本文件面向 AI 阅读——不含图片与交互内容；图形位置以〔图形｜…〕指针标注（要点已包含在上下文文字中），交互组件已线性化为文字步骤。人类可视化版本（图形 + 交互）见同章节 `site/` 目录。

# Flink SQL 编译与计划生成（一）：SQL 解析与校验链

> 源码基线：apache/flink @ `46cbe8bc9d9`（github.com/apache/flink，Flink 1.19-SNAPSHOT）。
> 相关模块：`flink-table-api-java`、`flink-sql-parser`、`flink-table-planner`；与 Apache Calcite 的分工见 00 篇 §2.2。
> 前置阅读：00 篇《总览：编译期与运行期》——本篇 = 主链第 1 段（Client 进程内，parse + validate + 转换为 Operation/RelNode）。
> GFV 说明：解析与校验运行官方 planner 原码，行为与社区 Flink 1.19 一致，本篇链路不受 GFV 影响（机制见 §8）。

本篇回答三个问题：一条 SQL 字符串如何变成 AST（SqlNode）？AST 如何通过语义校验？校验后的 SqlNode 如何变成 Operation / Calcite RelNode？

---

## 1. 本篇范围与全景

本篇全程用下面这条语句做**贯穿示例**（后续各节的输入/输出都拿它演示；`orders` 表结构：`auction BIGINT`、`bidder BIGINT`、`price INT`）：

```sql
INSERT INTO sink_q (auction, price)
SELECT auction, price + 1 FROM orders WHERE bidder = 3
```

主链第 1 段共五个步骤。下面这个交互组件按"上一步 → 下一步"走一遍这条语句：每一步展示**输入是什么、谁处理、输出变成什么**（在浏览器打开本篇 HTML 即可点击；不支持脚本的阅读器中五步全展开为静态卡片）：

主链第 1 段共五个步骤（输入/输出均以贯穿示例演示）：

| 步骤 | 做什么 | 关键类 | 输入 → 输出 | 失败面 |
|---|---|---|---|---|
| ① 解析 | 文本 → 语法树；语法对不对 | `ParserImpl`（调度）、`CalciteParser`（标准 SQL）、`ExtendedParser`（客户端命令） | SQL String → `SqlNode` 树 | `SQL parse failed. Encountered ...` |
| ② 预校验改写 | 把 Flink 语义物化进 AST | `PreValidateReWriter` | `SqlNode` → 改写后的 `SqlNode` | INSERT 列不对齐类报错 |
| ③ 语义校验 | 表存在吗、类型匹配吗、函数签名对吗 | `FlinkPlannerImpl`（编排）、`FlinkCalciteSqlValidator`（主体） | `SqlNode` → validated `SqlNode` | 名称/类型/函数签名类 `ValidationException` |
| ④ 转换 | AST → 统一操作对象 | `SqlNodeToOperationConversion` | validated `SqlNode` → `Operation` 树 | Unsupported query（无转换器认领） |
| ⑤ 组装 | 操作对象 → 完整逻辑计划 | `PlannerBase` + `QueryOperationConverter` | `Operation` 树 → `RelNode` 树 | schema 不兼容类错误 |

（交互组件｜贯穿示例五步走——文字版；人类交互版见 site/html/widgets/五步走.html）

**① 解析（parse）**

- 输入：SQL 文本（§1 的贯穿示例）
- 处理者：ParserImpl → ExtendedParser（未命中客户端命令）→ CalciteParser.parseSqlList（javacc 生成的 FlinkSqlParserImpl 执行）
- 输出：SqlNode 树（AST）：

```
RichSqlInsert
├─ targetTableID: SqlIdentifier("sink_q")     列清单 (auction, price)
└─ source: SqlSelect
   ├─ selectList: [ SqlIdentifier("auction"),
   │                 SqlBasicCall( + , [ SqlIdentifier("price"), SqlLiteral(1) ]) ]
   ├─ from:   SqlIdentifier("orders")
   └─ where:  SqlBasicCall( = , [ SqlIdentifier("bidder"), SqlLiteral(3) ])
```

- 失败面：`SQL parse failed. Encountered ...`

**② 预校验改写（rewrite）**

- 输入：上一步的 SqlNode 树
- 处理者：PreValidateReWriter（SqlVisitor）。本例列已对齐（sink_q(auction, price) ↔ SELECT 两列），无改写；列不齐时会补列/重排、物化静态分区
- 输出：SqlNode 树（结构可能已被补全/重排）
- 失败面：`INSERT has more/fewer target columns`

**③ 语义校验（validate）**

- 输入：SqlNode 树
- 处理者：FlinkCalciteSqlValidator，查三张查找表（表/函数/类型）
- 输出：validated SqlNode——树形不变，名字完成绑定：

```
orders      → catalog 中的表（auction $0, bidder $1, price $2）
price + 1   → INT + INT = INT（类型推导通过）
bidder = 3  → BIGINT = INT（允许）
```

- 失败面：`Column 'x' not found` / `No match found for function signature`

**④ 转换（convert）**

- 输入：validated SqlNode
- 处理者：SqlNodeToOperationConversion（INSERT 分支）；toQueryOperation 调 planner.rel() 顺带完成 SqlToRel
- 输出：Operation 树，查询子树已持有 RelNode：

```
SinkModifyOperation{ target=sink_q, modifyType=INSERT,
  child=PlannerQueryOperation{
    calciteTree = LogicalProject(auction=[$0], EXPR$1=[+($2,1)])   ← 列名已变序号
                  ← LogicalFilter(=($1, 3))
                  ← LogicalTableScan(orders) }}
```

- 失败面：Unsupported query（无转换器认领）

**⑤ 组装（assemble）**

- 输入：Operation 树
- 处理者：PlannerBase.translateToRel（:187）→ QueryOperationConverter + RelBuilder
- 输出：完整 RelNode 树（给 sink 搭好结构，交给 02 篇优化器）：

```
LogicalSink(table=[sink_q], targetColumns=[[0],[1]], fields=[auction, EXPR$1])
← LogicalProject(auction=[$0], EXPR$1=[+($2,1)])
  ← LogicalFilter(condition=[=($1, 3)])
    ← LogicalTableScan(table=[[default_catalog, default_database, orders]])
```

- 失败面：schema 不兼容类错误

| 阶段 | 入口 | 源码位置 |
|---|---|---|
| 解析 | `ParserImpl#parse` | `flink-table-planner/.../delegation/ParserImpl.java:91` |
| 校验 | `FlinkPlannerImpl#validate` | `flink-table-planner/.../calcite/FlinkPlannerImpl.scala:115` |
| 转换 | `SqlNodeToOperationConversion#convert` | `flink-table-planner/.../operations/SqlNodeToOperationConversion.java:256` |
| 建关系 | `PlannerBase#translateToRel` | `flink-table-planner/.../delegation/PlannerBase.scala:187` |

〔图形｜全链路框架图（蓝泳道=处理阶段，紫盒=数据形态，灰虚线=查找表/旁路，橙横幅=GFV 边界）——人类可视化版见 site/html/imgs/01-SQL解析与校验链框架图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

图中：蓝泳道 = 处理组件（阶段），紫盒 = 中间数据形态（SqlNode / Operation / RelNode），灰虚线 = 查找表与旁路，橙色横幅 = GFV 边界（§8）。左侧灰盒是唯一一条**不经校验**的旁路：`ExtendedParser` 命中客户端命令时直接产出 Operation。

一个容易忽略的事实：**④ 对查询语句会顺带完成 SqlToRel**——`PlannerQueryOperation` 内部已经持有 RelNode（§4.2）。逻辑计划的诞生时点比直觉早：在校验刚通过、生成 Operation 的同一步。

## 2. 解析（Parse）：SQL 文本 → SqlNode

### 2.1 双轨解析与解析器生成链

`TableEnvironmentImpl#sqlQuery` / `#executeSql` 都只调 `getParser().parse()`，解析与校验全部封装在 `ParserImpl#parse`（:91）内部。`ParserImpl` 持有三个字段：`catalogManager`、`validatorSupplier : Supplier<FlinkPlannerImpl>`、`calciteParserSupplier : Supplier<CalciteParser>`（构造注入，方言切换时整体重建，见 §6.2）。`parse` 的执行序列（源码 :91-107）：

```java
Optional<Operation> command = EXTENDED_PARSER.parse(statement);  // ① 先试客户端命令
if (command.isPresent()) return ...;                             //    命中 → 直接返回，无 SqlNode、无校验
SqlNodeList sqlNodeList = parser.parseSqlList(statement);        // ② 标准 SQL → SqlNode 列表
Preconditions.checkArgument(parsed.size() == 1, ...);            //    单条语句限制
return SqlNodeToOperationConversion.convert(planner, catalogManager, parsed.get(0))  // ③ 交给转换（内部才触发校验）
        .orElseThrow(...);
```

**扩展解析器（ExtendedParser）** 注册了 5 个正则策略：`CLEAR/HELP/QUIT/RESET/SET`（**不含 SHOW**——`SHOW TABLES` 走主路：`SqlShowTables` 经校验跳过清单后由 `convertShowTables` 转换）。策略是一棵继承体系：`ExtendedParseStrategy`（接口，`match`/`convert`）← `AbstractRegexParseStrategy`（抽象，`# pattern : Pattern`）← `SetOperationParseStrategy` 等 5 个实现。以 SET 为例（SetOperationParseStrategy）：

```java
Pattern: "SET(\s+(?<key>[^'\s]+)\s*=\s*('(?<quotedVal>[^']*)'|(?<val>[^;\s]+)))?\s*;?"
//        命中 "SET pipeline.name = 'my job';" 后，convert() 用正则命名组取 key/value，
//        直接 new SetOperation(key, val) 返回——没有 SqlNode、没有校验
```

类注释给出两个设计理由：`SET key=value` 的值可含任意特殊字符（SQL 词法器处理不了）；避免为这类命令引入新保留关键字。

**主解析器（CalciteParser）** 自称 "Thin wrapper"，`parseSqlList` 全部逻辑是拿配置造 Calcite 解析器再驱动它：

```java
SqlParser parser = SqlParser.create(sql, config);   // ① 用配置造解析器
return parser.parseStmtList();                      // ② 驱动它解析
```

`config` 来自 `PlannerContext#getSqlParserConfig`（PlannerContext.java:248-262）：`withParserFactory(FlinkSqlParserImpl.FACTORY)`（经 `FlinkSqlParserFactories.create` 接入，非 FlinkConformance 直接抛异常）+ `FlinkSqlConformance.DEFAULT` + `Lex.JAVA`（反引号标识符、大小写保留——注释原话"back ticks are easier than double quotes in programming and cases are preserved"）+ `withIdentifierMaxLength(256)`。

真正干活的是 javacc 生成的 `FlinkSqlParserImpl`（`org.apache.flink.sql.parser.impl`），构建期产出：

```
Parser.jj（Calcite 的语法模板，freemarker 变量留洞）
  + Parser.tdd（Flink 方言：新增关键字 + 产生式（如 :551 的 RichSqlInsert()）+ import 的 SqlNode 类清单）
  + config.fmpp
      │  maven: fmpp-maven-plugin（flink-sql-parser/pom.xml:300-322）渲染模板
      ▼
完整 Parser.jj ──javacc 编译──▶ FlinkSqlParserImpl.java（递归下降解析器）
```

运行期两步：`SqlLexer` 按 `Lex.JAVA` 规则分词；文法产生式递归下降、**自底向上构造 SqlNode**——先建叶子（`SqlIdentifier`、`SqlLiteral`），再组合（`SqlCall`），每个节点携带 `SqlParserPos`（行列号，报错定位的来源）。标准运算符（`+`/`=`）由文法映射到 `SqlStdOperatorTable` 的 operator；**函数名此时不解析**——`MOD(x, 2)` 只是"名字+参数"的 `SqlCall`，谁是 MOD、签名是否合法，是校验期 `FunctionCatalogOperatorTable` 的事（06 篇）。

拿贯穿示例（§1）走一遍这两步。**第一步，分词**——整条语句变成 token 流：

```
INSERT | INTO | sink_q | ( | auction | , | price | ) | SELECT | auction | ,
price | + | 1 | FROM | orders | WHERE | bidder | = | 3
```

（`Lex.JAVA` 的两个可见效果在示例中的体现：标识符不带引号时大小写保留；标识符如含特殊字符需反引号包裹。）

**第二步，文法下降**——按产生式逐层归约，自底向上"装配"出 AST（叶子先建、语句最后合拢）：常量 `1`/`3` 成为 `SqlLiteral`，名字 `sink_q`/`auction`/`orders` 成为 `SqlIdentifier`，运算 `price + 1`/`bidder = 3` 成为 `SqlBasicCall`（`SqlCall` 的通用具体子类），最后 `SqlSelect` 合拢、`RichSqlInsert` 合拢——即 §1 交互组件第 ① 步展示的那棵树。

### 2.2 SqlNode：AST 家族

继承树与关键字段：

```
SqlNode（抽象）
├── SqlIdentifier     + names : ImmutableList<String>   名称：表名/列名，只是字符串
├── SqlLiteral        - value : Comparable               常量
└── SqlCall（抽象）   - operator : SqlOperator           万能"调用"节点
    │                 - operandList : List<SqlNode>
    ├── SqlBasicCall  （具体；表达式/函数调用的落地类——price + 1 就是它的实例）
    ├── SqlSelect     + selectList / from / where / groupBy（公开 final 字段）
    └── SqlInsert     + keywords / targetTable / source / columnList（Calcite 原生 INSERT）
        └── RichSqlInsert - staticPartitions : SqlNodeList
                            - targetTableID : SqlNode
                            - extendedKeywords : SqlNodeList
```

三条性质：

1. **SqlCall 是 AST 的中心**：所有运算符（`+`、`=`）、函数（`MOD`、`CAST`）、窗口 TVF（`TUMBLE(...)`）在 AST 层都是 `SqlCall`。注意 `SqlCall` 本身是**抽象类**（类图里以斜体标出），表达式落地成通用具体子类 `SqlBasicCall`（`- operator` 字段说明"运算符也是一个对象"，06 篇函数面解析处理的就是它）；运算符/函数没有专属子类，**语句级**节点才有（`SqlSelect`/`SqlInsert` 等，因为它们需要专属字段装语句骨架）。
2. **Flink 扩展 AST 有两条路**：`RichSqlInsert` 走"继承原生形态"——`extends SqlInsert`（Calcite），补上静态分区、`OVERWRITE` 关键字、表 hint 三个方言字段（`getStaticPartitionKVs()`/`isOverwrite()` 在校验期与转换期读取它们）；因为形态上仍是标准 INSERT，它能走 Calcite 校验主路。`ExtendedSqlNode` 是另一条路——给 Calcite 校验器不认识的 DDL 节点（`SqlCreateTable`、`SqlReplaceTableAs`、`SqlTableLike`、`SqlAlterTableSchema`）的标记接口，自带 `validate()` 做表约束检查（底层 `SqlConstraintValidator`；`SqlCreateTable` 的完整继承链是 `SqlCreateTable → SqlCreate → SqlDdl → SqlCall`）。`flink-sql-parser` 模块整包都是这类节点：

```
org.apache.flink.sql.parser
├── ddl/     SqlCreateTable、SqlAlterTable*、SqlDropTable、SqlCreateFunction ...
├── dml/     RichSqlInsert（核心：INSERT 的 Flink 扩展）、SqlStatementSet 系列、SqlExecutePlan 系列
├── dql/     SqlShow* 全家族、SqlRichDescribeTable、SqlRichExplain、SqlLoadModule ...
├── expr/    SqlUnresolvedTryCastFunction 等
├── type/    CREATE TYPE（StructuredType）相关
└── validate/ FlinkSqlConformance（方言合规级别）
```

3. **`SqlUnparseUtils` 提供反向 unparse**——AST 能还原 SQL 文本，这是视图机制的基础（§6.4）。

解析包的策略体系与 AST 家族的静态结构汇总在下面的类图中（校验、转换的类图在 §3.3、§4.4 各自出现）：

〔图形｜类图：解析包 + AST 家族（继承/实现/组合/依赖）——人类可视化版见 site/html/imgs/01-解析与AST类图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

图中两个泳道即两个包（蓝 = 处理组件包，紫 = AST 数据形态家族——实际跨 `org.apache.calcite.sql` 与 `org.apache.flink.sql.parser` 两包，白盒 = Flink 方言类，灰虚线 = Calcite 外部类）；类盒三栏为名称/属性/操作，**粗斜体类名 = 抽象类**（SqlNode/SqlCall/SqlDdl/SqlCreate/SqlOperator），`«interface»` = 接口；边只有四种 UML 关系：继承（实线三角）、实现（虚线三角）、组合（菱形在整体端）、依赖（`«use»`/`«create»`）。AST 泳道里能看到 §2.2 的两条扩展路：`RichSqlInsert` 继承 `SqlInsert`，`SqlCreateTable` 经 `SqlCreate`/`SqlDdl` 继承 `SqlCall` 并实现 `ExtendedSqlNode`；表达式落地类 `SqlBasicCall` 也在泳道右下。

### 2.3 解析期与校验期的分工

- **解析期只保证语法正确**（能否构建 AST）。
- **语义（表存在吗、列类型匹配吗、函数签名对吗）一律推迟到校验期**。例如 `INSERT ... PARTITION` 的分区值在解析期只是装进 `RichSqlInsert.staticPartitions`，是否为合法分区列要等校验/转换期才检查。

## 3. 校验（Validate）：SqlNode → validated SqlNode

### 3.1 校验的真正入口

校验发生在 `SqlNodeToOperationConversion.convert`（:256）内部（懒触发——`explainSql`、`executeSql`、`sqlQuery().execute()` 都会走到），调用 `FlinkPlannerImpl#validate`（scala :115）。完整协作顺序如下面的时序图（消息上的 `[:行号]` 即源码调用点）：

〔图形｜时序图：一次 sqlQuery 的完整协作（消息带源码行号）——人类可视化版见 site/html/imgs/01-SQL解析与校验时序图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

文字版（与图一一对应）：

```
1. TEI.sqlQuery("SELECT ...")
2. ParserImpl.parse                    [:91]
3.   ExtendedParser.parse              未命中（SELECT 不是客户端命令）
4.   CalciteParser.parseSqlList        → SqlNode 树（SqlSelect(SqlCall, SqlIdentifier, SqlLiteral...)）
5.   SqlNodeToOperationConversion.convert        [:256]
6.     FlinkPlannerImpl.validate                 [:115]
7.       PreValidateReWriter                     改写（本例为 SELECT，多数场景无事发生）
8.       FlinkCalciteSqlValidator.validate       查「表」「函数」「类型」三表 → validated SqlNode
9.     toQueryOperation                          [:1383]
10.      FlinkPlannerImpl.rel                    [:204] → RelRoot（SqlToRel 完成）
11.    new PlannerQueryOperation(rel.project())
12. TEI 拿到 Table（内部持有该 Operation）
—— 用户调 execute() 时 ——
13. PlannerBase.translateToRel                   [:187] → QueryOperationConverter 组装完整 RelNode 树
14. 交给优化器（02 篇）
```

`FlinkPlannerImpl` 是校验的编排者而非校验者，`validate(sqlNode)`（scala :115）按固定顺序执行四步：

1. `sqlNode.accept(new PreValidateReWriter(validator, typeFactory))`——结构性改写（§3.2）；
2. 扩展校验——`sqlNode match { case node: ExtendedSqlNode => node.validate() }`：只命中 §2.2 列出的 4 类 DDL 节点，做表约束检查；SELECT/INSERT 不在此列；
3. rowType 分叉——`SqlKind.DDL` 及命令类 instanceof 清单（`SqlShow*`、`SqlSet`、`SqlTruncateTable`、`SqlExecutePlan` 等，scala :131-156）**原样返回、跳过后续校验**；DML 才进下一步；
4. `validator.validate(sqlNode)`——Calcite 语义校验主体（§3.3）。

### 3.2 PreValidateReWriter：校验前的改写

`PreValidateReWriter`（scala，`calcite/` 目录）实现 SqlVisitor，在 Calcite 标准 validator 之前对语句做"结构性补全"，当前主要针对 `RichSqlInsert`（触发条件：语句带静态分区或有显式列清单，`rewriteInsert` 的 if 分支；全列对齐的普通 INSERT 不改写）：

| 场景                               | 改写行为                                                                                                                                               |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| INSERT 未写全列                    | `rewriteInsert` → `rewriteSqlCall/rewriteSelect/rewriteValues`：按目标表 schema 重排 SELECT 列表；缺列补 `cast(NULL AS 列类型)`，缺的是 NOT NULL 列则当场抛 `columnNotNullable`（:197）——1.19 无 DDL 默认值机制 |
| 静态分区 `PARTITION (dt='0918')` | 把分区值**物化进 source 投影**成常量列（`INSERT INTO A PARTITION(a='11') SELECT b` → `SELECT cast('11' AS tpeA), b ...`），并按目标 schema 全列对齐 |
| VALUES 插入                        | `rewriteValues` 为常量表补齐列并按目标 schema 对齐                                                                                                   |

动机：Calcite validator 对 INSERT 做"source 第 i 列 ⇄ target 第 i 列"的逐位类型推导，前提是两边数量、顺序完全对齐；Flink 允许"部分列插入（列裁剪）/缺列补空/静态分区"这些方言语义，必须在进入 validator 前折算成 Calcite 认识的纯投影，物化到 AST 上。

### 3.3 FlinkCalciteSqlValidator 与三张查找表

`FlinkCalciteSqlValidator` 继承 `SqlValidatorImpl`（**fork 版**，Calcite 的校验器基类被复制进 flink-table-planner 源码树，见 00 篇 §2.2），定制深度等于覆盖的钩子数：`validateLiteral`（字面量精度/长度收紧）、`validateJoin`（temporal/interval join 条件）、`addToSelectList`（SELECT 列展开）、`registerNamespace`（表注册进校验命名空间）、`performUnconditionalRewrites`（无条件改写钩子）、`validateColumnListParams`。创建处**关闭了 Calcite 的隐式类型强转**（注释"Disable implicit type coercion for now"）——Flink 自己的隐式转换发生在改写期与 sink 处（`PlannerBase#validateSchemaAndApplyImplicitCast`，05/06 篇）。

校验包的静态结构——编排者 `FlinkPlannerImpl`（组合 validator/typeFactory，`«create»` 出 PreValidateReWriter）、深改的 `FlinkCalciteSqlValidator`（继承 fork 版 `SqlValidatorImpl`）、两个 `SqlOperatorTable` 实现——如下图：

〔图形｜类图：校验包（FlinkPlannerImpl 编排 + FlinkCalciteSqlValidator + 三张查找表）——人类可视化版见 site/html/imgs/01-校验类图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

校验器的一切名称解析依赖三张查找表（图中虚线依赖）：

1. **表**：`FlinkCalciteCatalogReader` + `CatalogManager`——`db.table` 限定名解析、当前 catalog/database、快照读取（`FlinkCalciteCatalogSnapshotReader`）；
2. **函数**：`FunctionCatalogOperatorTable`（实现 Calcite `SqlOperatorTable` 接口，组合 `functionCatalog : FunctionCatalog` 字段，把用户/内置函数桥接成 SqlOperator）+ `FlinkSqlOperatorTable`（同接口的静态实现，含 `SqlTumbleTableFunction` 等 Flink 扩展算子）——非限定函数名的解析顺序（临时系统 → 系统 → 临时 catalog → catalog）见 06 篇 §2；
3. **类型**：`FlinkTypeFactory`——LogicalType 与 RelDataType 的互转（05 篇）。

校验器的生命周期是**语句级**：`ParserImpl` 持有的不是校验器实例而是 `Supplier<FlinkPlannerImpl>`（接到 `PlannerContext::createFlinkPlanner`，:173 每次 `new`），每条语句 parse 时经 supplier 取一个新 planner、新 validator。必须逐句新建有两个原因：① 账本是语句专属的——scope 按语句树建立、`nodeToTypeMap` 按节点身份记类型，第二条语句进来会与上一条的绑定混淆；② 源码注释明言 supplier 的存在理由——"配置可能在两条语句之间被改"（`SET` 改 TableConfig 后，下一条语句要拿到新配置）。跨语句共享的只有不可变单例（如 `FlinkSqlOperatorTable.instance()`）；CatalogManager 与 TableEnvironment 则是会话级。

排障视角，校验报错对应校验器的四个动作：

| validator 动作                         | 报错样本                                      |
| -------------------------------------- | --------------------------------------------- |
| 名称解析（配合 CatalogReader）         | `Column 'x' not found in any table`         |
| 函数解析（配合两个 OperatorTable）     | `No match found for function signature ...` |
| 操作数类型推导                         | `Cannot apply ... to ... type`              |
| 字面量/长度收紧（`validateLiteral`） | 精度/长度类报错                               |

### 3.4 校验产出

- 通过：返回 **validated SqlNode**——仍是一棵 SqlNode 树（列仍按名字引用），但表/列名已绑定对象、函数已绑定 operator、类型推导完成（00 篇 §3.1 的中间状态）。贯穿示例（§1）在这一步完成的绑定：

```
orders      → catalog 中的表，列位固定：auction $0、bidder $1、price $2
price + 1   → INT + INT = INT（类型推导通过）
bidder = 3  → BIGINT = INT（数值域允许比较）
sink_q      → catalog 中的目标表，(auction, price) 与 SELECT 两列对齐
```

上面的"绑定"登记在哪？**不在树的节点上，在校验器实例内部的几张映射表里**（后文统称"账本"）。`SqlValidatorImpl` 持有的核心字段：

| 字段 | 类型（源码行号） | 记什么 |
| --- | --- | --- |
| `scopes` | `IdentityHashMap<SqlNode, SqlValidatorScope>`（:208） | 每个语句节点的**可见域**——在 FROM 里能看到哪些表、SELECT 里能引用哪些列 |
| `namespaces` | `IdentityHashMap<SqlNode, SqlValidatorNamespace>`（:220） | 名称的**解析对象**——`orders` 对应 catalog 表及其行类型 |
| `nodeToTypeMap` | `IdentityHashMap<SqlNode, RelDataType>`（:248） | 每个表达式的**推导类型**——`price + 1` → INT |

三个关键推论（后文多处依赖）：① 键都是**节点对象身份**（IdentityHashMap），所以账本天然绑定"这一条语句的这棵树"——校验器必须语句级（§3.3）；② 树离开校验器后自身查无类型，`validated SqlNode` 的"validated"是状态承诺而非新结构（§4）；③ SqlToRel 转换要不断回查账本，所以 ④ 做转换时 validator 必须还在场（§4.2）；④ **SqlToRel 完成即拆架**——转换把账本内容烤进 RelNode（每个节点自带 rowType、列名换成序号），校验器是 ③④ 共用的临时上下文（脚手架），不是跨阶段交付物：`PlannerQueryOperation` 只持有 `calciteTree`、不持有 validator，之后的 ⑤ 组装与优化都不再需要它。

- 失败：抛 `ValidationException`（包一层 Calcite 的 `CalciteContextException`）。

## 4. 转换（Convert）：SqlNode → Operation

先把这一步的契约摆出来（记住这张表，再往下看实现；**本表为 SQL 入口**——另一族入口 Table API 不经 ①~④ 直达 Operation，见 §4.5）：

|          | 内容                                                                                              |
| -------- | ------------------------------------------------------------------------------------------------- |
| 输入     | validated SqlNode（§3.4：名字已绑定、类型已推导——但账本记在校验器内部）                          |
| 目的     | 翻译成 Flink 自己的**动作对象**（Operation）——TableEnvironment 能长期持有、能执行也能解释的东西 |
| 结果     | 一棵 Operation 树；查询类的口袋里**顺带装着已生成的 RelNode**（SqlToRel 在这一步完成）          |

为什么绕不过这一步（三件事）：

1. **SqlNode 是 Calcite 的私有形态**——名字绑定与类型全记在校验器账本上（§3.4 的三张映射表），离开校验器它就是一棵查无类型的字符串树；且 Calcite API 随版本漂移，不能当 Flink 的长期资产。
2. **DDL 和命令在 Calcite 世界没有表示**——CREATE TABLE/SHOW/SET 校验完就到了尽头，"建了什么表、设了什么参数"需要一个容器安放。
3. **Table API 要与 SQL 汇合**——`table.select(...)` 这类 Java 链构造的**同样是**动作对象；汇合点选在 Operation，⑤ 之后的流水线对两种入口一视同仁。

### 4.1 一个入口对几十种语句：先分发，再翻译

Operation 有四十多种（实现类 49 个：查询/插入/建表/SHOW/SET/…），入口却只有一个静态方法 `SqlNodeToOperationConversion.convert`（:256）。所以每条语句进门后第一件事都相同：**按 SqlNode 的类型找到对应的翻译方法**——这一步就叫分发。找翻译方法有两条路线：

1. **`SqlNodeConverters` 注册表**（新路线，`operations/converters/`）——每种 SqlNode 的翻译器独立注册、可插拔，`SqlNodeConvertContext` 携带 flinkPlanner/catalogManager；源码 TODO 原话"all the below conversion logic should be migrated to SqlNodeConverters"；
2. **instanceof 长链**（老路线）——`convertValidatedSqlNode`（:264）里 46 个 else-if：`SqlShowTables`→`convertShowTables`、`SqlCreateTable`→`createTableConverter`、`RichSqlInsert`→`convertSqlInsert`……注册表没接住的节点落到这里。两条路线是**迁移期的共存**，不是什么设计上的"双路"——TODO 注释（"all the below conversion logic should be migrated to SqlNodeConverters"）就写在两条路线之间。

两个 DDL 专职翻译器（`createTableConverter : SqlCreateTableConverter`、`alterSchemaConverter : AlterSchemaConverter`，:247-250）是同一思路的延续：CREATE/ALTER TABLE 的翻译逻辑太重，从 if 链里拆出去单独成类。

### 4.2 查询的翻译：顺手完成 SqlToRel

查询类的出口是 `toQueryOperation`（:1383）：

```java
RelRoot relational = planner.rel(validated);          // ← FlinkPlannerImpl#rel(:204)，SqlToRel 在这里发生
return new PlannerQueryOperation(relational.project(), ...);
```

为什么 SqlToRel 在这里顺带做、而不推迟到 ⑤？`FlinkSqlToRelConverter` 转换时要不断回查校验器的账本（scope 的表绑定、`nodeToTypeMap` 的节点类型，§3.4）——validator 还在手边时做最自然，越晚做越要重建绑定。于是查询的翻译产物是**双层**的：外壳 `PlannerQueryOperation`，口袋（`calciteTree` 字段，:43）里是完整的 RelNode 查询树。

### 4.3 贯穿示例：一条 INSERT 翻译成什么

INSERT 走 `convertSqlInsert`（:726），对示例语句逐项翻译：

| 从 RichSqlInsert 读           | 装进 SinkModifyOperation 的                                                |
| ----------------------------- | ------------------------------------------------------------------------- |
| `getTargetTableID()` → catalog 查表 | `contextResolvedTable`（sink_q 的解析引用）                                 |
| `getTargetColumnList()` → `getTargetColumnIndices` | 列下标（(auction, price) 的位置）                              |
| `getStaticPartitionKVs()` / `isOverwrite()` | 静态分区值 / overwrite 标志                                       |
| `getSource()` 递归转换（走 §4.2） | `child : Operation`（PlannerQueryOperation）                              |

产物是一棵 Operation 树（计划记号取自真机 EXPLAIN，/opt/flink 1.19.2 实测）：

```
SinkModifyOperation{ target=sink_q, modifyType=INSERT,
  child=PlannerQueryOperation{
    calciteTree = LogicalProject(auction=[$0], EXPR$1=[+($2, 1)])
                  +- LogicalFilter(condition=[=($1, 3)])
                     +- LogicalTableScan(table=[[default_catalog, default_database, orders]]) }}
```

"列名变序号"就发生在口袋里那次 SqlToRel：AST 里写的是 `price`/`bidder`，RelNode 里变成 `$2`/`$1`——按 §3.4 绑定的列位（auction $0、bidder $1、price $2）把名字换成位置，`price + 1` 变成 RexNode 表达式 `+($2, 1)`。输出列的命名规则（真机输出可验证）：简单列引用保留原名（`auction=[$0]`）；计算表达式自动命名 `EXPR$<它在 SELECT 清单里的序号>`（`EXPR$1=[+($2, 1)]`——第二项）。

### 4.4 Operation 家族与这一层的定位

| Operation                 | 字段                                                                                                                          | 谁产出                                     | 下游              |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ | ----------------- |
| `PlannerQueryOperation` | **`calciteTree : RelNode`**（:43）、`resolvedSchema`                                                                | `toQueryOperation`（经 `planner.rel`） | ⑤ 的输入         |
| `SinkModifyOperation`   | `contextResolvedTable`（目标表引用）、`child : Operation`、`modifyType`（INSERT/UPDATE/DELETE，产出点 :581/:748/:1319） | INSERT/UPDATE/DELETE 分支                  | ⑤ 组装 sink 结构 |
| `CreateTableOperation`  | 建表定义                                                                                                                      | `SqlCreateTableConverter`                | catalog 变更      |

转换包的静态结构——分发器 `SqlNodeToOperationConversion`（组合两个 DDL 专职翻译器）、`Operation` 接口与两个核心实现、对 `«interface» RelNode` 的组合——如下图：

〔图形｜类图：转换与 Operation 包——人类可视化版见 site/html/imgs/01-转换与Operation类图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

实现链（下图）：`PlannerQueryOperation` 经中间接口 `QueryOperation`、`SinkModifyOperation` 经 `ModifyOperation`，都实现 `Operation` 接口；DDL 类与命令类省略未画。`PlannerQueryOperation` 对 `RelNode` 的组合（`calciteTree` 字段）与 §4.2 的 `toQueryOperation → planner.rel()` 说明同一件事：**查询的 RelNode 在 ④ 就已生成**。

三类语句在这一层的对照（看懂这张表就看懂了它的定位）：

| | 查询（SELECT） | INSERT/UPDATE/DELETE | DDL 与命令（CREATE/SHOW/SET） |
| --- | --- | --- | --- |
| ④ 的产物 | `PlannerQueryOperation`（口袋里是 SqlToRel 直达生成的 RelNode） | `SinkModifyOperation`（查询部分在 child，sink 只有元信息：表引用/列下标/分区/overwrite） | Operation 即**终点** |
| ⑤ 做什么 | 取出 `calciteTree` | 取 child 树 + 拼装 `LogicalSink` | **不发生**——直接执行（catalog 变更/返回结果），无优化器、无 ExecNode、无 Transformation |
| 有计算内容吗 | 在口袋里的 RelNode | 在 child 里 | 无（只有定义/参数） |

这层不在"计划表示形态"的演进链上（那条链是 SqlNode → RelNode → ExecNode → Transformation）——它是**收纳/汇合层**：对建表/SHOW/SET 而言 Operation 就是**终点**（永远没有 RelNode）；对查询而言，RelNode 在 ④ 已由 SqlToRel 直达生成，Operation 只是把它装进口袋。因此阶段表里 "⑤ Operation → 完整 RelNode 树" 的箭头准确读法是**拆包裹 + 拼装**，不存在"把 Operation 翻译成 RelNode"的表示变换。两个判别：链上的环要么对**所有** DML 存在（SqlNode/RelNode/ExecNode 皆然），要么就不在链上——Operation 对 DDL/命令不存在下游环节；且链上每环解决的都是**表示问题**（名字→序号、计划→可序列化），Operation 解决的三个问题（Calcite 私有形态、DDL 无处安放、Table API 汇合）全是**工程问题**。

### 4.5 另一族入口：Table API 的直达路

本节之前讲的都是 SQL 入口（文本 → ①~④ → Operation）。Table API 是另一族入口：**没有文本，就没有 SqlNode**——它绕过 ①~④，直接构造 Operation，在汇合点入场：

```java
// SQL 入口：走 ①~⑨
env.executeSql("INSERT INTO sink_q (auction, price) SELECT auction, price + 1 FROM orders WHERE bidder = 3");
// Table API 入口：不经 ①~④，每次调用构造一层 Operation
env.from("orders").select($("auction"), $("price").plus(1)).filter($("bidder").isEqualTo(3))
   .executeInsert("sink_q");
```

两族入口的逐项对照：

| | SQL 入口（①~④） | Table API 入口 |
|---|---|---|
| 要解析的文本 | SQL 字符串 | 无 |
| 校验 | ③ 集中查三张表（表/函数/类型） | **每次调用即时**：`from()` 查 CatalogManager（写错表名当场报）、`$()` 对照输入 schema 查列、表达式系统查类型 |
| Operation 怎么来 | ④ 翻译 SqlNode | **每次 API 调用构造一层薄壳**（Proj/Filter/... Operation，child 链） |
| 口袋里有什么 | `calciteTree`（④ 顺带生成的完整 RelNode 树） | 无——⑤ 的递归遍历**现场用 RelBuilder 造**（§5 的另一条路） |
| 报错时机 | execute 时集中报 | 写错当场报（异常栈指向那行代码） |

Operation 树形态的直观差别——SQL 入口浅而满（2 层，口袋有货），Table API 入口深而空（每层薄壳一个字段）：

```
SQL：      SinkModify → PlannerQuery{calciteTree = 完整查询树}
Table API：SinkModify → FilterQuery → ProjQuery → CatalogQuery(from)   （4 层，口袋全空）
```

⑤ 的递归遍历对两种入口统一工作（§5 的下钻函数）——这正是"汇合点"的机械实现。混合使用合法且常见：`env.sqlQuery("SELECT ...")` 返回 Table 再接 `.select(...)` 链，就是 SQL 造内核、Table API 包外层。

## 5. 组装：Operation → 完整 RelNode 树

同样先摆契约：

|          | 内容                                                                                                     |
| -------- | -------------------------------------------------------------------------------------------------------- |
| 输入     | Operation 树（④ 的产物：查询口袋里是 RelNode **碎片**，sink 只有元信息）                                |
| 触发时机 | 用户调 `execute()`/`explain()` 时。**④⑤ 是故意分离的**：④ 在 `sqlQuery()`/`executeSql()` 进门时立即完成；⑤ 推迟到真正执行。中间的缓冲期正是 Operation 树的价值——TableEnvironment 拿它可以做 explain 预览、改写、多语句合并（StatementSet），而不必提前背上完整 RelNode |
| 动作     | 把碎片**拼装**成优化器要的一棵完整 RelNode 树                                                            |
| 结果     | 交给 02 篇优化器的逻辑计划                                                                               |

怎么拼（`PlannerBase#translateToRel`，:187）：按 ModifyOperation 的种类分发（catalog sink / collect / 未注册 sink 各一个分支），每个分支都是同一个模式——**先递归下钻，再在顶上搭 sink**：

1. **下钻**：`RelBuilder.queryOperation(child)` 沿 Operation 树递归——遇到 `PlannerQueryOperation` 就取出口袋里的 `calciteTree`（④ 已生成，**原样取出**，不重新翻译）；
2. **搭 sink**：`DynamicSinkUtils.convertSinkToRel` 用 RelBuilder 在查询树顶上搭 `LogicalSink`——目标表、列下标、分区、overwrite 全部来自 Operation 携带的字段，⑤ 不回 AST 拿任何东西。

为什么 sink 不在 ④ 一步到位拼好、非要留到 ⑤？① ⑤ 的拼装带着**查询 schema 与 sink schema 的对齐**（`validateSchemaAndApplyImplicitCast`，含隐式 CAST 包装）——需要两半都在场；这套逻辑放 ⑤ 才能被 **Table API 复用**（`table.insertInto` 没有 SqlNode，但同样要"查询树 + 搭 sink + schema 对齐"）；② 语句集（StatementSet）把多个 INSERT 合成一个计划——`PlannerBase.optimize` 接收的是 modifyOperations **列表**（:177），sink 各自提前拼好反而要拆开重组；③ sink 解析用"执行那一刻"的 catalog 状态（④⑤ 之间用户可能改 sink 的动态选项），提前拼会冻结在 parse 时刻。

贯穿示例在 ⑤ 只多做一件事——给已生成的查询树"戴上 sink 这顶帽子"（下图为真机 `EXPLAIN INSERT …` 输出 Abstract Syntax Tree 段的逐字内容，标注为笔者所加）：

```
LogicalSink(table=[default_catalog.default_database.sink_q], targetColumns=[[0],[1]], fields=[auction, EXPR$1])   ← ⑤ 新增（RelBuilder 搭建）
+- LogicalProject(auction=[$0], EXPR$1=[+($2, 1)])                                                                  ← ④ 已生成（calciteTree 原样取出）
   +- LogicalFilter(condition=[=($1, 3)])
      +- LogicalTableScan(table=[[default_catalog, default_database, orders]])
```

一个值得注意的实证：`targetColumns=[[0],[1]]` 正是 ④ `convertSqlInsert` 算出的 `columnIndices`（INSERT 列清单 (auction, price) → sink 的列下标，§4.3 翻译表的第一行）——Operation 携带的元信息在这里变成了计划参数，⑤ 无需回 AST。

时序上的关键区分（防止误读阶段表）：**RelNode 的首次生成（SqlToRel）只发生在 ④**（`FlinkPlannerImpl#rel`，:204，经 `FlinkSqlToRelConverter`）；⑤ 是拆包裹 + 拼装——SqlNode → RelNode 那一箭头从 Operation 旁边直穿过去（§4.4）。⑤ 前后"表示层级"没有变（都是 RelNode），变的只是**完整性**：碎片成了整树。

## 6. 常见误区与排查

### 6.1 错误定位速查

| 报错样本                                      | 实际抛出点                                                                                                                                             | 阶段        |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------- |
| `SQL parse failed. Encountered ...`         | `CalciteParser`（`SqlParseException` 转换；消息含 `Encountered "<EOF>"` 时为 `SqlParserEOFException`——语句不完整，SQL 客户端拿去做补全提示） | ① 语法     |
| `Column 'x' not found in any table`         | validator + CatalogReader                                                                                                                              | ③ 名称解析 |
| `Cannot apply ... to ... type`              | validator（函数入参类型）                                                                                                                              | ③          |
| `No match found for function signature ...` | `FunctionCatalogOperatorTable` lookup                                                                                                                | ③ 函数     |
| `INSERT has more/fewer target columns`      | `PreValidateReWriter` 改写后仍不对齐                                                                                                                 | ② 改写     |
| DDL 约束类（列 NOT NULL × PRIMARY KEY 相容性等） | `ExtendedSqlNode.validate` → `SqlConstraintValidator`（`SqlCreateTable` 等 4 类节点内）                          | ② 扩展校验 |

### 6.2 方言切换

`SET table.sql-dialect = ...`（DEFAULT / HIVE）会重建 Parser 和 Validator 组件（`PlannerBase#getParser` 检测 `currentDialect`）。HIVE 方言用 `HiveSqlDialect`，校验 conformance 以 `FlinkSqlConformance.DEFAULT` 占位（`PlannerContext#getCalciteSqlDialect`/`getSqlConformance`，注释明确 HIVE 方言不走 Calcite parser）。

### 6.3 调试技巧

- `EXPLAIN <statement_or_query>`：输出三段——Abstract Syntax Tree（即 ⑤ 组装后、优化前的逻辑计划）、Optimized Physical Plan、Optimized Execution Plan，可确认"校验是否通过、改写是否生效"。注意 1.19 的 detail 关键字只有 `ESTIMATED_COST`/`CHANGELOG_MODE`/`JSON_EXECUTION_PLAN`/`PLAN_ADVICE`（parserImpls.ftl:2446 处产生式），**没有 LOGICAL**——`EXPLAIN LOGICAL …` 会解析失败；等价可用 `EXPLAIN PLAN FOR …`（1.19.2 真机实测，见 §4.3/§5 的计划记号来源）。
- 解析层单测：`flink-table-planner/src/test/.../parse/`（各方言 case）与 `flink-sql-parser` 的 unparse 校验测试（SqlNode ⇄ SQL 双向一致）。
- 断点路径即 §3.1 时序：`SqlNodeToOperationConversion.convert` → `FlinkPlannerImpl.validate` → `PreValidateReWriter.rewriteInsert` → `FlinkPlannerImpl.rel`。

### 6.4 视图定义的"再入链"

CREATE VIEW 保存的是**未校验**的 SQL 文本。查询视图时，视图 SQL 会重新经历完整 ①→④ 链（在当前 session 的 catalog/函数环境里校验），所以"建视图时能查、查视图时函数没了"这类问题的根源是函数环境变化，而不是视图缓存了旧 schema。

## 7. 本篇小结

- 解析是"双轨制"：Calcite 主 parser（javacc 生成的 `FlinkSqlParserImpl`，Parser.jj + Parser.tdd 模板注入方言）吃标准 SQL；`ExtendedParser` 的 5 个正则策略吃客户端命令（唯一不经校验的旁路）。
- Flink 用 `flink-sql-parser` 家族扩展 AST：DML 走继承原生形态（`RichSqlInsert extends SqlInsert`），Calcite 不认识的 DDL 走 `ExtendedSqlNode` 标记接口。
- 校验的调度者是 `SqlNodeToOperationConversion`：`FlinkPlannerImpl` 编排（PreValidateReWriter 改写 → 扩展校验 → `FlinkCalciteSqlValidator` 主体 + 三张查找表）。
- 转换的目的：把 Calcite 私有形态换成 Flink 自己的动作对象（Operation）——入口只有一个，按类型分发到翻译方法（`SqlNodeConverters` 注册表优先、instanceof 链兜底）；查询的 RelNode 在 ④ 由 `planner.rel()` 顺带生成，装进 `PlannerQueryOperation.calciteTree`，⑤ 只做拆包裹 + 拼装（搭 `LogicalSink`）。

## 8. GFV 接入点：三仓定位、全链路参与边界与 planner 加载替换

GFV = gluten + velox4j + velox 三仓。它们对 Flink SQL 编译链路的替换**从 planner 加载（本篇链路的"第 0 步"）开始**，而解析与校验本身不被触碰。本节先给出全局地图（后续各篇的 GFV 章节都以此为纲），再剖析加载替换机制。

### 8.1 三仓分工

| 仓库              | 在链路中的角色                                               | 关键模块/目录                                                           |
| ----------------- | ------------------------------------------------------------ | ----------------------------------------------------------------------- |
| **gluten**  | Flink 侧"寄生层"：planner 类覆盖 + 表达式翻译 + 运行时算子壳 | `gluten-flink/{loader,planner,runtime}`                               |
| **velox4j** | Java 侧 velox 计划对象模型 + serde + JNI 通道                | `io.github.zhztheplayer.velox4j.{plan,expression,type,serde,jni,...}` |
| **velox**   | C++ 执行引擎本体：算子、函数注册、stateful 流式扩展          | `velox/{core,exec,functions}`、`velox/experimental/stateful/`       |

GFV 的核心姿态：**不改 Flink 源码、不打 Flink 补丁、不替换 Flink jar**（Flink 1.19.2 发行版原样部署在 `/opt/flink`），靠"同包同名类覆盖（class shadow）"在类加载层面替换行为。

### 8.2 全链路参与地图（本系列的"GFV 视角"总纲）

〔图形｜GFV 参与地图（绿=Flink 原样，橙=GFV 接管）——人类可视化版见 site/html/imgs/01-GFV参与地图.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

绿 = Flink 原样运行，橙 = GFV 接管；`⑥'` 工厂分派不命中时自动降级回原生实现。

| 链路环节                             | 篇章     | GFV 参与                                          |
| ------------------------------------ | -------- | ------------------------------------------------- |
| ①解析 ②校验                        | 本篇     | **无**（仅 planner 加载入口被替换，见 8.3） |
| ③逻辑/物理优化 ④changelog 推导     | 02/04 篇 | **无**                                      |
| ⑤ExecNode 图生成/JSON 持久化        | 03 篇    | 不替换，覆盖类声明面与原类一致                    |
| ⑥translateToPlan + source/sink 两端 | 03 篇    | ★整体替换（source/sink 可降级回原生）            |
| 表达式/类型/函数翻译                 | 05/06 篇 | ★替换（映射无兜底）                              |
| ⑦JobGraph ⑧运行时/水位线/状态      | 03 篇    | ★替换                                            |

**一句话**：GFV 不碰"决定算什么"（parse/validate/optimize/changelog），只接管"怎么执行"（translateToPlan 以下全部）。

### 8.3 替换机制：双层 shadow

GFV 与 Flink 同包同名的类为何能生效？两层机制：

**外层：classpath 前置**。`$FLINK_HOME/bin/config.sh` 注入了 `GLUTEN_JAR` 前置行（GFV 部署脚本切换）：

```
GLUTEN_JAR="$FLINK_HOME/gluten_lib/gluten-flink-loader-1.9.0-SNAPSHOT.jar:
            $FLINK_HOME/gluten_lib/velox4j-0.1.0-SNAPSHOT.jar:
            $FLINK_HOME/gluten_lib/gluten-flink-runtime-1.9.0-SNAPSHOT.jar:"
echo "$GLUTEN_JAR""$FLINK_CLASSPATH""$FLINK_DIST"
```

`gluten_lib/` 三件套排在 `lib/` 与 dist 之前，JVM 中同包同名类 gluten 先加载。第一处替换即：`lib/flink-table-planner-loader-1.19.2.jar` 的 `org.apache.flink.table.planner.loader.PlannerModule`，被 gluten loader jar 里的同名类（`gluten-flink/loader/.../PlannerModule.java`）覆盖。

**内层：planner 域二次覆盖**。`PlannerModule` 构造器把两份 jar 解到临时目录，构造自定义类加载器（PlannerModule.java:125-131）：

```java
new PlannerComponentClassLoader(
    new URL[] {glutenFile.toUri().toURL(), tempFile.toUri().toURL()},  // gluten 在前！
    flinkClassLoader, OWNER_CLASSPATH, COMPONENT_CLASSPATH, ...)
```

- `glutenFile`：loader jar 内嵌资源 `gluten-flink-planner.jar`（实测约 198KB、68 个 class，仅含覆盖类）；
- `tempFile`：官方 planner 全量 jar（`flink-table-planner.jar`）——**不是内嵌的**，而是经 `getResourceAsStream` 从 `lib/flink-table-planner-loader-1.19.2.jar` 根资源取出。这解释了部署铁律"官方 loader jar 必须留在 lib/"（删掉它：资源取不到，`PlannerModule` 直接抛 "Flink Table planner could not be found"）。

类加载判定顺序（继承 Flink `ComponentClassLoader` 的 `loadClass` 逻辑，:94-113；gluten 版两份名单：`COMPONENT_CLASSPATH = {"org.apache.flink", "org.apache.gluten", "io.github", "com.google"}`，`OWNER_CLASSPATH` = 日志 + janino/commons + hadoop + **jackson**——jackson 在 gluten 版被移入 owner 名单，注释注明这些包由 flink-table-runtime/flink-dist 在外层提供）：

〔图形｜类加载判定决策图——人类可视化版见 site/html/imgs/01-类加载判定.svg；本文件为 AI 纯文本版，图的要点见上下文文字〕

黄色菱形为两次名单判定，右侧为各分支结果：橙色盒 = 覆盖生效，绿盒 = 无覆盖，灰盒 = 仅组件类路径（找不到即失败，不回退外层）。

随后 `loadPlannerFactory()`（:157）用该加载器做 ServiceLoader 发现 → `DefaultPlannerFactory` → `StreamPlanner`——**一行 Flink 代码没改**，但 StreamPlanner 实例化的每个 ExecNode 类（`org.apache.flink` 前缀）都从 gluten jar 先命中，替换对用户静默生效。

### 8.4 对本篇链路的含义

- 解析/校验跑的是官方 planner jar 的原码，**行为与社区 Flink 1.19 完全一致，§6.1 的报错定位表原样适用**；
- SQL 语法/校验类报错与本篇链路直接对应，与 GFV 无关；差异只会出现在后续的 ExecNode 翻译（03 篇）与表达式映射（06 篇）；
- 排障分界：`Flink Table planner could not be found` 属于部署层（§8.3 的部署铁律：官方 loader jar 必须留在 `lib/`）。

> 源码级剖析见 `Gluten-Flink-Docs/src-intro/01-plan-rewrite.md` §2.1。

## 附：本篇关键源码索引

| 组件                                             | 路径（相对 `flink-table/`）                                                                              |
| ------------------------------------------------ | ---------------------------------------------------------------------------------------------------------- |
| ParserImpl / DefaultParserFactory                | `flink-table-planner/src/main/java/org/apache/flink/table/planner/delegation/`                           |
| CalciteParser / ExtendedParser / *ParseStrategy  | `flink-table-planner/src/main/java/org/apache/flink/table/planner/parse/`                                |
| PlannerContext（SqlParser.Config）               | `flink-table-planner/src/main/java/org/apache/flink/table/planner/delegation/PlannerContext.java`        |
| RichSqlInsert 等 SqlNode / Parser.tdd            | `flink-sql-parser/src/main/java/org/apache/flink/sql/parser/`、`src/main/codegen/data/Parser.tdd`      |
| PreValidateReWriter                              | `flink-table-planner/src/main/scala/org/apache/flink/table/planner/calcite/PreValidateReWriter.scala`    |
| FlinkCalciteSqlValidator                         | `flink-table-planner/src/main/java/org/apache/flink/table/planner/calcite/FlinkCalciteSqlValidator.java` |
| FlinkPlannerImpl                                 | `flink-table-planner/src/main/scala/org/apache/flink/table/planner/calcite/FlinkPlannerImpl.scala`       |
| SqlNodeToOperationConversion / SqlNodeConverters | `flink-table-planner/src/main/java/org/apache/flink/table/planner/operations/`（converters 子包）        |
| PlannerQueryOperation / SinkModifyOperation      | `flink-table-planner/src/main/java/org/apache/flink/table/planner/operations/`                           |
| QueryOperationConverter                          | `flink-table-planner/src/main/java/org/apache/flink/table/planner/plan/QueryOperationConverter.java`     |

配图资产（同目录，可用 VS Code Draw.io Integration 打开 `.drawio` 编辑）：

| 文件                                          | 说明                                            |
| --------------------------------------------- | ----------------------------------------------- |
| `01-SQL解析与校验链框架图.drawio/.svg/.png` | §1 五阶段框架图（数据流视角）                  |
| `01-SQL解析与校验类图.drawio/.svg/.png`     | §2.2 类图（UML 静态结构：继承/实现/组合/依赖） |
| `01-SQL解析与校验时序图.drawio/.svg/.png`   | §3.1 时序图（UML 动态协作：消息带源码行号）    |
| `01-GFV参与地图.drawio/.svg/.png`           | §8.2 GFV 参与地图（绿=Flink / 橙=GFV）          |
| `01-类加载判定.drawio/.svg/.png`             | §8.3 类加载判定（决策图）                       |

GFV 相关（planner 加载替换）：

| 对象                        | 位置                                                                                                                                                    |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| shadow 总开关 PlannerModule | `gluten 仓 gluten-flink/loader/src/main/java/org/apache/flink/table/planner/loader/PlannerModule.java`                                             |
| 被覆盖的原生类              | `flink-table-planner-loader/src/main/java/org/apache/flink/table/planner/loader/`（Flink 侧）                                                         |
| 部署物                      | `/opt/flink/bin/config.sh`（GLUTEN_JAR 前置行）、`/opt/flink/gluten_lib/`（三件套）、`/opt/flink/lib/`（官方 loader jar + gluten-planner 薄 jar） |

## 系列地图

| 篇 | 位置 | 内容 |
|---|---|---|
| 00 总览 | 系列入口 | 进程与集群、四个阶段、Calcite 角色、四层计划产物、GFV 两端接管 |
| **01 解析与校验链**（本篇） | 主链第 1 段（parse + validate + 转换为 Operation/RelNode） | 解析与校验链；双轨解析；Calcite 定制 |
| 02 逻辑优化与物理规则 | 主链第 2 段（optimize） | 逻辑优化与物理规则；流/批两套程序；trait |
| 03 ExecNode 体系与计划持久化 | 主链第 3 段（ExecNode → Transformation → JobGraph） | ExecNode 体系；JSON plan 持久化；GFV 核心接管点 |
| 04 Changelog 推导与 Sink 协商 | 横切（02 篇 `physical_rewrite` 内） | changelog 推导与 sink 协商 |
| 05 类型系统与时间属性 | 横切（01 篇校验期 + 02 篇优化期） | 类型系统与时间属性 |
| 06 内置函数面与校验期改写 | 横切（01 篇校验期 + 03 篇翻译期） | 函数面与校验期改写 |
