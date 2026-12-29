# Flink SQL 编译与计划生成——知识库目录

> 源码基线：apache/flink @ `46cbe8bc9d9`（github.com/apache/flink，Flink 1.19-SNAPSHOT）；GFV 三仓：`zhang-jianq/gluten @ 23ca6922`、`zhang-jianq/velox4j @ 6cc1346`、`zhang-jianq/velox @ 696b88b5`。

在线阅读：[知识库目录页](https://zhang-jianq.github.io/flink-sql-planner-notes/)。每个章节页面的末尾都有章节导航，可以跳转到其他章节。

## 双受众策略（重要约定）

两种产物各司其职，分别服务 AI 与人：

| 产物 | 位置 | 受众 | 形态约定 |
|---|---|---|---|
| AI 版 `.md` | `ai/` | **AI 阅读**（给模型喂知识） | 纯文本：表格、代码块、文字树；**无图片引用**——图形位置以〔图形｜…〕指针标注（要点在上下文文字），交互组件已线性化为文字步骤 |
| `.html` | `site/html/` | **人阅读**（讲解、演示） | 由 `build_html.py` 构建自 site/ 的 MD：baoyu 转换正文 + **转换后注入**图片与交互组件 |

## 章节

| 章节 | 目录 | 内容 | 配图 | 网页 |
|---|---|---|---|---|
| 00 总览 | `00-总览/` | 进程与集群、四个阶段、Calcite 角色、四层计划产物、GFV 两端接管 | 总览框架图 | [阅读](https://zhang-jianq.github.io/flink-sql-planner-notes/00-总览/site/html/00-总览：编译期与运行期.html) |
| 01 解析与校验链 | `01-SQL解析与校验链/` | parse → validate → Operation/RelNode；贯穿示例；GFV 加载替换机制 | 框架图、类图、时序图、GFV 参与地图、类加载判定图；交互组件：五步走 | [阅读](https://zhang-jianq.github.io/flink-sql-planner-notes/01-SQL解析与校验链/site/html/01-SQL解析与校验链.html) |
| 02 逻辑优化与物理规则 | `02-逻辑优化与物理规则/` | FlinkStreamProgram、逻辑/物理优化分界、Hep/Volcano、trait 体系；贯穿示例四步走 | 框架图、类图、时序图；交互组件：优化四步走 | [阅读](https://zhang-jianq.github.io/flink-sql-planner-notes/02-逻辑优化与物理规则/site/html/02-逻辑优化与物理规则.html) |
| 03 ExecNode 体系与计划持久化 | `03-ExecNode体系与计划持久化/` | ExecNode → Transformation → JobGraph；JSON plan；GFV 核心接管点 | 链路框架图、ExecNode 类图、GFV 运行时序列图、翻译三步走 | [阅读](https://zhang-jianq.github.io/flink-sql-planner-notes/03-ExecNode体系与计划持久化/site/html/03-ExecNode体系与计划持久化.html) |
| 04 Changelog 推导与 Sink 协商 | `04-Changelog推导与Sink协商/` | trait 传播、upsert keys、修正算子 | 协商决策流图、三 sink 对照 | [阅读](https://zhang-jianq.github.io/flink-sql-planner-notes/04-Changelog推导与Sink协商/site/html/04-Changelog推导与Sink协商.html) |
| 05 类型系统与时间属性 | `05-类型系统与时间属性/` | LogicalType 权威与四投影、时间属性出生/传播/物化、watermark 节点、GFV 类型映射 | 类型体系投影图、物化决策流图；交互组件：时间属性命运走读 | [阅读](https://zhang-jianq.github.io/flink-sql-planner-notes/05-类型系统与时间属性/site/html/05-类型系统与时间属性.html) |
| 06 内置函数面与校验期改写 | `06-内置函数面与校验期改写/` | 函数五形态与 198 内置、双算子表与四级查找、TypeInference、校验期改写、GFV 表达式翻译 | 函数名解析链图、表达式翻译三段接力图；交互组件：函数名解析走读 | [阅读](https://zhang-jianq.github.io/flink-sql-planner-notes/06-内置函数面与校验期改写/site/html/06-内置函数面与校验期改写.html) |

## 每章目录的文件约定

```
<章节目录>/
├── ai/                            # AI 纯文本版（无图片引用；组件线性化为文字）
│   └── <章名>.md
├── site/                          # 人导向（构建 HTML 的一切）
│   ├── <章名>.md                  # 人版 MD 源（带 fig/widget 占位注释）
│   └── html/
│       ├── <章名>.html            # 构建管线输出
│       ├── imgs/                  # HTML 引用的 SVG（drawio 导出后移入此处）
│       │   └── <图名>.svg
│       └── widgets/               # 自包含交互组件（style + markup + script）
└── src/                           # 中间生产物
    ├── <图名>.drawio              # 图源（可编辑）
    └── <图名>.png                 # 2x 位图导出（PPT 用）
```

- `site/` 里 MD 的占位符路径以 `site/` 为基准：`<!-- fig: html/imgs/<图名>.svg | 说明 -->`、`<!-- widget: html/widgets/<组件>.html -->`；管线自动把 HTML 内的图引用换算为相对 `html/` 的路径（`imgs/<图名>.svg`）
- 图的更新流程：VS Code 改 `.drawio` → drawio-skill 导出（svg+png 落在章节根）→ **把 .svg 移入 `html/imgs/`**（.png 留根目录）→ 重跑构建
- 组件脚本直接操作内联 style（不依赖类选择器），对任何样式处理免疫
- 含中文的图**不要用 mermaid**（headless Chrome 缺 CJK 字体，中文会丢），用 drawio 画完导出 SVG 再以 `<!-- fig -->` 引用
