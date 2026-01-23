# Apache Flink 架构引导与学习路径

> 本文档旨在帮助新贡献者和开发者系统性地理解 Flink 代码库，降低认知负荷，提供清晰的学习路径。

---

## 目录

1. [快速导航](#1-快速导航)
2. [学习路径](#2-学习路径)
3. [核心架构概览](#3-核心架构概览)

4. [模块依赖关系](#4-模块依赖关系)
5. [关键数据流](#5-关键数据流)
6. [核心类索引](#6-核心类索引)
7. [常见任务指南](#7-常见任务指南)
8. [调试技巧](#8-调试技巧)
9. [进阶资源](#9-进阶资源)

---

## 1. 快速导航

### 我想要...

| 目标 | 入口文件/模块 |
|------|--------------|
| 编写 DataStream 作业 | `flink-streaming-java` → `StreamExecutionEnvironment.java` |
| 编写 SQL/Table 作业 | `flink-table/flink-table-api-java` → `TableEnvironment.java` |
| 理解作业提交流程 | `flink-clients` → `ClusterClient.java` |
| 理解调度机制 | `flink-runtime/scheduler` → `DefaultScheduler.java` |
| 理解状态管理 | `flink-runtime/state` |
| 理解 Checkpoint | `flink-runtime/checkpoint` → `CheckpointCoordinator.java` |
| 添加新连接器 | `flink-connectors` 或外部连接器仓库 |
| 添加新格式 | `flink-formats` |
| 修改 Web UI | `flink-runtime-web` |

### 10 分钟上手

```bash
# 1. 克隆并构建（跳过测试）
git clone https://github.com/apache/flink.git
cd flink
./mvnw clean package -DskipTests -Dfast -Pskip-webui-build

# 2. 运行示例作业
cd build-target
./bin/start-cluster.sh
./bin/flink run examples/streaming/WordCount.jar
./bin/stop-cluster.sh

# 3. 查看 Web UI
# 访问 http://localhost:8081
```

---

## 2. 学习路径

根据你的目标和经验，选择合适的学习路径：

### 路径 A：应用开发者（2-4 周）

> 目标：能够编写和部署 Flink 作业

```
Week 1: 基础概念
├── 阅读 docs/content/docs/concepts/overview.md
├── 理解流处理 vs 批处理
├── 运行 flink-examples 中的示例
└── 完成官方 Hands-on Training

Week 2: DataStream API
├── 学习 Source/Sink 模型
├── 理解 Transformation 操作
├── 实践 Windowing 和 Time
└── 理解 State 和 Checkpoint

Week 3: Table API & SQL
├── 学习 TableEnvironment
├── 理解动态表概念
├── 实践 SQL 查询
└── 理解 Catalog 和 Connector

Week 4: 部署与运维
├── 学习集群部署模式
├── 理解资源配置
├── 实践监控和调优
└── 理解故障恢复
```

**关键代码入口：**
- `StreamExecutionEnvironment.java` - DataStream 入口
- `TableEnvironment.java` - Table API 入口
- `WindowAssigner.java` - 窗口机制
- `CheckpointConfig.java` - Checkpoint 配置

---

### 路径 B：内核贡献者（4-8 周）

> 目标：能够理解并修改 Flink Runtime

```
Phase 1: 架构理解（2 周）
├── 理解 JobGraph → ExecutionGraph 转换
├── 理解 JobManager/TaskManager 职责
├── 理解 RPC 通信机制（Gateway 模式）
└── 理解 Slot 资源管理

Phase 2: 核心子系统（3 周）
├── 调度系统（scheduler/）
│   ├── DefaultScheduler
│   ├── AdaptiveScheduler
│   └── SchedulingStrategy
├── 状态系统（state/）
│   ├── StateBackend
│   ├── KeyedState
│   └── OperatorState
└── Checkpoint 系统（checkpoint/）
    ├── CheckpointCoordinator
    ├── CheckpointBarrier
    └── StateSnapshot

Phase 3: 实践贡献（2-3 周）
├── 阅读 CONTRIBUTING.md
├── 修复 Good First Issue
├── 理解测试模式（*Test vs *ITCase）
└── 提交第一个 PR
```

**关键代码路径：**
```
flink-runtime/src/main/java/org/apache/flink/runtime/
├── jobgraph/          # 逻辑作业图
├── executiongraph/    # 物理执行图
├── scheduler/         # 调度器
├── checkpoint/        # 检查点
├── state/             # 状态后端
├── taskexecutor/      # 任务执行
├── resourcemanager/   # 资源管理
└── jobmaster/         # 作业协调
```

---

### 路径 C：Table/SQL 贡献者（4-6 周）

> 目标：能够理解并修改 Flink SQL 引擎

```
Phase 1: SQL 执行流程（2 周）
├── 理解 Calcite 基础
├── SQL 解析（flink-sql-parser）
├── 查询优化（flink-table-planner）
└── 代码生成（CodeGen）

Phase 2: 核心组件（2 周）
├── Catalog 体系
├── Connector 体系
├── UDF/UDAF/UDTF
└── 动态表与 CDC

Phase 3: 实践（1-2 周）
├── 添加新 SQL 函数
├── 优化查询计划
└── 扩展连接器
```

**关键代码路径：**
```
flink-table/
├── flink-sql-parser/           # SQL 解析
├── flink-table-planner/        # 查询优化（Calcite）
├── flink-table-runtime/        # 运行时算子
├── flink-table-api-java/       # Java Table API
└── flink-table-common/         # 公共类型系统
```

---

## 3. 核心架构概览

### 3.1 分层架构

```
┌─────────────────────────────────────────────────────────────────┐
│                        用户 API 层                              │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐            │
│  │ DataStream  │  │  Table API  │  │   SQL CLI   │            │
│  │     API     │  │             │  │             │            │
│  └─────────────┘  └─────────────┘  └─────────────┘            │
├─────────────────────────────────────────────────────────────────┤
│                        编译优化层                               │
│  ┌─────────────────────────────────────────────────────┐       │
│  │  StreamGraph → JobGraph → ExecutionGraph            │       │
│  │  (逻辑计划)    (优化计划)   (物理执行计划)            │       │
│  └─────────────────────────────────────────────────────┘       │
├─────────────────────────────────────────────────────────────────┤
│                        运行时层                                 │
│  ┌───────────────┐  ┌───────────────┐  ┌───────────────┐      │
│  │  JobManager   │  │ TaskManager   │  │   Scheduler   │      │
│  │ ┌───────────┐ │  │ ┌───────────┐ │  │               │      │
│  │ │ JobMaster │ │  │ │TaskSlot(s)│ │  │ Default/      │      │
│  │ │Dispatcher │ │  │ │  State    │ │  │ Adaptive      │      │
│  │ │ResourceMgr│ │  │ │ Network   │ │  │               │      │
│  │ └───────────┘ │  │ └───────────┘ │  └───────────────┘      │
│  └───────────────┘  └───────────────┘                         │
├─────────────────────────────────────────────────────────────────┤
│                        资源与部署层                             │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐       │
│  │Standalone│  │   YARN   │  │Kubernetes│  │  Docker  │       │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘       │
└─────────────────────────────────────────────────────────────────┘
```

### 3.2 进程架构

```
┌─────────────────────────────────────────────────────────────────┐
│                         Client                                  │
│   (作业提交、计划生成、与集群交互)                               │
└──────────────────────────┬──────────────────────────────────────┘
                           │ 提交 JobGraph
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                      JobManager                                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐            │
│  │ Dispatcher  │  │ JobMaster   │  │ResourceMgr  │            │
│  │ REST API    │  │ 执行协调    │  │ Slot 管理   │            │
│  │ 作业分发    │  │ Checkpoint  │  │ TM 管理     │            │
│  └─────────────┘  └─────────────┘  └─────────────┘            │
└──────────────────────────┬──────────────────────────────────────┘
                           │ 调度任务
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                   TaskManager (Worker)                          │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                     Task Slots                           │   │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐    │   │
│  │  │  Slot1  │  │  Slot2  │  │  Slot3  │  │  Slot4  │    │   │
│  │  │ ┌─────┐ │  │ ┌─────┐ │  │ ┌─────┐ │  │ ┌─────┐ │    │   │
│  │  │ │Task │ │  │ │Task │ │  │ │Task │ │  │ │Task │ │    │   │
│  │  │ └─────┘ │  │ └─────┘ │  │ └─────┘ │  │ └─────┘ │    │   │
│  │  └─────────┘  └─────────┘  └─────────┘  └─────────┘    │   │
│  └─────────────────────────────────────────────────────────┘   │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │ Network Stack│  │ State Backend│  │Memory Manager│         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└─────────────────────────────────────────────────────────────────┘
```

---

## 4. 模块依赖关系

### 4.1 核心模块依赖图

```
                              flink-annotations
                                     │
                    ┌────────────────┼────────────────┐
                    ▼                ▼                ▼
              flink-core-api    flink-metrics    flink-shaded
                    │                │
                    └───────┬────────┘
                            ▼
                       flink-core
                            │
          ┌─────────────────┼─────────────────┐
          ▼                 ▼                 ▼
    flink-runtime      flink-rpc       flink-queryable-state
          │                 │
          ├─────────────────┤
          ▼                 ▼
    flink-streaming-java   flink-clients
          │
          └──────────────────────────┐
                                     ▼
                              flink-table (22 子模块)
                                     │
          ┌──────────────────────────┼──────────────────────────┐
          ▼                          ▼                          ▼
    flink-sql-parser         flink-table-planner        flink-sql-gateway
```

### 4.2 模块职责速查

| 模块 | 职责 | 关键类 |
|------|------|--------|
| `flink-core-api` | 纯 API 定义 | `TypeInformation`, `Configuration` |
| `flink-core` | 核心类型、序列化、配置 | `ExecutionConfig`, `TypeSerializer` |
| `flink-runtime` | 运行时引擎 | `JobMaster`, `TaskExecutor`, `CheckpointCoordinator` |
| `flink-streaming-java` | DataStream API | `StreamExecutionEnvironment`, `DataStream` |
| `flink-clients` | 客户端 API | `ClusterClient`, `MiniCluster` |
| `flink-table-api-java` | Table API | `TableEnvironment`, `Table` |
| `flink-table-planner` | SQL 优化器 | `FlinkPlannerImpl`, `StreamPlanner` |
| `flink-table-runtime` | Table 运行时 | Built-in 函数、算子 |
| `flink-connectors` | 连接器 | `Source`, `Sink` 实现 |
| `flink-formats` | 数据格式 | `SerializationSchema`, `DeserializationSchema` |
| `flink-kubernetes` | K8s 部署 | `KubernetesResourceManager` |
| `flink-yarn` | YARN 部署 | `YarnResourceManager` |

---

## 5. 关键数据流

### 5.1 作业提交流程

```
用户代码
    │
    ▼ env.execute()
┌───────────────────────────────────────────────────────────────┐
│                    StreamGraph 生成                           │
│   StreamExecutionEnvironment.getStreamGraph()                 │
│   - 收集所有 Transformation                                   │
│   - 构建 StreamNode 和 StreamEdge                             │
└───────────────────────────────────────────────────────────────┘
    │
    ▼ StreamGraphTranslator
┌───────────────────────────────────────────────────────────────┐
│                    JobGraph 生成                              │
│   - 算子链优化 (Operator Chaining)                            │
│   - 生成 JobVertex 和 JobEdge                                 │
│   - 序列化 StreamConfig                                       │
└───────────────────────────────────────────────────────────────┘
    │
    ▼ 通过 ClusterClient 提交
┌───────────────────────────────────────────────────────────────┐
│                  Dispatcher 接收作业                          │
│   - 创建 JobMaster                                            │
│   - 初始化 ExecutionGraph                                     │
└───────────────────────────────────────────────────────────────┘
    │
    ▼ JobMaster.scheduleExecutionGraph()
┌───────────────────────────────────────────────────────────────┐
│                  ExecutionGraph 生成                          │
│   - 根据并行度展开 ExecutionVertex                            │
│   - 创建 Execution (任务实例)                                 │
│   - 建立 ExecutionEdge (数据交换)                             │
└───────────────────────────────────────────────────────────────┘
    │
    ▼ Scheduler.startScheduling()
┌───────────────────────────────────────────────────────────────┐
│                    任务调度执行                                │
│   - 申请 Slot (ResourceManager)                               │
│   - 部署 Task 到 TaskManager                                  │
│   - 启动数据处理                                               │
└───────────────────────────────────────────────────────────────┘
```

### 5.2 Checkpoint 流程

```
┌─────────────────────────────────────────────────────────────────┐
│                   CheckpointCoordinator (JobManager)            │
│   1. 触发 Checkpoint                                            │
│   2. 向所有 Source 发送 Barrier                                 │
└──────────────────────────────┬──────────────────────────────────┘
                               │ Barrier
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                        Source Task                              │
│   3. 收到 Barrier，快照状态                                     │
│   4. 向下游广播 Barrier                                         │
└──────────────────────────────┬──────────────────────────────────┘
                               │ Barrier + Data
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Intermediate Task                          │
│   5. Barrier 对齐 (Exactly-Once)                                │
│   6. 快照状态                                                   │
│   7. 继续向下游传递 Barrier                                     │
└──────────────────────────────┬──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                         Sink Task                               │
│   8. 快照状态                                                   │
│   9. 向 Coordinator 报告完成                                    │
└──────────────────────────────┬──────────────────────────────────┘
                               │ Ack
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                   CheckpointCoordinator                         │
│   10. 收集所有 Ack                                              │
│   11. 完成 Checkpoint                                           │
│   12. 通知所有 Task 可以提交 (两阶段提交)                       │
└─────────────────────────────────────────────────────────────────┘
```

### 5.3 状态访问流程

```
用户代码: state.value() / state.update()
    │
    ▼
┌───────────────────────────────────────────────────────────────┐
│              StateDescriptor + RuntimeContext                  │
│   - 通过 Descriptor 获取或创建 State                           │
└───────────────────────────────────────────────────────────────┘
    │
    ▼
┌───────────────────────────────────────────────────────────────┐
│                    KeyedStateBackend                           │
│   - HashMapStateBackend (内存)                                 │
│   - RocksDBStateBackend (磁盘)                                 │
│   - ForStStateBackend (新一代)                                 │
└───────────────────────────────────────────────────────────────┘
    │
    ▼
┌───────────────────────────────────────────────────────────────┐
│                      InternalState                             │
│   - ValueState<V>                                              │
│   - ListState<T>                                               │
│   - MapState<K, V>                                             │
│   - ReducingState<T>                                           │
│   - AggregatingState<IN, OUT>                                  │
└───────────────────────────────────────────────────────────────┘
```

---

## 6. 核心类索引

### 6.1 API 层入口

| 类名 | 位置 | 职责 |
|------|------|------|
| `StreamExecutionEnvironment` | flink-streaming-java | DataStream 作业入口 |
| `TableEnvironment` | flink-table-api-java | Table/SQL 作业入口 |
| `DataStream<T>` | flink-streaming-java | 流数据抽象 |
| `Table` | flink-table-api-java | 表数据抽象 |

### 6.2 运行时核心

| 类名 | 位置 | 职责 |
|------|------|------|
| `JobMaster` | runtime/jobmaster | 作业协调器 |
| `TaskExecutor` | runtime/taskexecutor | 任务执行器 |
| `ResourceManager` | runtime/resourcemanager | 资源管理 |
| `Dispatcher` | runtime/dispatcher | 作业分发 |
| `DefaultScheduler` | runtime/scheduler | 默认调度器 |
| `AdaptiveScheduler` | runtime/scheduler | 自适应调度器 |
| `CheckpointCoordinator` | runtime/checkpoint | 检查点协调 |

### 6.3 图结构

| 类名 | 位置 | 职责 |
|------|------|------|
| `StreamGraph` | streaming/api/graph | 逻辑流图 |
| `JobGraph` | runtime/jobgraph | 优化后的作业图 |
| `ExecutionGraph` | runtime/executiongraph | 物理执行图 |
| `JobVertex` | runtime/jobgraph | 作业图节点 |
| `ExecutionVertex` | runtime/executiongraph | 执行图节点 |

### 6.4 状态与存储

| 类名 | 位置 | 职责 |
|------|------|------|
| `StateBackend` | runtime/state | 状态后端接口 |
| `KeyedStateBackend` | runtime/state | 键控状态后端 |
| `RocksDBStateBackend` | state-backends/rocksdb | RocksDB 实现 |
| `CheckpointStorage` | runtime/state | 检查点存储 |

### 6.5 RPC 通信

| 类名 | 位置 | 职责 |
|------|------|------|
| `RpcService` | flink-rpc | RPC 服务抽象 |
| `RpcGateway` | flink-rpc | RPC 网关接口 |
| `TaskExecutorGateway` | runtime/taskexecutor | TM 通信接口 |
| `JobMasterGateway` | runtime/jobmaster | JM 通信接口 |
| `ResourceManagerGateway` | runtime/resourcemanager | RM 通信接口 |

---

## 7. 常见任务指南

### 7.1 添加新的内置函数

```
1. 定义函数签名
   位置: flink-table/flink-table-common/src/main/java/org/apache/flink/table/functions/

2. 实现运行时逻辑
   位置: flink-table/flink-table-runtime/src/main/java/org/apache/flink/table/runtime/functions/

3. 注册到函数目录
   位置: flink-table/flink-table-planner/

4. 添加测试
   位置: flink-table/flink-table-planner/src/test/java/
```

### 7.2 添加新的配置选项

```
1. 定义 ConfigOption
   位置: 相关模块的 *Options.java 文件

   示例:
   public static final ConfigOption<Integer> MY_OPTION =
       ConfigOptions.key("my.config.option")
           .intType()
           .defaultValue(100)
           .withDescription("Description of my option");

2. 在代码中使用
   configuration.get(MY_OPTION);

3. 更新文档
   位置: docs/content/docs/deployment/config.md
```

### 7.3 添加新的 Source 连接器

```
1. 实现 Source 接口 (FLIP-27 新接口)
   - Source<T, SplitT, EnumChkT>
   - SourceReader<T, SplitT>
   - SplitEnumerator<SplitT, EnumChkT>
   - SourceSplit

2. 实现 Table Source (可选)
   - DynamicTableSourceFactory
   - ScanTableSource

3. 添加测试
   - 单元测试: *Test.java
   - 集成测试: *ITCase.java

参考: flink-connectors/flink-connector-datagen/
```

### 7.4 修复调度相关 Bug

```
关键代码路径:
flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/
├── DefaultScheduler.java           # 默认调度器
├── SchedulerBase.java              # 调度器基类
├── ExecutionVertexOperations.java  # 顶点操作
├── strategy/                       # 调度策略
│   ├── EagerSchedulingStrategy.java
│   └── LazyFromSourcesSchedulingStrategy.java
└── adaptive/                       # 自适应调度
    └── AdaptiveScheduler.java

调试建议:
1. 启用 DEBUG 日志: log4j.logger.org.apache.flink.runtime.scheduler=DEBUG
2. 使用 MiniCluster 编写测试用例
3. 关注 ExecutionGraph 状态转换
```

---

## 8. 调试技巧

### 8.1 本地调试配置

```java
// 在 IDE 中运行作业
StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment();
env.setParallelism(1);  // 便于调试
env.enableCheckpointing(5000);

// 使用 MiniCluster
Configuration config = new Configuration();
config.setInteger(TaskManagerOptions.NUM_TASK_SLOTS, 4);
MiniClusterWithClientResource cluster = new MiniClusterWithClientResource(
    new MiniClusterResourceConfiguration.Builder()
        .setConfiguration(config)
        .setNumberTaskManagers(2)
        .setNumberSlotsPerTaskManager(2)
        .build()
);
```

### 8.2 日志配置

```properties
# conf/log4j.properties
log4j.rootLogger=INFO, file

# 调试特定组件
log4j.logger.org.apache.flink.runtime.scheduler=DEBUG
log4j.logger.org.apache.flink.runtime.checkpoint=DEBUG
log4j.logger.org.apache.flink.runtime.taskexecutor=DEBUG
```

### 8.3 Metrics 监控

```java
// 注册自定义 Metric
getRuntimeContext().getMetricGroup()
    .counter("myCounter")
    .inc();

getRuntimeContext().getMetricGroup()
    .gauge("myGauge", () -> currentValue);
```

### 8.4 常用断点位置

| 场景 | 断点位置 |
|------|----------|
| 作业提交 | `Dispatcher.submitJob()` |
| 调度启动 | `DefaultScheduler.startScheduling()` |
| 任务部署 | `TaskExecutor.submitTask()` |
| Checkpoint 触发 | `CheckpointCoordinator.triggerCheckpoint()` |
| 状态快照 | `AbstractKeyedStateBackend.snapshot()` |
| 故障恢复 | `DefaultScheduler.handleGlobalFailure()` |

---

## 9. 进阶资源

### 9.1 设计文档 (FLIPs)

重要的 FLIP 文档:

| FLIP | 标题 | 关注点 |
|------|------|--------|
| FLIP-6 | Deployment and Process Model | 部署模型重构 |
| FLIP-27 | Source Interface Refactoring | 新 Source API |
| FLIP-143 | Unified Sink API | 新 Sink API |
| FLIP-131 | State Processor API | 状态处理 |
| FLIP-92 | Pipelined Region Scheduling | 流水线调度 |

查阅地址: https://cwiki.apache.org/confluence/display/FLINK/

### 9.2 架构决策记录

- 为什么选择 Akka 作为 RPC: 历史原因，正在迁移
- 为什么使用 Calcite: SQL 标准支持、优化器成熟
- 为什么需要 Checkpoint Barrier: 保证 Exactly-Once

### 9.3 社区资源

- **开发者邮件列表**: dev@flink.apache.org
- **用户邮件列表**: user@flink.apache.org
- **JIRA**: https://issues.apache.org/jira/projects/FLINK
- **GitHub**: https://github.com/apache/flink

### 9.4 推荐阅读顺序

**第一周:**
1. `CLAUDE.md` - 项目概览
2. `docs/content/docs/concepts/` - 核心概念
3. `flink-examples/` - 示例代码

**第二周:**
1. `StreamExecutionEnvironment.java` - 入口点
2. `StreamGraph.java` → `JobGraph.java` - 图转换
3. `DefaultScheduler.java` - 调度逻辑

**第三周:**
1. `CheckpointCoordinator.java` - Checkpoint
2. `KeyedStateBackend.java` - 状态
3. `TaskExecutor.java` - 任务执行

---

## 附录 A: 术语表

| 术语 | 解释 |
|------|------|
| **JobManager** | 集群主节点，负责协调作业执行 |
| **TaskManager** | 工作节点，执行具体任务 |
| **JobGraph** | 优化后的逻辑作业图 |
| **ExecutionGraph** | 物理执行图，包含并行度信息 |
| **Checkpoint** | 分布式一致性快照 |
| **Savepoint** | 手动触发的持久化快照 |
| **State Backend** | 状态存储后端 |
| **Slot** | TaskManager 的资源单位 |
| **Operator Chain** | 算子链，优化执行效率 |
| **Barrier** | Checkpoint 边界标记 |

## 附录 B: 快捷命令

```bash
# 快速构建（跳过测试和UI）
alias flink-build='./mvnw clean package -DskipTests -Dfast -Pskip-webui-build'

# 构建单个模块
alias flink-module='./mvnw clean package -DskipTests -pl'

# 运行单个测试
alias flink-test='./mvnw test -pl flink-runtime -Dtest='

# 启动本地集群
alias flink-start='./build-target/bin/start-cluster.sh'
alias flink-stop='./build-target/bin/stop-cluster.sh'
```

---

*文档版本: 1.0*
*最后更新: 2026-01-23*
*维护者: Flink Community*
