# Citi Bike 离线与实时数仓

基于纽约 Citi Bike 历史骑行数据及 GBFS 实时站点数据，构建离线增量数仓、实时计算、站点画像融合及需求预测工程。

## 技术栈

Python · SQL · Hadoop/HDFS · Hive · Spark 3.5.8 · Kafka 3.9.2 · Flink 1.20.3 · MySQL · Airflow · Docker Compose

## 系统架构

```mermaid
flowchart TD
 A[历史骑行数据] --> B[HDFS Raw / ODS]
 B --> C[Spark ETL]
 C --> D[DWD / DIM / DQ]
 D --> E[DWS / ADS]
 E --> F[历史站点画像]
 E --> G[需求预测]
 H[GBFS API] --> I[Python Producer]
 I --> J[Kafka ODS]
 J --> K[Flink Clean]
 K --> L[Kafka DWD]
 L --> M[Flink Aggregate]
 M --> N[MySQL]
 M --> O[HDFS Archive]
 F --> P[离线实时融合]
 N --> P
 Q[Airflow] -.-> C
 Q -.-> I
```

## 核心功能

- 离线：ODS、DWD、DIM、DWS、ADS 分层；订单清洗、站点事件拆分、月度增量处理、跨月分区重算及批次重复执行检查。
- 实时：Kafka 解耦采集与计算；Flink Keyed State 去重及状态关联、Watermark、5/15 分钟窗口、JDBC Upsert、Checkpoint 与 Kafka 事务恢复。
- 融合：通过站点 ID、标准化名称和地理距离建立映射，关联历史客流与实时库存压力。
- 工程化：Docker Compose 部署、Airflow 调度、Shell 运行入口及验收脚本。

## 项目结构

| 目录 | 职责 |
|---|---|
| config | 批次及运行参数 |
| deploy | 基础组件部署配置 |
| src / sql | 离线数仓及预测 |
| realtime | 实时采集、计算及融合 |
| engineering | Airflow DAG 与任务管理 |
| scripts | 运行、部署及测试脚本 |
| docs | 运行文档及依赖清单 |
| jobs | 实验任务 |

## 原实验环境验收结果

| 指标 | 结果 |
|---|---|
| 历史数据范围 | 2025 年 1—3 月 |
| 最新站点记录 | 2,521 |
| 故障恢复测试事件 | 10,080 |
| 测试中重复 DWD 事件 | 0 |
| 历史画像匹配覆盖率 | 2,054 / 2,521（81.48%） |
| 需求预测站点 | 100 |

故障恢复结果仅针对已执行的测试场景，不代表所有故障条件下均能保证端到端 Exactly Once。

## 部署与运行

- [工程化说明](README_ENGINEERING.md)
- [增量数仓说明](README_INCREMENTAL.md)
- [运行手册](docs/PROJECT_RUNBOOK.md)
- [外部 JAR 清单](docs/jar-dependencies.txt)
- [JAR 校验值](docs/jar-checksums.sha256)

仓库排除原始数据、凭证、运行日志及第三方 JAR。运行前需准备基础服务、本地凭证及外部依赖。实时依赖准备逻辑见 `scripts/realtime/prepare_rt_b.sh`；Spark Hive 客户端依赖需另行准备。当前为单机容器化实验项目源码展示版本，尚未验证从空白环境克隆后的独立部署复现。

## 数据来源

- https://citibikenyc.com/system-data
- https://gbfs.citibikenyc.com/gbfs/gbfs.json
