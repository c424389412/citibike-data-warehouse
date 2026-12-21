# Citi Bike 数仓：运行及验收说明（第四轮剩余重构）

## 安全边界与运行前提

当前基线是 2025 年 1、2 月已发布历史数据和两套模型；实时 TaskManager 故障恢复曾在服务器上通过四轮 GBFS 采集、10,080 条唯一状态事件对账。现在周期采集及监控暂停。保留现有 Kafka topic、group、Flink 作业名称、状态、HDFS checkpoint、MySQL 表及模型。`realtime/dws/rt_aggregate.py` 与已通过的 `scripts/tests/test_live_input_recovery.sh` 不改动。环境安装脚本中可能有服务器专用认证逻辑，不能用上传的脱敏副本覆盖。

系统盘 40 G、最近可用 6.9 G。HDFS 两个 DataNode 共用同一物理盘，不能将 DFS Remaining 当成独立物理容量。现有正式增量入口新批次准入 12 GiB，逐任务 8 GiB；此门槛并不保证运行中的峰值空间。候选全量重建要额外保留全部原始数据、仓库和模型，通常需要更大空间。任何真实写入前确认无并发旧版脚本、无活动离线任务；本轮不自动启动采集、不清理历史数据。

## 数据链路与主要表

| 组件/层 | 业务数据 | 粒度及口径 |
| --- | --- | --- |
| HDFS raw | `/bike-dw/raw/citibike/YYYYMM` | 月度 CSV、输入指纹 `_input.json`（旧月份可能没有） |
| ODS | `bike_dw.ods_trip_raw` | 原始骑行，`source_month` 分区，保留源 CSV |
| DWD | `dwd_trip_detail` | 每次骑行，`source_month` 分区，开始/结束时刻、时长、异常标记 |
| DIM/DQ | `dim_station_monthly`, `dim_station_name_map`, `dq_station_repair`, `dq_trip_audit_monthly`, `dq_station_quality_1h` | 月度站点维度、映射、端点修复、事件审计、小时质量 |
| DWD | `dwd_station_event` | 一个有效出发或到达端点，`event_date` 分区；键为 source_month/ride_id/event_type |
| DWS | `dws_station_flow_1h` | station_id/event_hour，出发、到达、净流出、会员与修复/异常计数 |
| ADS | `ads_station_demand_daily` | 站点/当地日期 |
| ADS 快照 | `ads_platform_daily`, `ads_hourly_pattern`, `ads_station_od`, `ads_station_profile`, `ads_station_pressure_daily`, `ads_station_quality_impact` + 版本后缀 | 分析范围内的平台、时间模式、OD、站点画像、压力与质量指标 |
| Forecast | `ads_forecast_station_scope`, `ads_station_forecast_features`, `ads_forecast_model_metrics`, `ads_forecast_evaluation`, `ads_station_forecast_result` + 版本后缀 | 训练期选 100 站点、17 特征；按时间分割；验证集选模型；测试集评价 |
| Real-time Kafka | `bike.rt.ods.station_information.v1`, `bike.rt.ods.station_status.v1`, `bike.rt.dwd.station_status.v1`, `bike.rt.dq.reject.v1` | GBFS 快照及清洗/拒绝事件 |
| MySQL | `rt_station_latest`, `rt_region_5m`, `rt_region_15m` | 最新站点状态，5/15 分钟区域窗口 |
| MySQL 融合 | `rt_history_profile`, `rt_station_history_bridge`, `rt_station_fusion` | 经验证历史画像与实时库存状态匹配；净库存变化不等于实际订单需求 |

业务日期和小时-of-day 为 America/New_York；时序特征按实际经过小时计算。接受普通纽约当地时间、以及具有真实纽约偏移的明确时间戳（例如回拨日 01:30-04:00 和 01:30-05:00）；没有偏移的重复小时仍拒绝，不能凭空还原。原始输入必须符合当前 CSV 字段契约；站点小时缺少事件的补零仍是建模假设，整个平台小时缺失会阻断。离线批处理不能代表实时订单预测。

## 运行入口

- `python3 scripts/offline/run_batch.py config/batch.local.json --check-only`：验证参数和输入存在。
- `python3 scripts/tests/accept_batch.py config/batch.local.json`：ZIP 检查、指纹、容量检查；默认不写入。
- `python3 scripts/tests/accept_batch.py config/batch.local.json --execute --preview-history`：正式顺序追加、完整产物核验、历史画像预览；默认不更新 MySQL 画像。`publish_history: true` 只适用于显式 `ingest` 模式，成功后另行核验并提交 MySQL 事务；失败可用同一批次配置重试。已存在的完成记录必须有可核对输入指纹。
- `python3 scripts/offline/rebuild_candidate.py config/rebuild.local.json`：历史重算候选计划，默认无集群写入。见下节。
- `bash scripts/realtime/publish_history_version.sh bYYYYMM --check-only`：历史画像预览。`--apply-latest` 在 MySQL 事务内拒绝分析结束日期倒退；相同分析结束日期的不同版本仍需用户明确指定。`--apply` 是原有显式切换入口，不执行此单调保护。
- `bash scripts/run_spark.sh predict_next_hour.py --batch bYYYYMM --target-hour 'YYYY-MM-DD HH:MM:SS'`：目标晚于历史模型分析区间，并具有目标前168小时平台历史时才生成预测。手动 Spark 调用需要已有 Master/Worker；批次与候选重建走共享生命周期管理。
- `bash scripts/tests/realtime_retention_review.sh`：只读 Kafka 保留配置、消费组 broker offset、MySQL 时间覆盖及 Flink checkpoint。Kafka broker offset 不能替代 checkpoint 中真实恢复位点。
- `bash scripts/tests/run_remaining_regression.sh --integration`：本地契约、源码语法、Spark 时区合成回归及正式源月份只读查询；不触发采集、故障注入、正式新批次或模型重训。

## 历史补录和更正：隔离候选重建

当前正式追加协议仅允许向后追加，依赖跨表 Hive 分区位置切换和 HDFS 日志，不能提供完整的多表原子提交。**不要修改旧月 CSV 或绕过 preflight 在正式库直接执行更正。**

本轮提供候选全量重算入口：完整、连续月份的 ZIP 清单（含更正版本），使用新 `rebuild_id`，独立数据库 `bike_dw_rebuild_<id>`、HDFS `/bike-dw/rebuilds/<id>`；生成现有分层代码的隔离副本，记录源文件 SHA256，不改变正式代码的业务计算。按月处理 ODS/DWD/DQ 和事件，再全量重算 DWS/ADS、训练三种模型、预测、核验全量对账、所有快照、模型加载、目录隔离与输入指纹。禁止遗漏正式库已有月份。候选验证成功后只写候选收据 `candidate_verified.json`，**不会将候选提升为正式库或更新 MySQL**。实际候选运行尚待服务器测试；候选失败保留诊断和产物，不自动删数据，不原地复用失败的 rebuild_id。

计划示例：复制 `config/rebuild.example.json` 为本机配置，填全所需月份及绝对路径，先运行不带 `--execute` 的命令。仅在扩容、确认无并发任务、所有 ZIP 可用且准备好测试时加 `--execute`。正式切换需要另行建立全局版本指针或维护窗口与可恢复的跨表切换协议，当前未实现，旧版本消费者继续使用正式 `bike_dw`。

## 实时状态与存储保留

现有 broker 配置 24h/64 MiB 每分区（实际 topic override 以检查输出为准）；聚合状态 TTL 24h，watermark 2 min，checkpoint 30s，5/15 分钟窗口。长时间停止采集与长时间停机不同：暂停输入仍保留运行中的作业和已有状态。恢复前检查 Kafka 保留边界、checkpoint、HDFS 与 MySQL；超过 retention 或状态 TTL 的恢复语义不能用本次 TaskManager 测试概括。JDBC 主键写入提供幂等式结果更新，不意味着所有 sink 端到端 exactly-once。

默认不清理 HDFS、Kafka、MySQL 或 Docker 缓存。需要根据保留周期、查询用途、可用恢复点、分区引用关系及实际增长量制定删除计划；当前没有自动清理任务。优先扩容后完成完整验收。

## 验收清单

已取得的服务器证据：三轮核心回归、两个版本模型重训、持续采集故障恢复、四类时间轴、旧时间戳歧义检测、100站点独立推断、历史画像预览、加固单元测试。此次新增的偏移解析、候选重建及融合调度改动需要验证。通过本地检查不能代替服务器集成。

最终冻结必须满足：真实顺序新增至少两批、重复执行、全量对账、跨年与夏令时实际输入契约、失败重试；候选历史补录与更正完整运行和正式切换策略；MySQL 实际历史切换/回滚；Airflow 手动与调度、恢复采集及离线实时联合验收；资源充足且保留策略明确。缺失原始 offset 的重复小时需要源方信息或经审计的数据治理策略。上述尚未全部完成，暂不宣称项目可冻结。
