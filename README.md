# 淘宝用户行为分析与实时推荐

项目使用天池 UserBehavior 数据。Spark 在 HDFS 上完成清洗、会话级 CVR 统计、ItemCF 与隐式 ALS 训练、CatBoost 重排和购买标签评估。Flink 通过 Kafka 接收行为，更新短期用户兴趣和分钟热榜，用本地 SQLite 索引召回商品，再用 CatBoost 生成个性化 Top 10。推荐快照和 Kafka 位点通过一次 MySQL 存储过程调用提交。

| 路径 | 实现 |
| --- | --- |
| `offline/` | Spark 离线训练、对照评估、模型索引及回放数据导出 |
| `scale-v4/` | Flink 实时推荐、JVM 热度计算、Flask 查询接口及在线回放评测 |
| `ops/`、`sql/` | 运行环境、模型发布、JAR 构建和数据库初始化 |

## 离线训练

已有 Hadoop/HDFS 和 Spark Standalone 的 Linux 集群可运行这些脚本。正式运行使用 Spark 3.5.9、Python 3.8 和 Java 8。原部署的 HDFS 与 Spark 主节点名为 `master`，环境路径分别为 `/usr/local/hadoop` 和 `/usr/local/spark`。

在 Spark 主节点的 `offline/` 目录下执行，将天池原始压缩包放在 `offline/input/UserBehavior.csv.zip`。

```bash
cd offline
python3.8 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
bash ops/ingest-official.sh
bash ops/run-offline.sh
/usr/local/spark/bin/spark-submit --master spark://master:7077 ops/export_official_replay.py
/usr/local/spark/bin/spark-submit --master spark://master:7077 ops/export_scale_replay.py
```

离线结果写到 HDFS 的 `/user/hadoop/taobao-rec`。购买标签使用查询锚点后 2 小时主窗口及 30 分钟副窗口。CVR 按同一用户、会话、商品的先浏览后购买计算。

## 实时部署

在线服务使用 Java 17、Python 3.9、Flink 2.2.1、Kafka 4.1.2 和 MySQL 8，构建 JAR 需要 JDK 17。原部署中，Kafka 和 MySQL 由 `wsy0859` 承载，`master` 运行 Flink JobManager，两台 Worker 各提供两个 TaskManager slot。`ops/bootstrap-scale-runtime.sh` 准备 Flink 和 Kafka 连接器，`ops/start-scale-flink.sh` 启动 JobManager 或 TaskManager，`ops/start-scale-bridge.sh` 管理跨 VPC 的 SSH 转发。部署脚本使用 `master`、`wsy0859` 主机名及原部署的私网地址，按实际集群配置这些地址和 SSH 主机别名。

在 Kafka 和 MySQL 节点的项目根目录放置 `runtime/flink-2.2.1`、`runtime/kafka_2.13-4.1.2`，然后初始化服务。`start-scale-storage.sh` 生成本地 MySQL 凭据。

```bash
python3.9 -m venv .venv
.venv/bin/python -m pip install -r scale-v4/requirements.txt
bash ops/build-stream-jar.sh
bash ops/start-scale-storage.sh
mysql --no-defaults --socket="$PWD/runtime/mysql-access/mysql.sock" -uroot \
  < scale-v4/sql/commit-recommendation.sql
bash ops/start-scale-kafka.sh 192.168.0.149
bash ops/publish-official.sh
```

在两台 TaskManager 上，使用离线 HDFS 输出的 `official-2017-v1-1202.sqlite`，放到 `/opt/taobao-flink/models/`。把发布配置选定的 `.cbm` 模型放到 Worker 上与 `model_release.ranker_file` 一致的路径，保证 TaskManager 用户有读权限。`publish-official.sh` 从 HDFS 读取离线模型和报表，登记 MySQL 模型发布信息。

## 在线回放与查询

在在线节点项目根目录准备以下回放输入后运行评测脚本。

| 回放档位 | 输入目录 | 来源 |
| --- | --- | --- |
| 500、1,000 条/秒 | `artifacts/official-online/` | HDFS `export/official-2017-v1/online-replay-1202-0530/` 的 `events`、`preload`、`manifest`，分别合并为同名 `.jsonl` 文件 |
| 命中评测 | `artifacts/official-online-scale/` | Spark 长回放导出的历史事件、用户预载、固定查询及标签。原部署在 `master` 上运行 `ops/transfer-scale-input.sh` 传输 |
| 5,000、10,000 条/秒 | `artifacts/official-online-scale-capacity/` | 从长回放截取约 70 万条行为，并保留到同一事件时间分钟的边界 |

```bash
export PYTHONPATH="$PWD/scale-v4"
.venv/bin/python -m taobao_rec.scale_input \
  artifacts/official-online-scale artifacts/official-online-scale-capacity
TAOBAO_HEAT_BASELINE_TAG='' bash scale-v4/ops/run-scale-suite.sh run1 \
  load500 load1000 load5000 load10000 quality
.venv/bin/python -m taobao_rec.plot_scale_results results/official-2017-v1/scale-run1
```

`TAOBAO_HEAT_BASELINE_TAG` 可指定已有回放批次，逐窗比较热榜内容。`quality` 将 Flink 实际落库的 Top 10 与固定购买标签匹配，输出 HitRate@10、Recall@10、NDCG@10 和 3 秒内命中率。`scale-v4/ops/verify_full_heat_batch.py` 可用全量输入重算热榜进行核对。

```bash
export TAOBAO_CONFIG="$PWD/etc/service-scale.json"
.venv/bin/python -m flask --app taobao_rec.api run --host 127.0.0.1 --port 5050
```

API 提供运行状态、用户推荐、热榜、CVR 及算法评估结果。运行数据和模型由上述流程生成。
