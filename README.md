# Health Data Warehouse

个人项目。用三家虚构提供方的患者、就诊和检验记录验证摄取、去重、分区和质量对账。所有记录由生成器创建。

本地验收覆盖三种输入、双通道规范化、DuckDB 和 Spark 去重、两次重跑对账与五个查询。AWS 基础设施和演示命令已实现并通过静态校验，真实端到端、Athena 性能、云端重跑和 Cost Explorer 费用待验收。

## 架构

```mermaid
flowchart LR
    Providers["合成提供方 CSV / JSONL / 类 HL7"]
    Providers --> Local["本地 Python 解析"]
    Local --> Duck["DuckDB 共享转换与质量 SQL"]
    Duck --> Parquet["本地 Parquet · provider/date 分区"]

    Providers -. P1 批量 .-> Raw["S3 raw"]
    Providers -. P1 实时 .-> Kinesis["Kinesis Data Streams"]
    Kinesis -.-> Lambda["Lambda 校验和归一化"]
    Lambda -.-> Raw
    Raw -. P2 .-> Glue["Glue Spark 映射、去重和质量对账"]
    Glue -.-> Curated["S3 curated Parquet"]
    Curated -. P3 .-> Catalog["Glue Data Catalog"]
    Catalog -.-> Athena["Athena"]
```

实线为已运行的本地路径，虚线为 AWS 阶段。

## 本地运行

需要 Python 3.12 和 uv。Terraform 静态检查另外需要 Terraform 1.11 及以上版本。

```bash
uv sync --locked
./scripts/demo-local.sh
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked python -m unittest discover -s tests -v
terraform -chdir=terraform init -backend=false
terraform -chdir=terraform fmt -check
terraform -chdir=terraform validate
```

运行目录在 `runs/` 下。原始清单 `raw/manifest.json` 记录每个文件的行数、实际字节和预置重复行数。结果位于 `output/curated/provider=…/date=…/`，对账位于 `output/quality.json`，五个查询及延迟位于 `query-report.json`。用 `./scripts/demo-local.sh 6000000` 运行目标规模。大规模运行需要为原始文件、中间文件和 Parquet 预留磁盘空间。

可以直接查询 Parquet，将下面的 `demo-XXXXXX` 替换为脚本打印的目录。

```sql
SELECT provider, resource_type, count(*) AS rows
FROM read_parquet('runs/demo-XXXXXX/output/curated/**/*.parquet')
GROUP BY provider, resource_type
ORDER BY provider, resource_type;
```

## 字段映射

三种格式共用同一解码契约。类 HL7 是带段名的合成管道分隔文本，JSONL 使用 FHIR 风格字段。

| 统一字段 | provider_a CSV | provider_b JSONL | provider_c 类 HL7 |
| --- | --- | --- | --- |
| resource_type | type | resourceType | 段名 PID / PV1 / OBX |
| record_id | id | id | 第 2 个字段 |
| patient_id | patient | subject.reference | 第 3 个字段 |
| encounter_id | encounter | encounter.reference | 第 4 个字段 |
| event_ts | recorded | meta.lastUpdated | 第 5 个字段 |
| code | code | code.coding[0].code | 第 6 个字段 |
| result_value | value | valueQuantity.value | 第 7 个字段 |
| result_unit | unit | valueQuantity.unit | 第 8 个字段 |
| note | note | note[0].text | 第 9 个字段 |

`provider` 来自摄取源，`date` 取 UTC 事件日期。记录的主键是 `(provider, resource_type, record_id)`。患者记录自引用，就诊记录关联患者，检验记录关联患者和就诊。生成器用 `--note-bytes` 控制文本字段大小，报告按实际文件大小计算。原始大小和 Parquet 大小分别报告。

## P0 验收实测

| 项目 | 冒烟运行 | 规模运行 |
| --- | ---: | ---: |
| 实际原始文件大小 | 8,999,472 B | 5,444,859,528 B |
| 原始记录 | 10,000 | 6,000,000 |
| 去重记录 | 100 | 60,000 |
| Curated 记录 | 9,900 | 5,940,000 |
| 重复主键 | 0 | 0 |
| 关键字段空值率 | 0% | 0% |
| Parquet 文件总大小 | 554,035 B | 170,742,331 B |
| 生成耗时 | 0.195 s | 79.306 s |
| 本地转换、对账和写出耗时 | 0.707 s | 136.714 s |

数据由 seed 42 生成。表格记录每种规模的一次本地运行。耗时为 Bash `time` 的墙钟时间。Athena p95 和 Cost Explorer 实际花费尚无数据。

## P1 AWS 摄取

在有 Terraform 部署权限的 AWS 沙盒中，复制 `terraform/demo.example.tfvars` 到 `terraform/demo.tfvars`，填入部署区域。通过 AWS 默认凭证链选择你的沙盒身份。

```bash
terraform -chdir=terraform init
terraform -chdir=terraform apply -var-file=demo.tfvars
```

小样本把每家的第一个分片经 Kinesis 发送。Lambda 校验每行并以分片编号和片段编号将统一 JSONL 写入 S3，其余分片直接上传 S3。生产者核对两个前缀下的对象，再写入摄取清单。

```bash
run="ingest-$(date -u +%Y%m%d%H%M%S)"
uv run --locked python -m health_warehouse.generate "runs/$run/raw" \
  --rows 10000 --shard-rows 1000
uv run --locked python -m health_warehouse.ingest "runs/$run/raw" \
  --region "$AWS_REGION" --run "$run" \
  --bucket "$(terraform -chdir=terraform output -raw warehouse_bucket)" \
  --stream "$(terraform -chdir=terraform output -raw raw_stream)"
```

运行前将 `AWS_REGION` 设为 `demo.tfvars` 中的区域。第一条摄取命令打印合成原始数据统计，第二条打印实际通过两个通道确认的对象数和行数，以及供下游读取的 `manifests/<run>.json` 对账信息。重试同一次摄取时使用相同文件、运行 ID 和分片参数。

```bash
terraform -chdir=terraform destroy -var-file=demo.tfvars
```

销毁会清空并删除此次 Terraform 创建的仓库桶。P1 的实测记录目前来自本地替身，实际 Kinesis 到 Lambda 的投递和 AWS 费用待跑。

## 设计取舍

- 本地使用 DuckDB 验证输入、转换和对账，在 AWS 部署前发现 schema 不一致。Spark 将复用 `sql/curated.sql` 的转换定义和 `sql/quality.sql` 的质量定义。
- 先去除规范化后完全相同的记录。若同一主键出现不同内容，质量检查会阻止发布，避免用到达顺序决定保留哪个版本。
- 分区仅使用提供方和 UTC 日期，资源类型作为列保留。数据量扩大后，优先用 Spark 指标核实去重 shuffle 和分区写入是否成为瓶颈，再调整重分区和文件合并策略。这个判断需要用云端测量验证。

## 两分钟本地演示

运行 `./scripts/demo-local.sh`，从清单展示三家的输入行数和预置重复记录。打开 `output/quality.json` 核对进入 Parquet 的行数、主键唯一性和关键字段空值率。最后运行上面的查询，展示跨格式统一后按提供方和资源类型统计的结果。

## P2 Spark ETL

Spark 和 DuckDB 共用转换与质量 SQL。Glue 的输入包括直接落盘的提供方原始文件，以及经 Lambda 校验和归一化的流式 JSONL。质量检查通过后，Glue 将分区 Parquet 写到此次执行的独立前缀，并保存对账报告。Terraform 静态校验覆盖 Glue 作业和所需资源。

```bash
uv sync --locked --group spark
PYTHONPATH="$PWD" uv run --locked --group spark python scripts/verify-spark.py runs/spark-demo --repeat
```

本地混合通道实测输入 10,000 行。Spark 两次各写入 9,900 行，均去除 100 条重复记录，重复主键与关键字段空值均为 0。两次 Parquet 输出分别和 DuckDB 对比，双向逐行差集均为 0。运行详情写入 `runs/spark-demo/report.json`。

## P3 查询

Terraform 定义了 Glue Catalog 表和 Athena 工作组。Glue 在写出通过质量检查的快照后更新 Catalog 位置，Athena 使用同一张表查询。五条 SQL 同时通过本地 DuckDB 执行。

```bash
uv run --locked python -m health_warehouse.queries local runs/demo-XXXXXX/output/curated
```

同一份 5,940,000 行、170,742,331 B 的本地 Parquet 各执行三次。下表为客户端执行并取回结果的 DuckDB 墙钟时间，p95 按最近秩计算。

| 查询 | 三次本地延迟（ms） | 本地 p95（ms） |
| --- | --- | ---: |
| 提供方活动统计 | 69.3 / 50.8 / 52.7 | 69.3 |
| 检验时间趋势 | 12.7 / 9.7 / 10.1 | 12.7 |
| HbA1c 分布 | 118.1 / 52.4 / 47.5 | 118.1 |
| 患者检验次数 Top N | 226.5 / 155.5 / 140.8 | 226.5 |
| 质量汇总 | 711.9 / 552.4 / 385.5 | 711.9 |

Athena 和 AWS 成本依然待实测。查询代码关闭 Athena 结果复用，并分别记录客户端墙钟、Athena 执行耗时和扫描字节数。

## P4 质量、AWS 端到端与费用

部署完成后，一条命令生成数据、跑双通道摄取、执行两次 Glue 作业并执行五组 Athena 查询。

```bash
run="warehouse-$(date -u +%Y%m%d%H%M%S)"
uv run --locked python -m health_warehouse.aws_demo "runs/$run" \
  --run "$run" --region "$AWS_REGION"
```

演示默认采用较小样本。运行规模验收时添加 `--rows 6000000 --shard-rows 100000`。报告记录实际原始字节和行数、两次质量检查、同输入的逐行差集检查及 Athena 耗时。Glue 跑完并通过核对后才更新 Catalog。每次输出写到独立前缀，Athena 查询指向当前通过验收的版本。

在演示前启用 `Project` 成本分配标签。账单数据可用后，用覆盖演示日期的 UTC 窗口执行。结束日期不包含在窗口中。

```bash
uv run --locked python -m health_warehouse.cost \
  --project health-data-warehouse --start YYYY-MM-DD --end YYYY-MM-DD
```

| AWS 验收项 | 当前记录 |
| --- | --- |
| 双通道实测与 Glue 幂等性 | 待 AWS 沙盒验收 |
| Athena 五条查询 p95 | 待实测 |
| Cost Explorer 演示花费 | 待产生且可归因的账单 |

查询程序保留 Cost Explorer 的 `Estimated` 状态，账单缺失时输出空值。用 `terraform -chdir=terraform destroy -var-file=demo.tfvars` 清理演示资源。

## 两分钟 AWS 演示讲稿

有已验收的 AWS 运行时，先展示 `aws-report.json` 的原始大小、三家提供方和两个摄取渠道。再指给观众看同一 run ID 对应的两次 Glue 报告和逐行重跑检查。最后在 Athena 打开工作组的提供方统计和质量查询，对照提交记录里的 p95、扫描字节及 Cost Explorer 账单。当前可完整演示 README 上方的本地版本。

## 面试练习

1. **最难的决策**。规范化后对完整记录去重，再对复合主键执行唯一性检查。一条记录多次投递会得到同一结果，同键异值会卡在质量门槛。分享实测的两次 Spark 输出逐行对账，以及 DuckDB 如何复用了同一套转换 SQL。
2. **一次返工**。6 百万行原始分片写占了 5.44 GB，后续同一 Cloud 环境的容器构建暴露了磁盘压力。保留了原始清单和 Parquet，用生成器复刻输入。重做本地大规模工作流时会先为 raw、临时区、curated 和容器缓存分别设定空间预算，再把中间文件的生命周期写进脚本。
3. **规模大十倍**。先用 Spark stage 指标检验 Python 解析、全行去重 shuffle 及分区小文件的耗时，再把传输格式逐步靠近 Spark 原生读取，按提供方和日期增量重算，控制每个分区的文件数。Kinesis 扩分片由吞吐和积压触发，Athena 侧按实际扫描量验证分区策略。
