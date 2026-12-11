# Health Data Warehouse

个人项目。用三家虚构提供方的患者、就诊和检验记录验证摄取、去重、分区和质量对账。所有记录由生成器创建。

P0 提供可运行的本地流程及通过静态校验的 Terraform 骨架。AWS 端到端、Athena 性能、Cost Explorer 费用和云端重跑幂等性仍待验证。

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

运行目录在 `runs/` 下。原始清单 `raw/manifest.json` 记录每个文件的行数、实际字节和预置重复行数。结果位于 `output/curated/provider=…/date=…/`，对账位于 `output/quality.json`。用 `./scripts/demo-local.sh 6000000` 生成目标规模的本地样本。大规模运行需要为原始文件、中间文件和 Parquet 预留磁盘空间。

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

| 项目 | 冒烟运行 |
| --- | ---: |
| 实际原始文件大小 | 8,999,472 B |
| 原始记录 | 10,000 |
| 去重记录 | 100 |
| Curated 记录 | 9,900 |
| 重复主键 | 0 |
| 关键字段空值率 | 0% |
| Parquet 文件总大小 | 554,035 B |

数据由 seed 42 生成。Python 测试、Ruff 检查和 Terraform 静态校验见阶段提交。Athena p95 和 Cost Explorer 实际花费尚无数据。

## 设计取舍

- 本地使用 DuckDB 验证输入、转换和对账，在 AWS 部署前发现 schema 不一致。Spark 将复用 `sql/curated.sql` 的转换定义和 `sql/quality.sql` 的质量定义。
- 先去除规范化后完全相同的记录。若同一主键出现不同内容，质量检查会阻止发布，避免用到达顺序决定保留哪个版本。
- 分区仅使用提供方和 UTC 日期，资源类型作为列保留。数据量扩大后，优先用 Spark 指标核实去重 shuffle 和分区写入是否成为瓶颈，再调整重分区和文件合并策略。这个判断需要用云端测量验证。

## 两分钟本地演示

运行 `./scripts/demo-local.sh`，从清单展示三家的输入行数和预置重复记录。打开 `output/quality.json` 核对进入 Parquet 的行数、主键唯一性和关键字段空值率。最后运行上面的查询，展示跨格式统一后按提供方和资源类型统计的结果。
