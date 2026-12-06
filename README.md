# 业务报表自动采集与飞书多维表格同步工具（RPA + ETL）

> **项目说明**：本项目为我在**蔚来（NIO）业务运营实习期间**所做自动化同步工具的**脱敏重构版本**（开发阶段结合 AI 辅助编程完成）。真实业务场景中上游台账涉及 **70~80+ 个业务与选装字段**，本仓库中的 20+ 个通用商品/展品库存字段仅为**脱敏代表性演示示例**；所有内部系统地址、账号凭证、飞书密钥及企业专有字段均已彻底剥离，并内置了无需任何凭证即可体验的离线演示（`demo`）。  
> 业务背景、四大运营痛点拆解与解决思路请参阅：[项目落地方案.md](项目落地方案.md)。

---

## 1. 解决什么核心业务痛点？

日常业务运营中，团队常依赖飞书多维表格做跨部门协同与看板，但数据需每天从内部后台人工导出整理。本工具重点解决以下 4 个高频痛点：

1. **告别每日重复导表**：自动完成后台登录（支持会话复用）、触发导出、轮询等待生成并下载到本地，无需人工盯守下载中心；
2. **自动清洗杂乱表格**：通过配置文件管理“Excel 列名 → 飞书字段名”映射，自动处理中英文布尔（`"是"`/`"否"`/`"√"`）、带货币符号价格、科学计数法编码、多选标签与异常日期；
3. **增量同步且保护手工记录**：按业务主键（如 `库存编号`）做差异对比，只同步新增、变更与下架数据，同时**永久保留一线同事手工补充的无主键行**，并自动跳过飞书公式列与关联列；
4. **安全预检与变更可预览**：先完成本地文件读取与校验再触碰远端表格，防止异常空表误删线上数据；支持 `--dry-run` 预演变更清单，失败记录自动导出 JSON 方便排查。

---

## 2. 核心功能与业务流程

```mermaid
flowchart LR
    A["1. 自动导出报表<br/>登录后台 + 轮询等待下载"] --> B["2. 清洗与字段对齐<br/>按配置文件映射表头并清洗格式"]
    B --> C["3. 差异对比 (Diff)<br/>识别新增 / 变更 / 下架数据"]
    C --> D["4. 安全同步飞书<br/>批量写入并保留手工补充行"]
```

- **配置化字段治理（`config/mapping.example.yaml`）**：业务人员可直接在 YAML 配置中调整主键、同步模式（增量 `incremental` / 全量 `full-replace`）及字段映射关系，废弃列或只读公式列设为 `null` 即自动忽略；
- **零凭证离线演练（`demo`）**：内置离线内存模拟器和 Day 1 / Day 2 两份合成台账，无需连接真实后台或飞书即可完整验证清洗、增量差分与手工行保护效果；
- **灵活的运行模式**：支持仅导出（`export`）、仅同步本地文件（`sync`）、预览变更（`--dry-run`）和端到端全流程（`run`）。

---

## 3. 目录结构

```text
feishu-bitable-etl-pipeline/
├── 项目落地方案.md                  # 面向业务与面试的痛点拆解、方案设计与演进思路
├── README.md                       # 本项目概览与快速上手指南
├── config/
│   └── mapping.example.yaml        # 脱敏通用库存台账字段映射与导出配置模板
├── pipeline/                       # 核心自动化流水线包
│   ├── __main__.py                 # CLI 入口（demo / export / sync / run / --dry-run）
│   ├── config.py                   # .env 凭证读取与映射配置校验
│   ├── exporter.py                 # Playwright 自动登录、状态轮询与报表下载
│   ├── transformer.py              # Excel 读取、字段映射与多类型数据清洗
│   ├── feishu_client.py            # 飞书多维表格接口封装与离线内存模拟器
│   ├── sync_engine.py              # 主键 Diff/Upsert 增量同步与失败落盘引擎
│   └── mock_demo.py                # Day 1 / Day 2 离线业务演示数据生成与运行脚本
├── tests/
│   └── test_pipeline.py            # 14 项自动化校验测试（配置、脏数据、分页与并发容错）
├── requirements.txt                # 运行依赖
└── .env.example                    # 飞书应用凭证与后台账号配置模板
```

---

## 4. 快速开始

### 4.1 安装依赖

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

*(如需连接真实后台自动下载报表，额外执行 `playwright install chromium` 安装浏览器内核。)*

### 4.2 一键运行离线业务演示与测试（无需任何凭证）

```bash
# 运行 Day 1 初始化导入 + Day 2 增量同步演示
python3 -m pipeline demo

# 运行 14 项自动化校验测试
python3 -m unittest discover -s tests -v
```

### 4.3 接入真实飞书多维表格

```bash
# 1. 填写飞书应用凭证、表格 ID 及后台账号信息
cp .env.example .env

# 2. 复制并按需调整字段映射配置
cp config/mapping.example.yaml config/mapping.yaml

# 3. 预览本地 Excel 同步变更（不修改线上表格）
python3 -m pipeline --config config/mapping.yaml sync --file path/to/data.xlsx --dry-run

# 4. 正式执行增量同步
python3 -m pipeline --config config/mapping.yaml sync --file path/to/data.xlsx

# 5. 一键执行「自动导出 + 自动同步」全流程
python3 -m pipeline --config config/mapping.yaml run
```
