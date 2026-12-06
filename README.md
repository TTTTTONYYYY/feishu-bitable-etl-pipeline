# 自动化数据采集与飞书多维表格增量同步流水线（Playwright RPA + Excel ETL）

> **项目定位**：面向日常业务运营自动化场景的通用 **RPA 采集 + 高速 Excel ETL + 飞书多维表格增量同步流水线**（脱敏开源版）。项目将“Web 后台自动登录导出 -> 多类型脏数据清洗与字段映射 -> 基于主键的 Diff/Upsert 同步”封装为模块化 CLI 工具，内置离线内存模拟器与自动化测试套件，无需外部凭证即可完成全链路验证。

---

## 1. 整体架构

流水线采用 **“RPA 智能抓取 -> 列裁剪高速 ETL -> 主键 Diff 增量同步”** 三段式架构，兼顾采集稳定性、解析吞吐量与远端写入安全性：

```mermaid
flowchart LR
    A["1. Playwright RPA<br/>(pipeline/exporter.py)"] -->|"复用 storage_state<br/>拦截图片字体 + 状态轮询"| B["2. 本地 Excel 快照<br/>(.xlsx 原子落盘)"]
    B -->|"calamine / openpyxl<br/>列裁剪 + 向量化字典转换"| C["3. 类型格式化与主键去重<br/>(pipeline/transformer.py)"]
    C -->|"Fail-Fast 校验<br/>拦截只读/公式列"| D{"4. 同步策略引擎<br/>(pipeline/sync_engine.py)"}
    D -->|"incremental (默认)"| E["计算主键 Diff<br/>Create / Update / Delete / Skip"]
    D -->|"full-replace"| F["全量收集可删 ID<br/>保留手工无主键行 -> 重建"]
    E --> G["5. Feishu Bitable Client<br/>(单一连接池 + 500/批并发 + 指数退避)"]
    F --> G
```

---

## 2. 核心设计亮点与工程实践

| 技术模块 | 核心设计与实现细节 |
|---|---|
| **配置与凭证解耦** | 敏感凭证全部收口至 `.env`（内置零依赖 `load_dotenv` 解析器），字段映射、批处理参数与页面选择器声明式配置在 `config/mapping.example.yaml`；加载阶段强校验目标字段唯一性与飞书 `500` 条批上限。 |
| **Fail-Fast 本地预检** | 严格遵循“先拉取目标 Schema 并完成本地 Excel 解析与非空校验，再触碰远端数据”的执行顺序，避免源文件缺失或格式异常导致线上表格误删。 |
| **主键 Diff/Upsert 同步** | 默认采用基于主键的增量差分策略，仅对新增、变更和下架行发起写请求，跳过未变更数据；同时自动识别并**永久保留无主键的手工补充记录**（`full-replace` 模式下同样生效）。 |
| **500/批高吞吐与失败落盘** | 全局复用单一 `lark.Client` 连接池与鉴权缓存，严格对齐飞书 `500` 条/批上限并发执行，配合指数退避重试；通过 `{future: batch}` 精确统计吞吐，失败批次自动持久化为 `output/failed_records_*.json`。 |
| **类型感知高速 ETL** | 优先使用 Rust 实现的 `calamine` 引擎读取工作簿（缺失时自动回退 `openpyxl`），在行遍历前完成无用列裁剪；精准处理中文布尔（`"是"`/`"否"`/`"√"`）、货币字符、科学计数法编码、毫秒级正时间戳与多选拆分，并自动跳过只读公式/关联字段。 |
| **智能状态轮询 RPA** | 通过 `storage_state` 持久化复用登录态，拦截图片/字体/媒体等静态资源以加速页面加载；采用短间隔状态轮询替代固定时长等待，任务就绪后立即触发下载并原子落盘。 |
| **离线沙箱与自动化测试** | 内置实现相同 API 约束（500 条上限校验、只读字段写拦截）的 `InMemoryBitableClient` 与合成数据生成器，配合 `unittest` 套件支持零凭证端到端演练与回归验证。 |

---

## 3. 项目结构

| 文件 / 目录 | 职责说明 |
|---|---|
| `pipeline/__main__.py` | 统一 CLI 入口，提供 `demo`、`export`、`sync`、`run` 四个子命令及 `--dry-run` 预演模式 |
| `pipeline/config.py` | 零额外依赖 `.env` 解析器、YAML 配置加载与强校验（拦截重复目标列及 `batch_size > 500`） |
| `pipeline/exporter.py` | Playwright RPA 导出器（无头模式、静态资源屏蔽、Cookie 复用、状态轮询与原子落盘） |
| `pipeline/transformer.py` | 高速 Excel ETL（`calamine` 优先、字段类型强格式化、只读字段过滤、主键去重） |
| `pipeline/feishu_client.py` | 抽象 `BitableClient` 接口、生产级 `FeishuBitableClient`（单连接 + 重试）与内存模拟器 `InMemoryBitableClient` |
| `pipeline/sync_engine.py` | `compute_diff` 增量差分器与 `SyncEngine` 并发批处理引擎（含失败记录 JSON 导出） |
| `pipeline/mock_demo.py` | 离线演示数据生成器（生成 Day 1 / Day 2 含边界脏数据的脱敏台账并驱动端到端验证） |
| `config/mapping.example.yaml` | 脱敏通用商品/展品库存映射配置模板 |
| `tests/test_pipeline.py` | `unittest` 自动化测试套件（覆盖配置校验、脏数据清洗、>500 条分页批处理、并发失败统计与端到端 demo） |

---

## 4. 快速开始

### 4.1 环境安装

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 如需启用 Playwright 自动导出功能，额外安装浏览器内核：
playwright install chromium
```

### 4.2 零凭证运行离线端到端 Demo（推荐先体验）

无需配置任何飞书密钥或业务系统账号，即可在本地跑通 **Day 1 初始化同步 + Day 2 增量 Diff/Upsert 同步**（包含中文布尔、货币字符串、科学计数法编码、非法日期、`NaN` 过滤、只读公式列保护与无主键手工行保留）：

```bash
python3 -m pipeline demo
```

### 4.3 运行自动化测试套件

```bash
python3 -m unittest discover -s tests -v
```

---

## 5. 生产环境接入指南

1. **配置环境变量**：
   ```bash
   cp .env.example .env
   ```
   填入你的 `FEISHU_APP_ID`、`FEISHU_APP_SECRET`、`FEISHU_APP_TOKEN`、`FEISHU_TABLE_ID`（以及需要 RPA 自动下载时的 `PORTAL_*` 配置）。

2. **自定义字段映射**：
   ```bash
   cp config/mapping.example.yaml config/mapping.yaml
   ```
   按需调整 `sync.primary_key`、`column_mapping` 及后台页面选择器 `exporter.selectors`。

3. **常用运行命令**：
   ```bash
   # 仅预览增量变更计划（不修改远端表格）
   python3 -m pipeline --config config/mapping.yaml sync --file path/to/data.xlsx --dry-run

   # 执行本地 Excel 增量同步到飞书多维表格
   python3 -m pipeline --config config/mapping.yaml sync --file path/to/data.xlsx

   # 使用全量覆盖模式（仍会优先校验本地文件，并保留无主键手工行）
   python3 -m pipeline --config config/mapping.yaml sync --file path/to/data.xlsx --mode full-replace

   # 执行完整 RPA 自动下载 + 飞书同步流水线
   python3 -m pipeline --config config/mapping.yaml run
   ```
