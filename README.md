# 自动化数据采集与飞书多维表格增量同步流水线（Playwright RPA + Excel ETL）

> **项目溯源与脱敏说明**：本项目源自真实业务运营场景中的“业务后台报表自动导出 -> 本地清洗映射 -> 飞书多维表格定时同步”脚本，现已**彻底脱敏并工程化重构**为通用流水线模板。仓库内不含任何真实企业域名、账号凭证、业务专有字段或本地路径，并内置了无需凭证即可运行的离线端到端演示（`demo`）与单元测试套件。

---

## 1. 整体架构

流水线采用 **“RPA 智能抓取 -> 列裁剪高速 ETL -> 主键 Diff 增量同步”** 三段式架构，彻底替代早期脚本中“硬编码睡等 + 逐行串行解析 + 全删全插”的低效高风险模式：

```mermaid
flowchart LR
    A["1. Playwright RPA<br/>(pipeline/exporter.py)"] -->|"复用 storage_state<br/>拦截图片字体 + 状态轮询"| B["2. 本地 Excel 快照<br/>(.xlsx 原子落盘)"]
    B -->|"calamine / openpyxl<br/>列裁剪 + 向量化字典转换"| C["3. 类型格式化与主键去重<br/>(pipeline/transformer.py)"]
    C -->|"先校验后写远端<br/>拦截只读/公式列"| D{"4. 同步策略引擎<br/>(pipeline/sync_engine.py)"}
    D -->|"incremental (默认)"| E["计算主键 Diff<br/>Create / Update / Delete / Skip"]
    D -->|"full-replace"| F["全量收集可删 ID<br/>保留手工无主键行 -> 重建"]
    E --> G["5. Feishu Bitable Client<br/>(单一连接池 + 500/批并发 + 指数退避)"]
    F --> G
```

---

## 2. 核心工程改造：Bug 修复与性能优化（对比早期版本）

| 优化维度 | 早期原型脚本问题 | 重构后工程实现 |
|---|---|---|
| **安全与配置解耦** | 硬编码内网 URL、账号密码、飞书 `app_secret` 与 80+ 业务字段 | 凭证全部收口至 `.env`（`load_dotenv`），字段映射与同步策略配置化至 `config/mapping.example.yaml` |
| **执行顺序安全性** | 先清空线上飞书表再读本地 Excel，文件缺失/报错会导致线上表被清空 | **Fail-Fast 校验**：先连接并读取本地 Excel 完成转换与非空校验，确认有效后再触碰远端数据 |
| **同步模式升级** | 每日“全删全插”，海量记录耗时久且边翻页边删易造成游标漏删 | 默认支持 **基于主键的增量 Diff/Upsert**，仅对新增/变更/下架行发请求，且**永久保留无主键手工行** |
| **飞书 API 吞吐与上限** | 每次批处理新建 `lark.Client` 重复鉴权；部分接口写死 `page_size=2000` 触发上限报错 | 全局复用单一 `lark.Client` 连接池；严格对齐 **500 条/批** 硬上限；`ThreadPoolExecutor` 并发 + 指数退避重试 |
| **并发统计准确性** | `as_completed()` 按完成顺序估算批次偏移量，尾批先完成时统计条数失真 | 通过 `{future: batch}` 映射精确累加成功/失败条数，失败批次自动落盘 `output/failed_records_*.json` |
| **Excel 读取与转换速度** | `openpyxl` 全表解析 + `df.iterrows()` + 无意义的 `json.dumps` / `json.loads` | 优先使用 Rust 实现的 `calamine` 引擎（缺失时自动回退 `openpyxl`），裁剪无用列后 `to_dict(orient="records")` 直出字典 |
| **数据清洗正确性** | 中文 `"否"` 转 `bool` 变 `True`；日期 `NaT` 产生极大负时间戳；`NaN` 变字符串 `"nan"`；重复映射静默覆盖 | 显式真假值表映射布尔；日期安全转正整数毫秒时间戳；严格过滤 `NaN` 与只读公式列；配置加载阶段拦截重复目标列名 |
| **Playwright 导出效率** | 固定 `sleep(60)` 死等、每次重新登录、加载全量静态资源 | 持久化 `storage_state` 复用登录态，拦截图片/字体/媒体请求，**3 秒间隔智能轮询任务状态**就绪即下载 |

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
