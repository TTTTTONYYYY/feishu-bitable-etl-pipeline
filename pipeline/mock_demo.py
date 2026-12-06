"""Offline synthetic end-to-end demo exercising ETL + Diff/Upsert sync without credentials."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pandas as pd

from pipeline.config import load_config
from pipeline.feishu_client import InMemoryBitableClient
from pipeline.sync_engine import SyncEngine, SyncReport
from pipeline.transformer import (
    FIELD_CHECKBOX,
    FIELD_DATE,
    FIELD_MULTI_SELECT,
    FIELD_NUMBER,
    FIELD_SINGLE_SELECT,
    FIELD_TEXT,
)

logger = logging.getLogger(__name__)

DEMO_SCHEMA: Dict[str, int] = {
    "库存编号": FIELD_TEXT,
    "商品编码": FIELD_TEXT,
    "品牌": FIELD_SINGLE_SELECT,
    "SKU名称": FIELD_TEXT,
    "是否特价处理": FIELD_CHECKBOX,
    "商品用途": FIELD_SINGLE_SELECT,
    "是否现转展": FIELD_CHECKBOX,
    "销售状态": FIELD_SINGLE_SELECT,
    "预留方式": FIELD_SINGLE_SELECT,
    "归属区域": FIELD_SINGLE_SELECT,
    "物流状态": FIELD_SINGLE_SELECT,
    "商品价格": FIELD_NUMBER,
    "是否特惠商品": FIELD_CHECKBOX,
    "特惠折扣": FIELD_NUMBER,
    "特惠奖金": FIELD_NUMBER,
    "特惠备注": FIELD_TEXT,
    "电池容量": FIELD_SINGLE_SELECT,
    "行政互联屏": FIELD_CHECKBOX,
    "全景天幕": FIELD_CHECKBOX,
    "选装包标签": FIELD_MULTI_SELECT,
    "入库时间": FIELD_DATE,
    "是否保留质保权益": FIELD_CHECKBOX,
    "备注": FIELD_TEXT,
    "系统公式列": 20,      # Read-only formula column
    "关联父记录": 18,      # Read-only link column
}


def generate_sample_workbooks(data_dir: Path) -> Tuple[Path, Path]:
    """Create sanitized Day-1 and Day-2 Excel snapshots covering real-world edge cases."""
    data_dir.mkdir(parents=True, exist_ok=True)
    day1_path = data_dir / "sample_inventory_day1.xlsx"
    day2_path = data_dir / "sample_inventory_day2.xlsx"

    day1_rows: List[Dict[str, Any]] = [
        {
            "库存编号": 10001.0,
            "商品编码": 9.876543210123e12,
            "品牌": "Aurora",
            "SKU名称": "Horizon S7 四驱旗舰版",
            "是否特价处理": "否",
            "商品用途": "商品库存",
            "OS展品": "否",
            "销售状态": "可售",
            "预留方式": "未预留",
            "归属区域": "华东区",
            "物流状态": "在库",
            "商品价格": "¥298,000.00",
            "是否优选": "是",
            "优选折扣": "12000",
            "优选奖金": 3000,
            "优选备注": "季度清库激励",
            "电池规格": "100kWh",
            "主控屏": "√",
            "全景天幕": "是",
            "选装包标签": "全景天幕,智能冰箱，空气悬架",
            "入库时间": "2025-07-29 15:42:31",
            "是否保留质保权益": "是",
            "备注": "核心在库资源",
            "旧版选装包": "已废弃字段将被忽略",
        },
        {
            "库存编号": "INV-10002",
            "商品编码": "SKU-88002",
            "品牌": "Aurora",
            "SKU名称": "Horizon S5 长续航版",
            "是否特价处理": "是",
            "商品用途": "展厅样机",
            "OS展品": "是",
            "销售状态": "已预留",
            "预留方式": "门店锁定",
            "归属区域": "华南区",
            "物流状态": "调拨中",
            "商品价格": 245000,
            "是否优选": "否",
            "优选折扣": None,
            "优选奖金": 0,
            "优选备注": "",
            "电池规格": "75kWh",
            "主控屏": "否",
            "全景天幕": "0",
            "选装包标签": "轮毂升级",
            "入库时间": "2025-08-01 09:15:00",
            "是否保留质保权益": "false",
            "备注": None,
            "旧版选装包": "legacy",
        },
        {
            "库存编号": "INV-10003",
            "商品编码": "SKU-88003",
            "品牌": "Nova",
            "SKU名称": "Urban U3 都市版",
            "是否特价处理": "否",
            "商品用途": "商品库存",
            "OS展品": "否",
            "销售状态": "可售",
            "预留方式": "未预留",
            "归属区域": "华北区",
            "物流状态": "在库",
            "商品价格": "189500",
            "是否优选": "否",
            "优选折扣": None,
            "优选奖金": None,
            "优选备注": None,
            "电池规格": "75kWh",
            "主控屏": "否",
            "全景天幕": "否",
            "选装包标签": "基础套件",
            "入库时间": "invalid-date-ignored",
            "是否保留质保权益": "是",
            "备注": "Day2 将下架删除",
            "旧版选装包": None,
        },
    ]

    # Day 2: INV-10001 unchanged, INV-10002 price/status updated, INV-10003 removed, INV-10004 added
    day2_rows: List[Dict[str, Any]] = [
        day1_rows[0],
        {
            **day1_rows[1],
            "销售状态": "可售",
            "商品价格": "¥239,000.00",
            "备注": "展厅样机降价释放",
        },
        {
            "库存编号": "INV-10004",
            "商品编码": "SKU-88004",
            "品牌": "Nova",
            "SKU名称": "Urban U6 性能版",
            "是否特价处理": "否",
            "商品用途": "商品库存",
            "OS展品": "否",
            "销售状态": "可售",
            "预留方式": "未预留",
            "归属区域": "西南区",
            "物流状态": "在库",
            "商品价格": "¥268,800",
            "是否优选": "是",
            "优选折扣": 8000,
            "优选奖金": 2000,
            "优选备注": "新入库资源",
            "电池规格": "100kWh",
            "主控屏": "是",
            "全景天幕": "是",
            "选装包标签": "性能卡钳;运动套件",
            "入库时间": "2025-08-05 11:20:00",
            "是否保留质保权益": "是",
            "备注": "Day2 新增",
            "旧版选装包": None,
        },
    ]

    pd.DataFrame(day1_rows).to_excel(day1_path, index=False)
    pd.DataFrame(day2_rows).to_excel(day2_path, index=False)
    return day1_path, day2_path


def run_offline_demo(
    config_path: Path = Path("config/mapping.example.yaml"),
    data_dir: Path = Path("data"),
) -> Tuple[SyncReport, SyncReport]:
    """Run Day-1 initial sync + Day-2 incremental diff sync against InMemoryBitableClient."""
    cfg = load_config(config_path, require_feishu_creds=False, require_portal_creds=False)
    day1_path, day2_path = generate_sample_workbooks(data_dir)

    # Seed one manual row with empty primary key to prove it is never overwritten or deleted
    client = InMemoryBitableClient(
        fields_info=DEMO_SCHEMA,
        initial_records=[
            {
                "record_id": "rec_manual_001",
                "fields": {
                    "品牌": "Aurora",
                    "SKU名称": "人工补充特殊预定记录",
                    "备注": "无库存编号的手工行应被永久保留",
                },
            }
        ],
    )
    engine = SyncEngine(client=client, sync_config=cfg.sync, column_mapping=cfg.column_mapping)

    report_day1 = engine.run(day1_path)
    report_day2 = engine.run(day2_path)
    return report_day1, report_day2
