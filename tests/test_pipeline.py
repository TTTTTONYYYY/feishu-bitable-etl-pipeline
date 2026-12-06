"""Comprehensive unit & integration test suite for the Feishu Bitable ETL pipeline."""

from __future__ import annotations

import json
import math
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import patch

import numpy as np
import pandas as pd

from pipeline.config import SyncConfig, load_config, load_dotenv
from pipeline.feishu_client import BitableAPIError, InMemoryBitableClient
from pipeline.mock_demo import DEMO_SCHEMA, run_offline_demo
from pipeline.sync_engine import SyncEngine
from pipeline.transformer import (
    FIELD_CHECKBOX,
    FIELD_DATE,
    FIELD_MULTI_SELECT,
    FIELD_NUMBER,
    FIELD_SINGLE_SELECT,
    FIELD_TEXT,
    format_field_value,
    transform_excel,
)


class TestConfigValidation(unittest.TestCase):
    def test_load_dotenv_preserves_existing_env_and_strips_quotes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env_file = Path(tmp) / ".env"
            env_file.write_text(
                '# comment\nexport FOO="bar"\nBAZ=\'qux\'\nKEEP="new_val"\n',
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"KEEP": "original_val"}, clear=False):
                os.environ.pop("FOO", None)
                os.environ.pop("BAZ", None)
                load_dotenv(env_file)
                self.assertEqual(os.environ["FOO"], "bar")
                self.assertEqual(os.environ["BAZ"], "qux")
                self.assertEqual(os.environ["KEEP"], "original_val")

    def test_duplicate_target_column_mapping_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg_file = Path(tmp) / "dup.yaml"
            cfg_file.write_text(
                """
sync:
  primary_key: "ID"
column_mapping:
  "col_a": "TargetField"
  "col_b": "TargetField"
""",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError) as ctx:
                load_config(cfg_file)
            self.assertIn("TargetField", str(ctx.exception))

    def test_batch_size_over_500_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg_file = Path(tmp) / "bad_batch.yaml"
            cfg_file.write_text(
                """
sync:
  primary_key: "ID"
  batch_size: 1000
column_mapping:
  "ID": "ID"
""",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError) as ctx:
                load_config(cfg_file)
            self.assertIn("500", str(ctx.exception))


class TestFieldFormatting(unittest.TestCase):
    def test_checkbox_chinese_and_english_values(self) -> None:
        self.assertIs(format_field_value("flag", "否", FIELD_CHECKBOX), False)
        self.assertIs(format_field_value("flag", "是", FIELD_CHECKBOX), True)
        self.assertIs(format_field_value("flag", "0", FIELD_CHECKBOX), False)
        self.assertIs(format_field_value("flag", "false", FIELD_CHECKBOX), False)
        self.assertIs(format_field_value("flag", "√", FIELD_CHECKBOX), True)
        self.assertIs(format_field_value("flag", 0, FIELD_CHECKBOX), False)
        self.assertIs(format_field_value("flag", 1, FIELD_CHECKBOX), True)

    def test_text_never_produces_nan_and_cleans_numeric_ids(self) -> None:
        self.assertIsNone(format_field_value("vin", float("nan"), FIELD_TEXT))
        self.assertIsNone(format_field_value("vin", np.nan, FIELD_TEXT))
        self.assertIsNone(format_field_value("vin", "  ", FIELD_TEXT))
        self.assertIsNone(format_field_value("vin", "nan", FIELD_TEXT))
        self.assertEqual(format_field_value("id", 10001.0, FIELD_TEXT), "10001")
        self.assertEqual(
            format_field_value("code", 1.23456e10, FIELD_TEXT), "12345600000"
        )

    def test_number_parses_currency_and_rejects_nan_inf(self) -> None:
        self.assertEqual(format_field_value("price", "¥12,345.50", FIELD_NUMBER), 12345.5)
        self.assertIsNone(format_field_value("price", float("nan"), FIELD_NUMBER))
        self.assertIsNone(format_field_value("price", float("inf"), FIELD_NUMBER))
        self.assertIsNone(format_field_value("price", "N/A", FIELD_NUMBER))

    def test_date_converts_to_positive_ms_or_none(self) -> None:
        ms = format_field_value("created_at", "2025-07-29 15:42:31", FIELD_DATE)
        self.assertIsInstance(ms, int)
        self.assertGreater(ms, 0)

        ts_ms = format_field_value(
            "created_at", pd.Timestamp("2025-07-29 15:42:31"), FIELD_DATE
        )
        self.assertEqual(ms, ts_ms)

        self.assertIsNone(format_field_value("created_at", pd.NaT, FIELD_DATE))
        self.assertIsNone(format_field_value("created_at", "not-a-date", FIELD_DATE))

    def test_multi_select_splitting_and_dedup(self) -> None:
        result = format_field_value("tags", "A, B，C;D, A", FIELD_MULTI_SELECT)
        self.assertEqual(result, ["A", "B", "C", "D"])

    def test_readonly_fields_always_return_none(self) -> None:
        for ro_type in (17, 19, 20):
            self.assertIsNone(format_field_value("formula", "anything", ro_type))


class TestTransformerAndSyncEngine(unittest.TestCase):
    def _write_xlsx(self, path: Path, rows: List[Dict[str, Any]]) -> Path:
        pd.DataFrame(rows).to_excel(path, index=False)
        return path

    def test_transform_excel_skips_ignored_and_dedups_pk(self) -> None:
        schema = {
            "库存编号": FIELD_TEXT,
            "商品价格": FIELD_NUMBER,
            "是否特惠商品": FIELD_CHECKBOX,
            "系统公式列": 20,
        }
        mapping = {
            "库存编号": "库存编号",
            "商品价格": "商品价格",
            "是否优选": "是否特惠商品",
            "旧版选装包": None,
            "系统公式列": "系统公式列",
        }
        with tempfile.TemporaryDirectory() as tmp:
            xlsx = self._write_xlsx(
                Path(tmp) / "test.xlsx",
                [
                    {
                        "库存编号": "K-1",
                        "商品价格": "¥100",
                        "是否优选": "否",
                        "旧版选装包": "ignore",
                        "系统公式列": "auto",
                    },
                    {
                        "库存编号": "K-1",
                        "商品价格": "¥200",
                        "是否优选": "是",
                        "旧版选装包": "ignore",
                        "系统公式列": "auto",
                    },
                    {
                        "库存编号": None,
                        "商品价格": None,
                        "是否优选": None,
                        "旧版选装包": "only_ignored",
                        "系统公式列": "ro",
                    },
                ],
            )
            res = transform_excel(xlsx, schema, mapping, primary_key="库存编号")
            self.assertEqual(res.total_rows, 3)
            self.assertEqual(res.valid_rows, 1)
            self.assertEqual(res.skipped_empty_rows, 1)
            self.assertEqual(res.duplicate_pk_rows, 1)
            self.assertEqual(res.records[0]["商品价格"], 200.0)
            self.assertIs(res.records[0]["是否特惠商品"], True)
            self.assertNotIn("系统公式列", res.records[0])
            self.assertNotIn("旧版选装包", res.records[0])

    def test_missing_excel_aborts_before_touching_remote_table(self) -> None:
        schema = {"库存编号": FIELD_TEXT, "商品名称": FIELD_TEXT}
        client = InMemoryBitableClient(
            fields_info=schema,
            initial_records=[
                {"record_id": "r1", "fields": {"库存编号": "A1", "商品名称": "KeepMe"}}
            ],
        )
        engine = SyncEngine(
            client=client,
            sync_config=SyncConfig(primary_key="库存编号", mode="full-replace"),
            column_mapping={"库存编号": "库存编号", "商品名称": "商品名称"},
        )
        with self.assertRaises(FileNotFoundError):
            engine.run("/non/existent/file.xlsx")
        self.assertEqual(len(client.snapshot()), 1)
        self.assertEqual(client.api_call_counts["batch_delete"], 0)

    def test_large_batch_over_500_rows_incremental_and_full_replace(self) -> None:
        schema = {
            "库存编号": FIELD_TEXT,
            "名称": FIELD_TEXT,
            "价格": FIELD_NUMBER,
            "系统公式": 20,
        }
        mapping = {"库存编号": "库存编号", "名称": "名称", "价格": "价格"}
        rows = [
            {"库存编号": f"PK-{i:04d}", "名称": f"Item {i}", "价格": i * 10}
            for i in range(620)
        ]

        with tempfile.TemporaryDirectory() as tmp:
            xlsx = self._write_xlsx(Path(tmp) / "bulk.xlsx", rows)
            client = InMemoryBitableClient(
                fields_info=schema,
                initial_records=[
                    {"record_id": "manual_1", "fields": {"名称": "手工行无主键"}},
                    {
                        "record_id": "stale_1",
                        "fields": {"库存编号": "PK-OLD", "名称": "Old", "价格": 1},
                    },
                    {
                        "record_id": "upd_1",
                        "fields": {"库存编号": "PK-0000", "名称": "OldName", "价格": 0},
                    },
                ],
            )
            sync_cfg = SyncConfig(
                primary_key="库存编号",
                mode="incremental",
                batch_size=500,
                max_workers=4,
                failed_records_dir=tmp,
            )
            report = SyncEngine(client, sync_cfg, mapping).run(xlsx)
            self.assertEqual(report.created, 619)
            self.assertEqual(report.updated, 1)
            self.assertEqual(report.deleted, 1)
            self.assertEqual(report.preserved_manual, 1)
            self.assertEqual(report.failed, 0)
            self.assertEqual(len(client.snapshot()), 621)  # 620 + 1 preserved manual
            self.assertGreaterEqual(client.api_call_counts["batch_create"], 2)

            # Now test full-replace mode over 620 existing rows
            full_cfg = SyncConfig(
                primary_key="库存编号",
                mode="full-replace",
                batch_size=500,
                max_workers=4,
                smoke_test_first_record=True,
                failed_records_dir=tmp,
            )
            report_full = SyncEngine(client, full_cfg, mapping).run(xlsx)
            self.assertEqual(report_full.deleted, 620)
            self.assertEqual(report_full.created, 620)
            self.assertEqual(report_full.preserved_manual, 1)
            self.assertEqual(report_full.failed, 0)
            self.assertEqual(len(client.snapshot()), 621)

    def test_failed_batch_counts_and_exports_json(self) -> None:
        class FailingCreateClient(InMemoryBitableClient):
            def batch_create(self, records: List[Dict[str, Any]]) -> List[str]:
                if len(records) < 500:
                    raise BitableAPIError("Simulated tail batch failure")
                return super().batch_create(records)

        schema = {"库存编号": FIELD_TEXT, "名称": FIELD_TEXT}
        mapping = {"库存编号": "库存编号", "名称": "名称"}
        rows = [{"库存编号": f"PK-{i:04d}", "名称": f"N-{i}"} for i in range(520)]

        with tempfile.TemporaryDirectory() as tmp:
            xlsx = self._write_xlsx(Path(tmp) / "partial_fail.xlsx", rows)
            client = FailingCreateClient(fields_info=schema)
            cfg = SyncConfig(
                primary_key="库存编号",
                mode="incremental",
                batch_size=500,
                max_workers=2,
                failed_records_dir=tmp,
            )
            report = SyncEngine(client, cfg, mapping).run(xlsx)
            self.assertEqual(report.created, 500)
            self.assertEqual(report.failed, 20)
            self.assertIsNotNone(report.failed_records_path)
            failed_payload = json.loads(
                Path(report.failed_records_path).read_text(encoding="utf-8")  # type: ignore[arg-type]
            )
            self.assertEqual(len(failed_payload["failed_creates"]), 20)

    def test_offline_demo_runs_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            r1, r2 = run_offline_demo(
                config_path=Path("config/mapping.example.yaml"),
                data_dir=Path(tmp),
            )
            self.assertEqual(r1.created, 3)
            self.assertEqual(r1.preserved_manual, 1)
            self.assertEqual(r1.failed, 0)

            self.assertEqual(r2.created, 1)
            self.assertEqual(r2.updated, 1)
            self.assertEqual(r2.deleted, 1)
            self.assertEqual(r2.unchanged, 1)
            self.assertEqual(r2.preserved_manual, 1)
            self.assertEqual(r2.failed, 0)


if __name__ == "__main__":
    unittest.main()
