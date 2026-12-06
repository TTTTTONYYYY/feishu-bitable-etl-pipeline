"""Command-line entrypoint for the Feishu Bitable ETL & RPA pipeline."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path
from typing import List, Optional

from pipeline.config import load_config
from pipeline.exporter import PlaywrightExporter
from pipeline.feishu_client import FeishuBitableClient
from pipeline.mock_demo import run_offline_demo
from pipeline.sync_engine import SyncEngine, SyncReport


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def _print_report(title: str, report: SyncReport) -> None:
    print(f"\n=== {title} ===")
    print(
        f"mode={report.mode} | dry_run={report.dry_run} | aborted={report.aborted} | "
        f"elapsed={report.elapsed_sec:.3f}s"
    )
    print(
        f"source_rows={report.source_rows} | valid_rows={report.valid_rows} | "
        f"created={report.created} | updated={report.updated} | deleted={report.deleted} | "
        f"unchanged={report.unchanged} | preserved_manual={report.preserved_manual} | "
        f"failed={report.failed}"
    )
    if report.abort_reason:
        print(f"abort_reason: {report.abort_reason}")
    if report.failed_records_path:
        print(f"failed_records_path: {report.failed_records_path}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m pipeline",
        description="Playwright RPA + High-Speed Excel ETL + Feishu Bitable Sync Pipeline",
    )
    parser.add_argument(
        "--config",
        default="config/mapping.example.yaml",
        help="Path to YAML mapping & sync config (default: config/mapping.example.yaml)",
    )
    parser.add_argument(
        "--env",
        default=".env",
        help="Path to .env file (default: .env)",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    demo_parser = subparsers.add_parser(
        "demo",
        help="Run offline Day-1 & Day-2 synthetic ETL + Diff/Upsert demo (no credentials required)",
    )
    demo_parser.add_argument(
        "--data-dir",
        default="data",
        help="Directory to write generated sample Excel files (default: data)",
    )

    subparsers.add_parser(
        "export",
        help="Run Playwright RPA exporter only and print downloaded Excel path",
    )

    sync_parser = subparsers.add_parser(
        "sync",
        help="Transform local Excel workbook and sync to Feishu Bitable",
    )
    sync_parser.add_argument("--file", required=True, help="Path to local .xlsx workbook")
    sync_parser.add_argument(
        "--mode",
        choices=["incremental", "full-replace"],
        default=None,
        help="Override sync mode from config",
    )
    sync_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute diff plan without mutating remote Feishu table",
    )

    run_parser = subparsers.add_parser(
        "run",
        help="Execute end-to-end RPA export followed by Feishu Bitable sync",
    )
    run_parser.add_argument(
        "--mode",
        choices=["incremental", "full-replace"],
        default=None,
        help="Override sync mode from config",
    )
    run_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute diff plan without mutating remote Feishu table",
    )

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(os.environ.get("LOG_LEVEL", "INFO"))

    if args.command == "demo":
        r1, r2 = run_offline_demo(
            config_path=Path(args.config),
            data_dir=Path(args.data_dir),
        )
        _print_report("Offline Demo - Day 1 (Initial Sync)", r1)
        _print_report("Offline Demo - Day 2 (Incremental Diff Sync)", r2)
        return 0

    if args.command == "export":
        cfg = load_config(
            args.config,
            env_path=args.env,
            require_feishu_creds=False,
            require_portal_creds=True,
        )
        assert cfg.portal is not None
        exported_file = PlaywrightExporter(cfg.exporter, cfg.portal).export()
        print(f"Exported workbook: {exported_file}")
        return 0

    if args.command == "sync":
        cfg = load_config(
            args.config,
            env_path=args.env,
            require_feishu_creds=True,
            require_portal_creds=False,
            mode_override=args.mode,
        )
        assert cfg.feishu is not None
        client = FeishuBitableClient(
            credentials=cfg.feishu,
            max_retries=cfg.sync.max_retries,
            log_level=os.environ.get("LOG_LEVEL", "ERROR"),
        )
        report = SyncEngine(client, cfg.sync, cfg.column_mapping).run(
            args.file, dry_run=args.dry_run
        )
        _print_report("Feishu Bitable Sync Report", report)
        return 1 if report.failed > 0 else 0

    if args.command == "run":
        cfg = load_config(
            args.config,
            env_path=args.env,
            require_feishu_creds=True,
            require_portal_creds=True,
            mode_override=args.mode,
        )
        assert cfg.portal is not None and cfg.feishu is not None
        exported_file = PlaywrightExporter(cfg.exporter, cfg.portal).export()
        client = FeishuBitableClient(
            credentials=cfg.feishu,
            max_retries=cfg.sync.max_retries,
            log_level=os.environ.get("LOG_LEVEL", "ERROR"),
        )
        report = SyncEngine(client, cfg.sync, cfg.column_mapping).run(
            exported_file, dry_run=args.dry_run
        )
        _print_report("End-to-End Pipeline Report", report)
        return 1 if report.failed > 0 else 0

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
