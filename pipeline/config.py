"""Configuration loader, .env parser, and schema validation."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import yaml

MAX_FEISHU_BATCH_SIZE = 500


@dataclass(frozen=True)
class FeishuCredentials:
    """Feishu / Lark Bitable API credentials."""

    app_id: str
    app_secret: str
    app_token: str
    table_id: str


@dataclass(frozen=True)
class PortalCredentials:
    """Source portal URLs and login credentials for Playwright RPA."""

    base_url: str
    export_url: str
    download_url: str
    username: str
    password: str


@dataclass(frozen=True)
class SyncConfig:
    """ETL and Bitable sync execution settings."""

    primary_key: str
    mode: str = "incremental"
    batch_size: int = MAX_FEISHU_BATCH_SIZE
    max_workers: int = 4
    max_retries: int = 3
    preserve_empty_pk_rows: bool = True
    smoke_test_first_record: bool = True
    failed_records_dir: str = "output"


@dataclass(frozen=True)
class ExporterConfig:
    """Playwright RPA exporter settings."""

    headless: bool = True
    storage_state_path: str = "auth_state.json"
    download_dir: str = "downloads"
    block_resource_types: List[str] = field(
        default_factory=lambda: ["image", "font", "media"]
    )
    poll_interval_sec: int = 3
    poll_timeout_sec: int = 120
    selectors: Dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class PipelineConfig:
    """Top-level pipeline configuration bundle."""

    sync: SyncConfig
    column_mapping: Dict[str, Optional[str]]
    exporter: ExporterConfig
    feishu: Optional[FeishuCredentials] = None
    portal: Optional[PortalCredentials] = None


def load_dotenv(env_path: Optional[Path] = None) -> Dict[str, str]:
    """Load key-value pairs from a .env file without overwriting existing env vars.

    Supports comments, blank lines, optional `export ` prefix, and single/double quotes.
    """
    path = Path(env_path) if env_path is not None else Path(".env")
    loaded: Dict[str, str] = {}
    if not path.is_file():
        return loaded

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        if len(value) >= 2 and (
            (value[0] == '"' and value[-1] == '"')
            or (value[0] == "'" and value[-1] == "'")
        ):
            value = value[1:-1]
        loaded[key] = value
        if key not in os.environ:
            os.environ[key] = value

    return loaded


def _validate_column_mapping(raw_mapping: Any) -> Dict[str, Optional[str]]:
    """Validate Excel-to-Feishu column mapping and reject duplicate non-null targets."""
    if not isinstance(raw_mapping, dict):
        raise ValueError("`column_mapping` must be a mapping of source -> target.")

    validated: Dict[str, Optional[str]] = {}
    target_owners: Dict[str, str] = {}

    for raw_src, raw_dst in raw_mapping.items():
        src = str(raw_src).strip()
        if not src:
            raise ValueError("`column_mapping` contains an empty source column name.")
        if raw_dst is None:
            validated[src] = None
            continue

        dst = str(raw_dst).strip()
        if not dst:
            validated[src] = None
            continue

        if dst in target_owners:
            prev_src = target_owners[dst]
            raise ValueError(
                f"Duplicate target Feishu column '{dst}' mapped from both "
                f"'{prev_src}' and '{src}'. Remove or set one to null."
            )
        target_owners[dst] = src
        validated[src] = dst

    return validated


def _require_env(keys: List[str], context: str) -> Dict[str, str]:
    """Read required environment variables or raise a descriptive ValueError."""
    values: Dict[str, str] = {}
    missing: List[str] = []
    for key in keys:
        val = os.environ.get(key, "").strip()
        if not val:
            missing.append(key)
        else:
            values[key] = val
    if missing:
        raise ValueError(
            f"Missing required {context} environment variables: {', '.join(missing)}"
        )
    return values


def load_config(
    config_path: Union[Path, str],
    env_path: Optional[Union[Path, str]] = None,
    require_feishu_creds: bool = False,
    require_portal_creds: bool = False,
    mode_override: Optional[str] = None,
) -> PipelineConfig:
    """Load, merge, and validate YAML configuration and environment credentials."""
    if env_path is not None:
        load_dotenv(Path(env_path))
    else:
        load_dotenv(Path(".env"))

    cfg_path = Path(config_path)
    if not cfg_path.is_file():
        raise FileNotFoundError(f"Configuration file not found: {cfg_path}")

    raw_data = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw_data, dict):
        raise ValueError(f"Invalid YAML root structure in {cfg_path}")

    sync_raw = raw_data.get("sync") or {}
    primary_key = str(sync_raw.get("primary_key", "")).strip()
    if not primary_key:
        raise ValueError("`sync.primary_key` must be a non-empty column name.")

    mode = (mode_override or os.environ.get("SYNC_MODE") or sync_raw.get("mode") or "incremental").strip()
    if mode not in ("incremental", "full-replace"):
        raise ValueError(f"Unsupported sync.mode '{mode}'. Expected 'incremental' or 'full-replace'.")

    batch_size = int(sync_raw.get("batch_size", MAX_FEISHU_BATCH_SIZE))
    if not (1 <= batch_size <= MAX_FEISHU_BATCH_SIZE):
        raise ValueError(
            f"`sync.batch_size` must be between 1 and {MAX_FEISHU_BATCH_SIZE} "
            f"(Feishu API hard limit), got {batch_size}."
        )

    max_workers = int(sync_raw.get("max_workers", 4))
    if max_workers < 1:
        raise ValueError(f"`sync.max_workers` must be >= 1, got {max_workers}.")

    max_retries = int(sync_raw.get("max_retries", 3))
    if max_retries < 1:
        raise ValueError(f"`sync.max_retries` must be >= 1, got {max_retries}.")

    sync_cfg = SyncConfig(
        primary_key=primary_key,
        mode=mode,
        batch_size=batch_size,
        max_workers=max_workers,
        max_retries=max_retries,
        preserve_empty_pk_rows=bool(sync_raw.get("preserve_empty_pk_rows", True)),
        smoke_test_first_record=bool(sync_raw.get("smoke_test_first_record", True)),
        failed_records_dir=str(sync_raw.get("failed_records_dir", "output")),
    )

    column_mapping = _validate_column_mapping(raw_data.get("column_mapping") or {})

    exp_raw = raw_data.get("exporter") or {}
    exporter_cfg = ExporterConfig(
        headless=bool(exp_raw.get("headless", True)),
        storage_state_path=str(exp_raw.get("storage_state_path", "auth_state.json")),
        download_dir=str(exp_raw.get("download_dir", "downloads")),
        block_resource_types=[str(x) for x in (exp_raw.get("block_resource_types") or ["image", "font", "media"])],
        poll_interval_sec=int(exp_raw.get("poll_interval_sec", 3)),
        poll_timeout_sec=int(exp_raw.get("poll_timeout_sec", 120)),
        selectors={str(k): str(v) for k, v in (exp_raw.get("selectors") or {}).items()},
    )

    feishu_creds: Optional[FeishuCredentials] = None
    if require_feishu_creds:
        env_vals = _require_env(
            ["FEISHU_APP_ID", "FEISHU_APP_SECRET", "FEISHU_APP_TOKEN", "FEISHU_TABLE_ID"],
            "Feishu",
        )
        feishu_creds = FeishuCredentials(
            app_id=env_vals["FEISHU_APP_ID"],
            app_secret=env_vals["FEISHU_APP_SECRET"],
            app_token=env_vals["FEISHU_APP_TOKEN"],
            table_id=env_vals["FEISHU_TABLE_ID"],
        )

    portal_creds: Optional[PortalCredentials] = None
    if require_portal_creds:
        env_vals = _require_env(
            [
                "PORTAL_BASE_URL",
                "PORTAL_EXPORT_URL",
                "PORTAL_DOWNLOAD_URL",
                "PORTAL_USERNAME",
                "PORTAL_PASSWORD",
            ],
            "Portal RPA",
        )
        portal_creds = PortalCredentials(
            base_url=env_vals["PORTAL_BASE_URL"],
            export_url=env_vals["PORTAL_EXPORT_URL"],
            download_url=env_vals["PORTAL_DOWNLOAD_URL"],
            username=env_vals["PORTAL_USERNAME"],
            password=env_vals["PORTAL_PASSWORD"],
        )

    return PipelineConfig(
        sync=sync_cfg,
        column_mapping=column_mapping,
        exporter=exporter_cfg,
        feishu=feishu_creds,
        portal=portal_creds,
    )
