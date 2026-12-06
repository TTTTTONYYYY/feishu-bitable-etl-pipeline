"""Diff/Upsert and Full-Replace synchronization engine for Feishu Bitable."""

from __future__ import annotations

import json
import logging
import math
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from pipeline.config import SyncConfig
from pipeline.feishu_client import BitableClient
from pipeline.transformer import READONLY_FIELD_TYPES, transform_excel

logger = logging.getLogger(__name__)


@dataclass
class DiffPlan:
    """Computed delta between source Excel records and target Feishu records."""

    to_create: List[Dict[str, Any]]
    to_update: List[Dict[str, Any]]
    to_delete: List[str]
    unchanged_count: int
    preserved_manual_count: int


@dataclass
class SyncReport:
    """Summary telemetry produced after a sync run."""

    mode: str
    dry_run: bool
    source_rows: int
    valid_rows: int
    created: int
    updated: int
    deleted: int
    unchanged: int
    preserved_manual: int
    failed: int
    failed_records_path: Optional[str]
    elapsed_sec: float
    aborted: bool = False
    abort_reason: Optional[str] = None
    diff_plan: Optional[DiffPlan] = None
    batches_executed: Dict[str, int] = field(default_factory=dict)


def _normalize_for_compare(value: Any) -> Any:
    """Normalize scalars and lists so equivalent values compare equal across sources."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        fval = float(value)
        if not math.isfinite(fval):
            return None
        return int(fval) if fval.is_integer() else round(fval, 6)
    if isinstance(value, str):
        text = value.strip()
        return text if text else None
    if isinstance(value, list):
        items = [str(x).strip() for x in value if str(x).strip()]
        return tuple(items) if items else None
    if isinstance(value, dict):
        return tuple(sorted((str(k), _normalize_for_compare(v)) for k, v in value.items()))
    return str(value).strip() or None


def _pk_key(fields: Dict[str, Any], primary_key: str) -> Optional[str]:
    val = fields.get(primary_key)
    if val is None:
        return None
    text = str(val).strip()
    return text if text else None


def compute_diff(
    source_records: List[Dict[str, Any]],
    existing_records: List[Dict[str, Any]],
    primary_key: str,
    managed_fields: Sequence[str],
    preserve_empty_pk: bool = True,
) -> DiffPlan:
    """Compute create, update, delete, and unchanged sets keyed by primary_key."""
    existing_by_pk: Dict[str, Dict[str, Any]] = {}
    empty_pk_ids: List[str] = []

    for item in existing_records:
        rec_id = item["record_id"]
        fields = item.get("fields") or {}
        pk = _pk_key(fields, primary_key)
        if pk is None:
            empty_pk_ids.append(rec_id)
            continue
        existing_by_pk[pk] = item

    source_by_pk: Dict[str, Dict[str, Any]] = {}
    source_without_pk: List[Dict[str, Any]] = []
    for rec in source_records:
        pk = _pk_key(rec, primary_key)
        if pk is None:
            source_without_pk.append(rec)
            continue
        source_by_pk[pk] = rec

    to_create: List[Dict[str, Any]] = list(source_without_pk)
    to_update: List[Dict[str, Any]] = []
    to_delete: List[str] = [] if preserve_empty_pk else list(empty_pk_ids)
    unchanged_count = 0

    for pk, src_rec in source_by_pk.items():
        if pk not in existing_by_pk:
            to_create.append(src_rec)
            continue

        existing_item = existing_by_pk[pk]
        existing_fields = existing_item.get("fields") or {}
        changed_fields: Dict[str, Any] = {}
        has_diff = False

        for fname in managed_fields:
            src_norm = _normalize_for_compare(src_rec.get(fname))
            dst_norm = _normalize_for_compare(existing_fields.get(fname))
            if src_norm != dst_norm:
                has_diff = True
            if fname in src_rec:
                changed_fields[fname] = src_rec[fname]
            elif dst_norm is not None:
                changed_fields[fname] = None

        if has_diff:
            to_update.append(
                {
                    "record_id": existing_item["record_id"],
                    "fields": changed_fields,
                }
            )
        else:
            unchanged_count += 1

    for pk, existing_item in existing_by_pk.items():
        if pk not in source_by_pk:
            to_delete.append(existing_item["record_id"])

    preserved_manual_count = len(empty_pk_ids) if preserve_empty_pk else 0
    return DiffPlan(
        to_create=to_create,
        to_update=to_update,
        to_delete=to_delete,
        unchanged_count=unchanged_count,
        preserved_manual_count=preserved_manual_count,
    )


def _chunk_list(items: List[Any], chunk_size: int) -> List[List[Any]]:
    return [items[i : i + chunk_size] for i in range(0, len(items), chunk_size)]


class SyncEngine:
    """Coordinates ETL transformation, safety checks, concurrent batching, and error recovery."""

    def __init__(
        self,
        client: BitableClient,
        sync_config: SyncConfig,
        column_mapping: Dict[str, Optional[str]],
    ) -> None:
        self._client = client
        self._cfg = sync_config
        self._column_mapping = column_mapping

    def _resolve_managed_fields(
        self,
        fields_info: Dict[str, int],
        source_records: List[Dict[str, Any]],
    ) -> List[str]:
        managed = set()
        for target_field in self._column_mapping.values():
            if (
                target_field is not None
                and target_field in fields_info
                and fields_info[target_field] not in READONLY_FIELD_TYPES
            ):
                managed.add(target_field)
        for rec in source_records:
            for key in rec:
                if key in fields_info and fields_info[key] not in READONLY_FIELD_TYPES:
                    managed.add(key)
        managed.add(self._cfg.primary_key)
        return sorted(managed)

    def _execute_concurrent_batches(
        self,
        items: List[Any],
        worker_fn: Callable[[List[Any]], Any],
        op_name: str,
    ) -> Tuple[int, List[Any], int]:
        """Run chunked batches concurrently and track exact success/failure items."""
        if not items:
            return 0, [], 0

        batches = _chunk_list(items, self._cfg.batch_size)
        succeeded = 0
        failed_items: List[Any] = []

        with ThreadPoolExecutor(max_workers=self._cfg.max_workers) as executor:
            future_to_batch = {
                executor.submit(worker_fn, batch): batch for batch in batches
            }
            for future in as_completed(future_to_batch):
                batch = future_to_batch[future]
                try:
                    future.result()
                    succeeded += len(batch)
                except Exception as exc:
                    logger.error("%s batch of %d items failed: %s", op_name, len(batch), exc)
                    failed_items.extend(batch)

        return succeeded, failed_items, len(batches)

    def _persist_failed_records(
        self,
        failed_creates: List[Dict[str, Any]],
        failed_updates: List[Dict[str, Any]],
        failed_deletes: List[str],
    ) -> Optional[str]:
        if not (failed_creates or failed_updates or failed_deletes):
            return None
        out_dir = Path(self._cfg.failed_records_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_path = out_dir / f"failed_records_{stamp}.json"
        payload = {
            "timestamp": stamp,
            "failed_creates": failed_creates,
            "failed_updates": failed_updates,
            "failed_deletes": failed_deletes,
        }
        out_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        logger.warning("Persisted failed records to %s", out_path)
        return str(out_path)

    def run(self, file_path: Union[Path, str], dry_run: bool = False) -> SyncReport:
        """Execute ETL and sync from local Excel file to Feishu Bitable."""
        started = time.perf_counter()

        # Step 1: Fetch schema & transform Excel BEFORE mutating any remote data
        fields_info = self._client.get_table_fields()
        if self._cfg.primary_key not in fields_info:
            raise ValueError(
                f"Primary key '{self._cfg.primary_key}' not found in Bitable schema."
            )

        etl = transform_excel(
            file_path=file_path,
            fields_info=fields_info,
            column_mapping=self._column_mapping,
            primary_key=self._cfg.primary_key,
        )

        if not etl.records:
            elapsed = time.perf_counter() - started
            logger.warning("No valid records extracted from %s; aborting without remote changes.", file_path)
            return SyncReport(
                mode=self._cfg.mode,
                dry_run=dry_run,
                source_rows=etl.total_rows,
                valid_rows=0,
                created=0,
                updated=0,
                deleted=0,
                unchanged=0,
                preserved_manual=0,
                failed=0,
                failed_records_path=None,
                elapsed_sec=elapsed,
                aborted=True,
                abort_reason="No valid records extracted from Excel.",
            )

        if self._cfg.mode == "incremental":
            return self._run_incremental(etl, fields_info, dry_run, started)
        return self._run_full_replace(etl, dry_run, started)

    def _run_incremental(
        self,
        etl: Any,
        fields_info: Dict[str, int],
        dry_run: bool,
        started: float,
    ) -> SyncReport:
        managed_fields = self._resolve_managed_fields(fields_info, etl.records)
        existing = self._client.list_records(field_names=managed_fields)
        plan = compute_diff(
            source_records=etl.records,
            existing_records=existing,
            primary_key=self._cfg.primary_key,
            managed_fields=managed_fields,
            preserve_empty_pk=self._cfg.preserve_empty_pk_rows,
        )

        logger.info(
            "Diff plan: create=%d, update=%d, delete=%d, unchanged=%d, preserved_manual=%d",
            len(plan.to_create),
            len(plan.to_update),
            len(plan.to_delete),
            plan.unchanged_count,
            plan.preserved_manual_count,
        )

        if dry_run:
            return SyncReport(
                mode="incremental",
                dry_run=True,
                source_rows=etl.total_rows,
                valid_rows=etl.valid_rows,
                created=len(plan.to_create),
                updated=len(plan.to_update),
                deleted=len(plan.to_delete),
                unchanged=plan.unchanged_count,
                preserved_manual=plan.preserved_manual_count,
                failed=0,
                failed_records_path=None,
                elapsed_sec=time.perf_counter() - started,
                diff_plan=plan,
            )

        batches_executed: Dict[str, int] = {}
        deleted, failed_deletes, del_batches = self._execute_concurrent_batches(
            plan.to_delete, self._client.batch_delete, "batch_delete"
        )
        batches_executed["delete"] = del_batches

        updated, failed_updates, upd_batches = self._execute_concurrent_batches(
            plan.to_update, self._client.batch_update, "batch_update"
        )
        batches_executed["update"] = upd_batches

        created, failed_creates, crt_batches = self._execute_concurrent_batches(
            plan.to_create, self._client.batch_create, "batch_create"
        )
        batches_executed["create"] = crt_batches

        failed_path = self._persist_failed_records(
            failed_creates, failed_updates, failed_deletes
        )
        failed_total = len(failed_creates) + len(failed_updates) + len(failed_deletes)

        return SyncReport(
            mode="incremental",
            dry_run=False,
            source_rows=etl.total_rows,
            valid_rows=etl.valid_rows,
            created=created,
            updated=updated,
            deleted=deleted,
            unchanged=plan.unchanged_count,
            preserved_manual=plan.preserved_manual_count,
            failed=failed_total,
            failed_records_path=failed_path,
            elapsed_sec=time.perf_counter() - started,
            diff_plan=plan,
            batches_executed=batches_executed,
        )

    def _run_full_replace(
        self,
        etl: Any,
        dry_run: bool,
        started: float,
    ) -> SyncReport:
        # Collect ALL deletable record IDs completely before deleting (prevents cursor drift)
        all_existing = self._client.list_records(field_names=[self._cfg.primary_key])
        to_delete: List[str] = []
        preserved_manual = 0
        for item in all_existing:
            pk = _pk_key(item.get("fields") or {}, self._cfg.primary_key)
            if pk is None and self._cfg.preserve_empty_pk_rows:
                preserved_manual += 1
            else:
                to_delete.append(item["record_id"])

        if dry_run:
            return SyncReport(
                mode="full-replace",
                dry_run=True,
                source_rows=etl.total_rows,
                valid_rows=etl.valid_rows,
                created=len(etl.records),
                updated=0,
                deleted=len(to_delete),
                unchanged=0,
                preserved_manual=preserved_manual,
                failed=0,
                failed_records_path=None,
                elapsed_sec=time.perf_counter() - started,
            )

        # Optional smoke test of the first record BEFORE deleting existing records
        records_to_create = list(etl.records)
        smoke_created = 0
        if self._cfg.smoke_test_first_record and records_to_create:
            self._client.batch_create([records_to_create[0]])
            smoke_created = 1
            records_to_create = records_to_create[1:]

        deleted, failed_deletes, del_batches = self._execute_concurrent_batches(
            to_delete, self._client.batch_delete, "batch_delete"
        )
        created, failed_creates, crt_batches = self._execute_concurrent_batches(
            records_to_create, self._client.batch_create, "batch_create"
        )

        failed_path = self._persist_failed_records(failed_creates, [], failed_deletes)
        failed_total = len(failed_creates) + len(failed_deletes)

        return SyncReport(
            mode="full-replace",
            dry_run=False,
            source_rows=etl.total_rows,
            valid_rows=etl.valid_rows,
            created=smoke_created + created,
            updated=0,
            deleted=deleted,
            unchanged=0,
            preserved_manual=preserved_manual,
            failed=failed_total,
            failed_records_path=failed_path,
            elapsed_sec=time.perf_counter() - started,
            batches_executed={"delete": del_batches, "create": crt_batches},
        )
