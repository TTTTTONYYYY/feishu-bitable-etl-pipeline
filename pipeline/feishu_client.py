"""Feishu / Lark Bitable client abstraction with reusable connection and in-memory simulator."""

from __future__ import annotations

import json
import logging
import threading
import time
from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, List, Optional, TypeVar

from pipeline.config import FeishuCredentials, MAX_FEISHU_BATCH_SIZE
from pipeline.transformer import READONLY_FIELD_TYPES

logger = logging.getLogger(__name__)
T = TypeVar("T")


class BitableAPIError(RuntimeError):
    """Raised when a Bitable API call fails or violates API constraints."""


class BitableClient(ABC):
    """Abstract interface for Feishu Bitable operations."""

    @abstractmethod
    def get_table_fields(self) -> Dict[str, int]:
        """Return mapping of {field_name: field_type_code}."""

    @abstractmethod
    def list_records(
        self,
        field_names: Optional[List[str]] = None,
        non_empty_field: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Return all matching records as [{'record_id': str, 'fields': dict}, ...]."""

    @abstractmethod
    def batch_create(self, records: List[Dict[str, Any]]) -> List[str]:
        """Create up to 500 records and return created record IDs."""

    @abstractmethod
    def batch_update(self, records: List[Dict[str, Any]]) -> int:
        """Update up to 500 records ([{'record_id': str, 'fields': dict}]) and return count."""

    @abstractmethod
    def batch_delete(self, record_ids: List[str]) -> int:
        """Delete up to 500 record IDs and return deleted count."""


class FeishuBitableClient(BitableClient):
    """Production Feishu Bitable client sharing a single lark.Client and retry policy."""

    def __init__(
        self,
        credentials: FeishuCredentials,
        max_retries: int = 3,
        base_backoff_sec: float = 0.5,
        log_level: str = "ERROR",
    ) -> None:
        import lark_oapi as lark  # Lazy import so offline demo/tests require no SDK init

        level_map = {
            "DEBUG": lark.LogLevel.DEBUG,
            "INFO": lark.LogLevel.INFO,
            "WARNING": lark.LogLevel.WARNING,
            "ERROR": lark.LogLevel.ERROR,
        }
        lark_level = level_map.get(log_level.upper(), lark.LogLevel.ERROR)

        self._credentials = credentials
        self._max_retries = max_retries
        self._base_backoff_sec = base_backoff_sec
        self._client = (
            lark.Client.builder()
            .app_id(credentials.app_id)
            .app_secret(credentials.app_secret)
            .log_level(lark_level)
            .build()
        )

    def _call_with_retry(self, fn: Callable[[], T], operation: str) -> T:
        last_exc: Optional[Exception] = None
        for attempt in range(self._max_retries):
            try:
                response = fn()
                if getattr(response, "success", None) and response.success():
                    return response
                code = getattr(response, "code", "unknown")
                msg = getattr(response, "msg", "unknown error")
                raise BitableAPIError(f"{operation} failed (code={code}, msg={msg})")
            except Exception as exc:
                last_exc = exc
                if attempt + 1 < self._max_retries:
                    delay = self._base_backoff_sec * (2 ** attempt)
                    logger.warning(
                        "%s attempt %d/%d failed: %s; retrying in %.1fs",
                        operation,
                        attempt + 1,
                        self._max_retries,
                        exc,
                        delay,
                    )
                    time.sleep(delay)
        raise BitableAPIError(f"{operation} failed after {self._max_retries} attempts: {last_exc}")

    def get_table_fields(self) -> Dict[str, int]:
        from lark_oapi.api.bitable.v1 import ListAppTableFieldRequest

        req = (
            ListAppTableFieldRequest.builder()
            .app_token(self._credentials.app_token)
            .table_id(self._credentials.table_id)
            .page_size(500)
            .build()
        )
        resp = self._call_with_retry(
            lambda: self._client.bitable.v1.app_table_field.list(req),
            "list_table_fields",
        )
        items = getattr(resp.data, "items", None) or []
        return {item.field_name: item.type for item in items}

    def list_records(
        self,
        field_names: Optional[List[str]] = None,
        non_empty_field: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        import lark_oapi as lark
        from lark_oapi.api.bitable.v1 import (
            Condition,
            FilterInfo,
            SearchAppTableRecordRequest,
            SearchAppTableRecordRequestBody,
        )

        collected: List[Dict[str, Any]] = []
        has_more = True
        page_token: Optional[str] = None

        while has_more:
            body_builder = SearchAppTableRecordRequestBody.builder()
            if field_names:
                body_builder = body_builder.field_names(field_names)
            if non_empty_field:
                condition = (
                    Condition.builder()
                    .field_name(non_empty_field)
                    .operator("isNotEmpty")
                    .value([])
                    .build()
                )
                body_builder = body_builder.filter(
                    FilterInfo.builder().conjunction("and").conditions([condition]).build()
                )

            req_builder = (
                SearchAppTableRecordRequest.builder()
                .app_token(self._credentials.app_token)
                .table_id(self._credentials.table_id)
                .page_size(MAX_FEISHU_BATCH_SIZE)
                .request_body(body_builder.build())
            )
            if page_token:
                req_builder = req_builder.page_token(page_token)
            req = req_builder.build()

            resp = self._call_with_retry(
                lambda r=req: self._client.bitable.v1.app_table_record.search(r),
                "search_records",
            )
            raw_items = getattr(resp.data, "items", None) or []
            if raw_items:
                serialized = json.loads(lark.JSON.marshal(raw_items))
                for item in serialized:
                    collected.append(
                        {
                            "record_id": item["record_id"],
                            "fields": item.get("fields") or {},
                        }
                    )

            has_more = bool(getattr(resp.data, "has_more", False))
            next_token = getattr(resp.data, "page_token", None)
            if has_more and not next_token:
                logger.warning("Pagination reported has_more=True with empty page_token; stopping.")
                break
            page_token = next_token

        return collected

    def batch_create(self, records: List[Dict[str, Any]]) -> List[str]:
        from lark_oapi.api.bitable.v1 import (
            AppTableRecord,
            BatchCreateAppTableRecordRequest,
            BatchCreateAppTableRecordRequestBody,
        )

        if not records:
            return []
        if len(records) > MAX_FEISHU_BATCH_SIZE:
            raise BitableAPIError(
                f"batch_create exceeds Feishu limit ({len(records)} > {MAX_FEISHU_BATCH_SIZE})"
            )

        record_objs = [AppTableRecord.builder().fields(fields).build() for fields in records]
        req = (
            BatchCreateAppTableRecordRequest.builder()
            .app_token(self._credentials.app_token)
            .table_id(self._credentials.table_id)
            .request_body(
                BatchCreateAppTableRecordRequestBody.builder().records(record_objs).build()
            )
            .build()
        )
        resp = self._call_with_retry(
            lambda: self._client.bitable.v1.app_table_record.batch_create(req),
            "batch_create",
        )
        created_items = getattr(resp.data, "records", None) or []
        return [item.record_id for item in created_items if getattr(item, "record_id", None)]

    def batch_update(self, records: List[Dict[str, Any]]) -> int:
        from lark_oapi.api.bitable.v1 import (
            AppTableRecord,
            BatchUpdateAppTableRecordRequest,
            BatchUpdateAppTableRecordRequestBody,
        )

        if not records:
            return 0
        if len(records) > MAX_FEISHU_BATCH_SIZE:
            raise BitableAPIError(
                f"batch_update exceeds Feishu limit ({len(records)} > {MAX_FEISHU_BATCH_SIZE})"
            )

        record_objs = [
            AppTableRecord.builder()
            .record_id(rec["record_id"])
            .fields(rec["fields"])
            .build()
            for rec in records
        ]
        req = (
            BatchUpdateAppTableRecordRequest.builder()
            .app_token(self._credentials.app_token)
            .table_id(self._credentials.table_id)
            .request_body(
                BatchUpdateAppTableRecordRequestBody.builder().records(record_objs).build()
            )
            .build()
        )
        self._call_with_retry(
            lambda: self._client.bitable.v1.app_table_record.batch_update(req),
            "batch_update",
        )
        return len(record_objs)

    def batch_delete(self, record_ids: List[str]) -> int:
        from lark_oapi.api.bitable.v1 import (
            BatchDeleteAppTableRecordRequest,
            BatchDeleteAppTableRecordRequestBody,
        )

        if not record_ids:
            return 0
        if len(record_ids) > MAX_FEISHU_BATCH_SIZE:
            raise BitableAPIError(
                f"batch_delete exceeds Feishu limit ({len(record_ids)} > {MAX_FEISHU_BATCH_SIZE})"
            )

        req = (
            BatchDeleteAppTableRecordRequest.builder()
            .app_token(self._credentials.app_token)
            .table_id(self._credentials.table_id)
            .request_body(
                BatchDeleteAppTableRecordRequestBody.builder().records(record_ids).build()
            )
            .build()
        )
        self._call_with_retry(
            lambda: self._client.bitable.v1.app_table_record.batch_delete(req),
            "batch_delete",
        )
        return len(record_ids)


class InMemoryBitableClient(BitableClient):
    """Thread-safe in-memory Bitable simulator enforcing real API limits & read-only fields."""

    def __init__(
        self,
        fields_info: Dict[str, int],
        initial_records: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        self._lock = threading.Lock()
        self._fields_info = dict(fields_info)
        self._records: Dict[str, Dict[str, Any]] = {}
        self._next_id = 1
        self.api_call_counts: Dict[str, int] = {
            "get_table_fields": 0,
            "list_records": 0,
            "batch_create": 0,
            "batch_update": 0,
            "batch_delete": 0,
        }
        if initial_records:
            for item in initial_records:
                rec_id = item.get("record_id") or self._alloc_id()
                self._records[rec_id] = dict(item.get("fields") or {})

    def _alloc_id(self) -> str:
        rec_id = f"rec_{self._next_id:06d}"
        self._next_id += 1
        return rec_id

    def _validate_write_fields(self, fields: Dict[str, Any]) -> None:
        for fname in fields:
            if fname not in self._fields_info:
                raise BitableAPIError(f"Unknown field '{fname}'")
            ftype = self._fields_info[fname]
            if ftype in READONLY_FIELD_TYPES:
                raise BitableAPIError(
                    f"Cannot write read-only/computed field '{fname}' (type={ftype})"
                )

    def snapshot(self) -> List[Dict[str, Any]]:
        """Inspect current table state for tests and demo reporting."""
        with self._lock:
            return [
                {"record_id": rec_id, "fields": dict(fields)}
                for rec_id, fields in self._records.items()
            ]

    def get_table_fields(self) -> Dict[str, int]:
        with self._lock:
            self.api_call_counts["get_table_fields"] += 1
            return dict(self._fields_info)

    def list_records(
        self,
        field_names: Optional[List[str]] = None,
        non_empty_field: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        with self._lock:
            self.api_call_counts["list_records"] += 1
            results: List[Dict[str, Any]] = []
            for rec_id, fields in self._records.items():
                if non_empty_field is not None:
                    val = fields.get(non_empty_field)
                    if val is None or val == "":
                        continue
                if field_names is not None:
                    projected = {k: fields[k] for k in field_names if k in fields}
                else:
                    projected = dict(fields)
                results.append({"record_id": rec_id, "fields": projected})
            return results

    def batch_create(self, records: List[Dict[str, Any]]) -> List[str]:
        if len(records) > MAX_FEISHU_BATCH_SIZE:
            raise BitableAPIError(
                f"batch_create exceeds limit ({len(records)} > {MAX_FEISHU_BATCH_SIZE})"
            )
        with self._lock:
            self.api_call_counts["batch_create"] += 1
            created_ids: List[str] = []
            for fields in records:
                self._validate_write_fields(fields)
                rec_id = self._alloc_id()
                self._records[rec_id] = dict(fields)
                created_ids.append(rec_id)
            return created_ids

    def batch_update(self, records: List[Dict[str, Any]]) -> int:
        if len(records) > MAX_FEISHU_BATCH_SIZE:
            raise BitableAPIError(
                f"batch_update exceeds limit ({len(records)} > {MAX_FEISHU_BATCH_SIZE})"
            )
        with self._lock:
            self.api_call_counts["batch_update"] += 1
            for item in records:
                rec_id = item["record_id"]
                if rec_id not in self._records:
                    raise BitableAPIError(f"Record not found: {rec_id}")
                fields = item["fields"]
                self._validate_write_fields(fields)
                self._records[rec_id].update(fields)
            return len(records)

    def batch_delete(self, record_ids: List[str]) -> int:
        if len(record_ids) > MAX_FEISHU_BATCH_SIZE:
            raise BitableAPIError(
                f"batch_delete exceeds limit ({len(record_ids)} > {MAX_FEISHU_BATCH_SIZE})"
            )
        with self._lock:
            self.api_call_counts["batch_delete"] += 1
            deleted = 0
            for rec_id in record_ids:
                if rec_id in self._records:
                    del self._records[rec_id]
                    deleted += 1
            return deleted
