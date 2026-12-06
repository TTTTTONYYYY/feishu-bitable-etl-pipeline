"""Playwright RPA exporter with session reuse, resource blocking, and smart status polling."""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

from pipeline.config import ExporterConfig, PortalCredentials

logger = logging.getLogger(__name__)


class ExporterTimeoutError(TimeoutError):
    """Raised when the remote export job does not finish before poll_timeout_sec."""


class PlaywrightExporter:
    """Automates portal login, export triggering, polling, and file download."""

    def __init__(self, config: ExporterConfig, credentials: PortalCredentials) -> None:
        self._cfg = config
        self._creds = credentials

    def _needs_login(self, page: object) -> bool:
        sel = self._cfg.selectors
        user_sel = sel.get("username_input", 'role=textbox[name*="账号"]')
        try:
            return page.locator(user_sel).first.is_visible(timeout=2000)  # type: ignore[attr-defined]
        except Exception:
            return False

    def _perform_login(self, page: object) -> None:
        sel = self._cfg.selectors
        dismiss_btn = sel.get("dismiss_modal_button")
        if dismiss_btn:
            try:
                loc = page.locator(dismiss_btn).first  # type: ignore[attr-defined]
                if loc.is_visible(timeout=1500):
                    loc.click()
            except Exception:
                pass

        user_sel = sel.get("username_input", 'role=textbox[name*="账号"]')
        pwd_sel = sel.get("password_input", 'role=textbox[name*="密码"]')
        login_btn = sel.get("login_button", 'role=button[name="登录"]')

        page.locator(user_sel).first.fill(self._creds.username)  # type: ignore[attr-defined]
        page.locator(pwd_sel).first.fill(self._creds.password)  # type: ignore[attr-defined]
        page.locator(login_btn).first.click()  # type: ignore[attr-defined]
        page.wait_for_load_state("networkidle", timeout=15000)  # type: ignore[attr-defined]

    def _wait_until_export_ready(self, page: object) -> None:
        sel = self._cfg.selectors
        status_sel = sel.get("top_row_status", ".vxe-body--row:nth-child(1) .task-status")
        ready_text = sel.get("ready_status_text", "已完成")

        deadline = time.monotonic() + self._cfg.poll_timeout_sec
        attempt = 0
        while time.monotonic() < deadline:
            attempt += 1
            try:
                locator = page.locator(status_sel).first  # type: ignore[attr-defined]
                if locator.is_visible(timeout=2000):
                    status_val = locator.inner_text().strip()
                    if ready_text in status_val:
                        logger.info("Export job ready on poll #%d (%s)", attempt, status_val)
                        return
                    logger.info("Poll #%d status='%s', waiting...", attempt, status_val)
            except Exception as exc:
                logger.debug("Poll #%d status check failed: %s", attempt, exc)

            time.sleep(self._cfg.poll_interval_sec)
            page.reload(wait_until="domcontentloaded")  # type: ignore[attr-defined]

        raise ExporterTimeoutError(
            f"Export task did not reach status '{ready_text}' within {self._cfg.poll_timeout_sec}s"
        )

    def export(self, output_path: Optional[Path] = None) -> Path:
        """Run the RPA download flow and return the saved local Excel path."""
        from playwright.sync_api import sync_playwright

        download_dir = Path(self._cfg.download_dir)
        download_dir.mkdir(parents=True, exist_ok=True)
        if output_path is None:
            stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            target_path = download_dir / f"export_{stamp}.xlsx"
        else:
            target_path = Path(output_path)
            target_path.parent.mkdir(parents=True, exist_ok=True)

        tmp_path = target_path.with_suffix(".tmp.xlsx")
        storage_path = Path(self._cfg.storage_state_path)
        blocked_types = set(self._cfg.block_resource_types)
        sel = self._cfg.selectors

        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=self._cfg.headless)
            context = None
            try:
                ctx_kwargs = {"accept_downloads": True}
                if storage_path.is_file():
                    ctx_kwargs["storage_state"] = str(storage_path)
                context = browser.new_context(**ctx_kwargs)

                if blocked_types:
                    context.route(
                        "**/*",
                        lambda route: route.abort()
                        if route.request.resource_type in blocked_types
                        else route.continue_(),
                    )

                page = context.new_page()
                page.goto(self._creds.export_url, wait_until="domcontentloaded")

                if self._needs_login(page):
                    logger.info("Session missing or expired; logging into portal...")
                    self._perform_login(page)
                    page.goto(self._creds.export_url, wait_until="domcontentloaded")
                    context.storage_state(path=str(storage_path))

                export_btn = sel.get("export_trigger_button", ".export-trigger-btn")
                confirm_btn = sel.get("confirm_export_button", 'role=button[name="继续导出"]')
                page.locator(export_btn).first.click()
                with page.expect_popup() as popup_info:
                    page.locator(confirm_btn).first.click()

                download_page = popup_info.value
                download_page.goto(self._creds.download_url, wait_until="domcontentloaded")
                self._wait_until_export_ready(download_page)

                dl_link_sel = sel.get(
                    "top_row_download_link", ".vxe-body--row:nth-child(1) .n-link__inner"
                )
                download_link = download_page.locator(dl_link_sel).first
                download_link.wait_for(state="visible", timeout=10000)

                with download_page.expect_download() as download_info:
                    download_link.click()

                download = download_info.value
                download.save_as(str(tmp_path))
                os.replace(tmp_path, target_path)
                context.storage_state(path=str(storage_path))
                logger.info("Downloaded export workbook to %s", target_path)
                return target_path
            finally:
                if context is not None:
                    context.close()
                browser.close()
