import json
import tempfile
import asyncio
import time
import logging
import re
from pathlib import Path
from typing import List, Sequence, Iterable, Optional, Callable, Dict, Iterator

import httpx
from playwright.async_api import Page, async_playwright, expect

logger = logging.getLogger(__name__)


class LoomUploader:
    HOME_LIBRARY_URL = "https://www.loom.com/looms/videos"

    def __init__(
        self,
        cookies_path: Path,
        headless: bool = True,
        download_timeout: float = 180.0,
    ) -> None:
        self.cookies_path = cookies_path
        self.headless = headless
        self.download_timeout = download_timeout
        self._httpx_cookie_jar: Optional[httpx.Cookies] = None

    def log_step(self, step: str, message: str, *, level: int = logging.INFO) -> None:
        # Keep logs clean and consistent so you can follow the flow in real time.
        logger.log(level, "[%s] %s", step, message)

    async def upload_videos(
        self,
        video_urls: Sequence[str],
        folder_url: str,
        *,
        download_concurrency: int = 4,
        upload_batch_size: int = 10,
        cleanup_local_files: bool = True,
        continue_on_error: bool = True,
        download_retries: int = 1,
        include_thumbnails: bool = True,
        thumbnail_concurrency: int = 10,
    ) -> List[dict]:
        """
        High-level orchestration:
        - Process in batches of *successful downloads*:
          - download URLs in order (bounded by download_concurrency)
          - retry failed downloads up to download_retries
          - if a URL still fails, skip it and pull the next URL (e.g. if #3 fails, include #11)
          - once we have upload_batch_size downloaded files, upload them in one Uppy session
          - cleanup downloaded files for that batch

        Goals:
        - limit disk usage (don't download everything up front)
        - continue if any download fails or any batch upload fails
        - process batches strictly sequentially (no cross-batch overlap)

        Each step is a separate method so you can comment/uncomment during debugging.
        """
        self.log_step(
            "orchestrate",
            f"Starting: {len(video_urls)} videos -> folder_url={folder_url!r} (download_concurrency={download_concurrency}, upload_batch_size={upload_batch_size})",
        )
        if upload_batch_size < 1:
            raise ValueError("upload_batch_size must be >= 1")
        if download_concurrency < 1:
            raise ValueError("download_concurrency must be >= 1")

        results: List[dict] = []
        download_failures_total = 0

        cookies = self.load_cookies()
        async with async_playwright() as pw:
            self.log_step("browser", f"Launching Chromium (headless={self.headless})")
            browser = await pw.chromium.launch(
                headless=self.headless,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            context = await browser.new_context()
            await context.add_cookies(cookies)
            self.log_step("browser", "Browser context created + cookies added")

            batch_idx = 1
            cursor = 0
            total_urls = len(video_urls)

            while cursor < total_urls:
                batch_paths, cursor, failures = await self._download_success_batch(
                    video_urls,
                    start_index=cursor,
                    target_successes=upload_batch_size,
                    concurrency=download_concurrency,
                    retries=download_retries,
                )
                if failures:
                    download_failures_total += len(failures)
                    self.log_step(
                        "download_batch",
                        f"Batch {batch_idx}: {len(failures)} download(s) failed while filling batch",
                        level=logging.WARNING,
                    )

                if not batch_paths:
                    self.log_step(
                        "upload_loop",
                        f"Batch {batch_idx}: no successful downloads; stopping",
                        level=logging.WARNING,
                    )
                    break

                batch_source_urls = [u for (u, _p) in batch_paths]
                local_paths = [_p for (_u, _p) in batch_paths]

                self.log_step("upload_loop", f"Uploading batch {batch_idx}: {len(local_paths)} files")
                page = await context.new_page()
                try:
                    await self.open_folder(page, folder_url)
                    batch_share_urls = await self.upload_batch(page, local_paths)

                    # Best-effort: assume Loom returns share URLs in the same order as attached files.
                    batch_items: List[dict] = []
                    for src, share in zip(batch_source_urls, batch_share_urls):
                        batch_items.append({"source_url": src, "share_url": share})
                    if include_thumbnails and batch_share_urls:
                        thumbs = await self.fetch_thumbnail_urls(
                            batch_share_urls, concurrency=thumbnail_concurrency
                        )
                        for item in batch_items:
                            item["thumbnail_gif_url"] = thumbs.get(item["share_url"])
                    results.extend(batch_items)
                    self.log_step(
                        "upload_loop",
                        f"Batch {batch_idx} done: {len(batch_share_urls)} share urls",
                    )
                except Exception as e:
                    self.log_step(
                        "upload_loop",
                        f"Batch {batch_idx} failed: {e}",
                        level=logging.ERROR,
                    )
                    if not continue_on_error:
                        raise
                finally:
                    await page.close()
                    if cleanup_local_files:
                        self.cleanup_files(local_paths)

                batch_idx += 1

            await browser.close()
            self.log_step("browser", "Browser closed")

        self.log_step(
            "orchestrate",
            f"Done: uploaded {len(results)} videos (download_failures={download_failures_total})",
        )
        return results

    async def fetch_thumbnail_urls(
        self, share_urls: Sequence[str], *, concurrency: int = 10
    ) -> Dict[str, Optional[str]]:
        """
        Best-effort thumbnail GIF URL resolution for Loom share URLs.

        Strategy:
        - Fetch the share page HTML (authenticated via cookies) and extract the session thumbnail base:
          https://cdn.loom.com/sessions/thumbnails/<id>-<hash>.jpg
          Then convert to:
          https://cdn.loom.com/sessions/thumbnails/<id>-<hash>-full-play.gif#t=0.1
        - Fallback to Loom oEmbed thumbnail_url if HTML parsing fails.

        Returns mapping: share_url -> thumbnail_gif_url (or None).
        """
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")

        sem = asyncio.Semaphore(concurrency)
        out: Dict[str, Optional[str]] = {u: None for u in share_urls}

        async with httpx.AsyncClient(follow_redirects=True, timeout=30.0) as client:
            async def _one(u: str) -> None:
                async with sem:
                    # 1) Try authenticated share-page HTML parsing
                    try:
                        jar = self._get_httpx_cookie_jar()
                        resp = await client.get(u, cookies=jar)
                        resp.raise_for_status()
                        html = resp.text

                        # Example found in share page:
                        # https://cdn.loom.com/sessions/thumbnails/<id>-<hash>.jpg
                        m = re.search(
                            r"https://cdn\.loom\.com/sessions/thumbnails/[A-Za-z0-9]+-[A-Za-z0-9]+\.jpg",
                            html,
                        )
                        if m:
                            jpg = m.group(0)
                            full_play = jpg[:-4] + "-full-play.gif#t=0.1"
                            out[u] = full_play
                            return
                    except Exception:
                        pass

                    # 2) Fallback to oEmbed thumbnail_url (may be generic for protected videos)
                    try:
                        resp = await client.get(
                            "https://www.loom.com/v1/oembed", params={"url": u}
                        )
                        resp.raise_for_status()
                        data = resp.json()
                        thumb = data.get("thumbnail_url")
                        if isinstance(thumb, str) and thumb:
                            # If oEmbed gives us a .jpg, upgrade to full-play.gif if possible.
                            if thumb.endswith(".jpg"):
                                out[u] = thumb[:-4] + "-full-play.gif#t=0.1"
                            else:
                                out[u] = thumb
                    except Exception:
                        out[u] = None

            await asyncio.gather(*[asyncio.create_task(_one(u)) for u in share_urls])

        return out

    def _get_httpx_cookie_jar(self) -> httpx.Cookies:
        """
        Convert the Playwright-style cookies JSON file into an httpx cookie jar.
        Cached for reuse across multiple thumbnail fetches.
        """
        if self._httpx_cookie_jar is not None:
            return self._httpx_cookie_jar

        jar = httpx.Cookies()
        try:
            raw = json.loads(self.cookies_path.read_text())
            for c in raw:
                try:
                    jar.set(
                        c["name"],
                        c["value"],
                        domain=c.get("domain"),
                        path=c.get("path", "/"),
                    )
                except Exception:
                    continue
        except Exception:
            # Best-effort: return empty jar
            pass

        self._httpx_cookie_jar = jar
        return jar

    # -----------------------------
    # Cookies
    # -----------------------------

    def load_cookies(self) -> List[dict]:
        self.log_step("cookies", f"Loading cookies from {str(self.cookies_path)!r}")
        with self.cookies_path.open() as handle:
            raw_cookies = json.load(handle)
        normalized = self.normalize_cookies(raw_cookies)
        self.log_step("cookies", f"Loaded {len(normalized)} cookies")
        return normalized

    @staticmethod
    def normalize_cookies(raw_cookies: Iterable[dict]) -> List[dict]:
        """
        Normalize cookies from common export formats (e.g., Chrome extensions)
        into Playwright's expected cookie format.
        """
        normalized: List[dict] = []
        for cookie in raw_cookies:
            same_site = cookie.get("sameSite", "Lax")
            if same_site in ("unspecified", "no_restriction"):
                same_site = "None"
            elif same_site not in ("Strict", "Lax", "None"):
                same_site = "Lax"

            normalized.append(
                {
                    "name": cookie["name"],
                    "value": cookie["value"],
                    "domain": cookie["domain"],
                    "path": cookie.get("path", "/"),
                    "expires": cookie.get("expirationDate", -1),
                    "httpOnly": cookie.get("httpOnly", False),
                    "secure": cookie.get("secure", False),
                    "sameSite": same_site,
                }
            )
        return normalized

    # -----------------------------
    # Downloading
    # -----------------------------

    async def download_video(self, url: str) -> Path:
        self.log_step("download_one", f"Downloading {url!r}")
        async with httpx.AsyncClient(
            follow_redirects=True, timeout=self.download_timeout
        ) as client:
            async with client.stream("GET", url) as response:
                response.raise_for_status()
                out: Optional[Path] = None
                try:
                    with tempfile.NamedTemporaryFile(delete=False, suffix=".mp4") as tmp:
                        out = Path(tmp.name)
                        async for chunk in response.aiter_bytes():
                            tmp.write(chunk)
                    self.log_step("download_one", f"Downloaded -> {str(out)!r}")
                    return out
                except Exception:
                    if out is not None:
                        try:
                            out.unlink(missing_ok=True)
                        except Exception:
                            pass
                    raise

    async def download_batch(
        self,
        video_urls: Sequence[str],
        *,
        concurrency: int,
        retries: int = 1,
    ) -> tuple[List[Optional[Path]], Dict[int, str]]:
        """
        Download a batch of URLs with bounded concurrency.
        Returns:
        - paths: List[Optional[Path]] same length/order as video_urls (None if failed)
        - failures: {index: error_message}
        """
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if retries < 0:
            raise ValueError("retries must be >= 0")

        sem = asyncio.Semaphore(concurrency)
        failures: Dict[int, str] = {}
        paths: List[Optional[Path]] = [None] * len(video_urls)

        async def _one(idx: int, url: str) -> None:
            async with sem:
                last_err: Optional[BaseException] = None
                for attempt in range(retries + 1):
                    try:
                        paths[idx] = await self.download_video(url)
                        return
                    except Exception as e:
                        last_err = e
                        if attempt < retries:
                            await asyncio.sleep(min(2.0, 0.2 * (attempt + 1)))
                        continue
                failures[idx] = str(last_err) if last_err else "unknown download error"

        tasks = [asyncio.create_task(_one(i, url)) for i, url in enumerate(video_urls)]
        await asyncio.gather(*tasks)
        return paths, failures

    async def _download_success_batch(
        self,
        video_urls: Sequence[str],
        *,
        start_index: int,
        target_successes: int,
        concurrency: int,
        retries: int,
    ) -> tuple[List[tuple[str, Path]], int, Dict[int, str]]:
        """
        Fill a batch with N successful downloads.

        - Downloads URLs in order starting at start_index.
        - Runs up to `concurrency` downloads in parallel.
        - Retries each URL up to `retries`.
        - Skips permanently failing URLs and continues pulling new URLs until:
          - we have target_successes successful downloads, or
          - we run out of URLs.

        Returns:
        - paths: successful downloads (length <= target_successes)
        - next_index: cursor position in the input URL list
        - failures: {absolute_url_index: error_message} for permanently failed URLs
        """
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if retries < 0:
            raise ValueError("retries must be >= 0")
        if target_successes < 1:
            raise ValueError("target_successes must be >= 1")
        if start_index < 0:
            raise ValueError("start_index must be >= 0")

        successes: List[tuple[str, Path]] = []
        failures: Dict[int, str] = {}

        async def _download_with_retries(url: str) -> Path:
            last_err: Optional[BaseException] = None
            for attempt in range(retries + 1):
                try:
                    return await self.download_video(url)
                except Exception as e:
                    last_err = e
                    if attempt < retries:
                        await asyncio.sleep(min(2.0, 0.2 * (attempt + 1)))
                    continue
            raise RuntimeError(str(last_err) if last_err else "unknown download error")

        in_flight: Dict[int, asyncio.Task] = {}
        cursor = start_index
        total = len(video_urls)

        def _maybe_launch() -> None:
            nonlocal cursor
            # Only launch what we still need for this batch.
            while (
                cursor < total
                and len(in_flight) < concurrency
                and (len(successes) + len(in_flight)) < target_successes
            ):
                idx = cursor
                cursor += 1
                in_flight[idx] = asyncio.create_task(_download_with_retries(video_urls[idx]))

        _maybe_launch()

        while len(successes) < target_successes and (in_flight or cursor < total):
            if not in_flight:
                _maybe_launch()
                if not in_flight:
                    break

            done, _ = await asyncio.wait(
                set(in_flight.values()), return_when=asyncio.FIRST_COMPLETED
            )

            # Map tasks back to indices
            done_indices = [i for i, t in in_flight.items() if t in done]
            for idx in done_indices:
                task = in_flight.pop(idx)
                try:
                    path = task.result()
                    successes.append((video_urls[idx], path))
                except Exception as e:
                    failures[idx] = str(e)

            _maybe_launch()

        return successes, cursor, failures

    async def download_all_videos(
        self, video_urls: Sequence[str], *, concurrency: int = 4
    ) -> List[Path]:
        """
        Download all URLs first, with bounded concurrency.
        Returns paths in the same order as video_urls.
        """
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")

        self.log_step(
            "download_all",
            f"Starting {len(video_urls)} downloads (concurrency={concurrency})",
        )
        sem = asyncio.Semaphore(concurrency)

        async def _one(idx: int, url: str) -> tuple[int, Path]:
            async with sem:
                path = await self.download_video(url)
                return idx, path

        tasks = [asyncio.create_task(_one(i, url)) for i, url in enumerate(video_urls)]
        results = await asyncio.gather(*tasks)

        ordered = [p for _, p in sorted(results, key=lambda t: t[0])]
        self.log_step("download_all", f"Completed downloads: {len(ordered)} files")
        return ordered

    def cleanup_files(self, paths: Iterable[Path]) -> None:
        for p in paths:
            try:
                p.unlink(missing_ok=True)
            except Exception:
                pass

    # -----------------------------
    # Playwright / uploading
    # -----------------------------

    async def upload_local_videos(
        self, local_paths: Sequence[Path], folder_url: str, *, upload_batch_size: int = 10
    ) -> List[str]:
        # Back-compat / internal helper: callers should prefer upload_videos() which now streams by batch.
        cookies = self.load_cookies()
        results: List[str] = []

        if upload_batch_size < 1:
            raise ValueError("upload_batch_size must be >= 1")

        async with async_playwright() as pw:
            self.log_step("browser", f"Launching Chromium (headless={self.headless})")
            browser = await pw.chromium.launch(
                headless=self.headless,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            context = await browser.new_context()
            await context.add_cookies(cookies)
            self.log_step("browser", "Browser context created + cookies added")

            for batch_idx, batch_paths in enumerate(
                self._chunked(list(local_paths), upload_batch_size), start=1
            ):
                self.log_step(
                    "upload_loop",
                    f"Uploading batch {batch_idx}: {len(batch_paths)} files",
                )
                page = await context.new_page()
                try:
                    await self.open_folder(page, folder_url)
                    batch_share_urls = await self.upload_batch(page, batch_paths)
                    results.extend(batch_share_urls)
                    self.log_step(
                        "upload_loop",
                        f"Batch {batch_idx} done: {len(batch_share_urls)} share urls",
                    )
                finally:
                    await page.close()

            await browser.close()
            self.log_step("browser", "Browser closed")

        return results

    async def open_folder(self, page: Page, folder_url: str) -> None:
        target = folder_url if (folder_url or "").startswith("http") else self.HOME_LIBRARY_URL
        try:
            self.log_step("open_folder", f"Navigating to folder_url={target!r}")
            await page.goto(target, wait_until="domcontentloaded")
            await self.wait_for_page_ready(page)
            await self.wait_for_folder_ready(page)
            self.log_step("open_folder", f"Folder ready (url={page.url!r})")
            return
        except Exception as e:
            self.log_step(
                "open_folder",
                f"Failed to open folder_url={target!r}, falling back to home library: {e}",
                level=logging.WARNING,
            )

        self.log_step("open_folder", f"Navigating to home library {self.HOME_LIBRARY_URL!r}")
        await page.goto(self.HOME_LIBRARY_URL, wait_until="domcontentloaded")
        await self.wait_for_page_ready(page)
        await self.wait_for_folder_ready(page)
        self.log_step("open_folder", f"Folder ready (url={page.url!r})")

    async def wait_for_page_ready(self, page: Page) -> None:
        # Stronger than arbitrary sleeps: ensure JS+network is mostly idle.
        self.log_step("page_ready", "Waiting for domcontentloaded + (best-effort) networkidle")
        await page.wait_for_load_state("domcontentloaded")
        try:
            await page.wait_for_load_state("networkidle", timeout=30_000)
        except Exception:
            # Some pages keep long-polling; that's ok as long as key UI is ready.
            pass

    async def wait_for_folder_ready(self, page: Page) -> None:
        # The key interaction entry point must exist and be visible.
        self.log_step("folder_ready", 'Waiting for "New video" button to be visible+enabled')
        new_video_btn = page.get_by_role("button", name=re.compile(r"^New video$", re.I))
        await expect(new_video_btn).to_be_visible(timeout=30_000)
        await expect(new_video_btn).to_be_enabled(timeout=30_000)

    async def upload_batch(self, page: Page, local_paths: Sequence[Path]) -> List[str]:
        """
        Upload up to N local files in a single Uppy session:
        - open upload menu
        - choose upload option
        - attach multiple files at once
        - click Upload once
        - collect newly appearing share URLs
        """
        if not local_paths:
            return []

        existing = await self._current_share_hrefs(page)

        self.log_step("upload_batch", "Opening upload menu")
        await self.open_upload_menu(page)
        self.log_step("upload_batch", "Choosing upload option")
        await self.choose_upload_option(page)
        self.log_step("upload_batch", f"Attaching {len(local_paths)} file(s)")
        await self.attach_files(page, local_paths)
        self.log_step("upload_batch", "Confirming upload")
        await self.confirm_upload(page)

        # Ensure upload actually started. If not, fail fast.
        await self.wait_for_upload_start(page, timeout_seconds=30.0)

        self.log_step("upload_batch", "Waiting for share URLs to appear")
        new_urls = await self.wait_for_new_share_urls(
            page, existing_hrefs=existing, expected_new=len(local_paths), timeout_seconds=900.0
        )
        return new_urls

    async def open_upload_menu(self, page: Page) -> None:
        new_video_btn = page.get_by_role("button", name=re.compile(r"^New video$", re.I))
        await expect(new_video_btn).to_be_visible(timeout=30_000)
        # Loom sometimes shows sticky header/tooltips ("profile bubble") that can intercept pointer events.
        # Strategy: try normal click, then dismiss overlays (Esc) and retry, then force-click as last resort.
        try:
            await new_video_btn.click(timeout=10_000)
            return
        except Exception as e:
            msg = str(e)
            if "intercept" not in msg and "Timeout" not in msg and "timeout" not in msg:
                raise

        try:
            await page.keyboard.press("Escape")
        except Exception:
            pass
        try:
            await page.wait_for_timeout(150)
        except Exception:
            pass

        try:
            await new_video_btn.click(timeout=10_000)
            return
        except Exception:
            await new_video_btn.click(timeout=10_000, force=True)
            return

    async def choose_upload_option(self, page: Page) -> None:
        # Prefer exact match; fall back to broader text match.
        candidates = [
            page.get_by_text("Upload a video", exact=True),
            page.get_by_text("Upload", exact=False),
        ]
        for locator in candidates:
            if await locator.count() > 0:
                await locator.first.click(timeout=10_000)
                return
        raise RuntimeError('Could not find "Upload" option after opening New video menu.')

    async def attach_files(self, page: Page, local_paths: Sequence[Path]) -> None:
        # Loom uses Uppy for uploads. There can be multiple <input type="file"> on the page,
        # so we prefer inputs under the Uppy dashboard/root, then fall back to the first one.
        candidates = [
            page.locator('.uppy-Dashboard input[type="file"]'),
            page.locator('.uppy-Root input[type="file"]'),
            page.locator('input[type="file"]'),
        ]
        for locator in candidates:
            try:
                if await locator.count() > 0:
                    file_input = locator.first
                    await expect(file_input).to_be_attached(timeout=30_000)
                    await file_input.set_input_files([str(p) for p in local_paths])
                    return
            except Exception:
                continue
        raise RuntimeError('Could not find file input to attach upload.')

    async def confirm_upload(self, page: Page) -> None:
        # Loom's upload modal is powered by Uppy. In practice the upload button can take
        # a while to appear/enable after attaching multiple files, so we poll for it.
        deadline = time.monotonic() + 180.0
        last_error: Optional[BaseException] = None

        # Prefer stable Uppy selector, with aria-label fallback.
        candidates = [
            page.locator("button.uppy-StatusBar-actionBtn--upload").first,
            page.locator('button[aria-label^="Upload"][data-uppy-super-focusable="true"]').first,
        ]

        while time.monotonic() < deadline:
            # If upload already started (e.g. click happened but we missed logging), return.
            try:
                snap = await self._get_uppy_snapshot(page)
                classes = (snap.get("statusBarClasses") or "").lower()
                text = (snap.get("statusBarText") or "").lower()
                progress = snap.get("progressValue")
                if "is-uploading" in classes or "uploading" in text or "processing" in text:
                    self.log_step("confirm_upload", "Upload already started")
                    return
                if isinstance(progress, (int, float)) and progress > 0:
                    self.log_step("confirm_upload", "Upload already started (progress > 0)")
                    return
            except Exception:
                pass

            for upload_btn in candidates:
                try:
                    if await upload_btn.count() < 1:
                        continue
                    try:
                        await upload_btn.scroll_into_view_if_needed()
                    except Exception:
                        pass

                    # Click (with fallbacks)
                    try:
                        await upload_btn.click(timeout=5_000)
                    except Exception:
                        try:
                            await upload_btn.click(timeout=5_000, force=True)
                        except Exception:
                            try:
                                await page.evaluate(
                                    """
() => {
  const btn =
    document.querySelector('button.uppy-StatusBar-actionBtn--upload') ||
    document.querySelector('button[aria-label^="Upload"][data-uppy-super-focusable="true"]');
  if (btn) btn.click();
}
"""
                                )
                            except Exception:
                                pass

                    # Validate upload actually starts before returning.
                    await self.wait_for_upload_start(page, timeout_seconds=30.0)
                    self.log_step("confirm_upload", "Upload confirmation click applied (upload started)")
                    return
                except Exception as e:
                    last_error = e
                    continue

            await page.wait_for_timeout(500)

        raise RuntimeError("Could not click the upload confirmation button") from last_error

    async def _get_uppy_snapshot(self, page: Page) -> Dict[str, object]:
        """
        Single DOM snapshot of Uppy state (best-effort).
        Using evaluate() avoids flaky locator semantics and lets us capture text/classes/disabled state.
        """
        return await page.evaluate(
            """
() => {
  const uploadBtn =
    document.querySelector('button.uppy-StatusBar-actionBtn--upload') ||
    document.querySelector('button[aria-label^="Upload"][data-uppy-super-focusable="true"]') ||
    null;

  const statusBarEl =
    document.querySelector('.uppy-StatusBar') ||
    null;

  const uploadingEl =
    document.querySelector('.uppy-StatusBar.is-uploading') ||
    null;

  const statusIndicator =
    document.querySelector('.uppy-StatusBar-statusIndicator') ||
    null;

  const progressEl =
    document.querySelector('[role="progressbar"]') ||
    document.querySelector('progress') ||
    null;

  let progressValue = null;
  if (progressEl) {
    const ariaNow = progressEl.getAttribute && progressEl.getAttribute('aria-valuenow');
    if (ariaNow != null && ariaNow !== '') progressValue = Number(ariaNow);
    if (progressValue == null || Number.isNaN(progressValue)) {
      const val = progressEl.value;
      if (typeof val === 'number' && !Number.isNaN(val)) progressValue = val;
    }
  }

  const statusBarTextRaw =
    (uploadingEl && uploadingEl.textContent) ||
    (statusIndicator && statusIndicator.textContent) ||
    (statusBarEl && statusBarEl.textContent) ||
    '';
  const statusBarText = statusBarTextRaw ? statusBarTextRaw.trim() : null;

  const alerts = Array.from(document.querySelectorAll('[role="alert"], [aria-live="assertive"], [aria-live="polite"]'))
    .map(n => (n && n.textContent ? n.textContent.trim() : ''))
    .filter(Boolean)
    .slice(0, 5);

  return {
    uploadBtnOuterHTML: uploadBtn ? uploadBtn.outerHTML : null,
    uploadBtnDisabled: uploadBtn ? !!uploadBtn.disabled : null,
    statusBarText,
    statusBarClasses: statusBarEl ? (statusBarEl.className || '') : null,
    progressValue,
    alerts,
    url: window.location.href,
  };
}
"""
        )

    async def wait_for_upload_start(self, page: Page, *, timeout_seconds: float = 20.0) -> None:
        """
        Best-effort detection that Uppy transitioned into an uploading state.
        We check a few stable-ish signals:
        - Uppy status indicator / uploading class appears
        - Upload button becomes disabled
        """
        deadline = time.monotonic() + timeout_seconds

        while time.monotonic() < deadline:
            try:
                snap = await self._get_uppy_snapshot(page)

                classes = (snap.get("statusBarClasses") or "").lower()
                text = (snap.get("statusBarText") or "").lower()
                progress = snap.get("progressValue")
                btn_disabled = snap.get("uploadBtnDisabled")

                # Strict: don't treat mere element presence as "started".
                if "is-uploading" in classes:
                    return
                # Some pages expose a progressbar with aria-valuenow=0 while still "waiting".
                # Only treat progress as started once it moves beyond 0.
                if isinstance(progress, (int, float)) and progress > 0:
                    return
                if btn_disabled is True:
                    return
                # "Upload 1 file" is NOT an uploading signal. Require "uploading" / "processing" explicitly.
                if text and ("uploading" in text or "processing" in text):
                    return
            except Exception:
                pass

            await page.wait_for_timeout(300)

        raise TimeoutError(f"Upload did not appear to start after {timeout_seconds:.0f}s")

    async def _current_share_hrefs(self, page: Page) -> set[str]:
        # Kept for backward internal use; prefers ordered list variant below.
        return set(await self._current_share_hrefs_ordered(page))

    async def _current_share_hrefs_ordered(self, page: Page) -> List[str]:
        hrefs: List[str] = []
        seen: set[str] = set()
        try:
            links = page.locator('a[href*="/share/"]')
            n = await links.count()
            for i in range(n):
                href = await links.nth(i).get_attribute("href")
                if not href or "/share/" not in href:
                    continue
                if href.startswith("/"):
                    href = f"https://www.loom.com{href}"
                if href not in seen:
                    seen.add(href)
                    hrefs.append(href)
        except Exception:
            pass
        return hrefs

    async def wait_for_new_share_urls(
        self,
        page: Page,
        *,
        existing_hrefs: set[str],
        expected_new: int,
        timeout_seconds: float,
    ) -> List[str]:
        deadline = time.monotonic() + timeout_seconds
        found: List[str] = []

        while time.monotonic() < deadline:
            current_ordered = await self._current_share_hrefs_ordered(page)
            new_ordered = [h for h in current_ordered if h not in existing_hrefs]
            found = new_ordered
            if len(found) >= expected_new:
                return found[:expected_new]
            await page.wait_for_timeout(1_000)

        raise TimeoutError(
            f"Timed out waiting for {expected_new} new share URLs (got {len(found)})"
        )

    @staticmethod
    def _chunked(items: List[Path], size: int) -> Iterator[List[Path]]:
        for i in range(0, len(items), size):
            yield items[i : i + size]

    @staticmethod
    def _chunked_list(items: List[str], size: int) -> Iterator[List[str]]:
        for i in range(0, len(items), size):
            yield items[i : i + size]

    async def wait_for_share_url(self, page: Page, *, timeout_seconds: float) -> str:
        """
        Loom may or may not navigate. We accept either:
        - page.url becomes /share/
        - a /share/ link appears in the folder listing (most recent item)
        """
        deadline = time.monotonic() + timeout_seconds

        while time.monotonic() < deadline:
            if "/share/" in page.url:
                return page.url

            try:
                video_links = page.locator('a[href*="/share/"]')
                if await video_links.count() > 0:
                    href = await video_links.first.get_attribute("href")
                    if href and "/share/" in href:
                        if href.startswith("/"):
                            return f"https://www.loom.com{href}"
                        return href
            except Exception:
                pass

            await page.wait_for_timeout(2_000)

        raise TimeoutError(
            f"Upload timed out: no share URL found after {timeout_seconds:.0f}s"
        )

    # Backwards compatibility: previous internal names
    _load_cookies = load_cookies
    _download_video = download_video
    # _upload_single removed (single-file upload is superseded by upload_batch)

