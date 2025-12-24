import io
import logging
import os
from pathlib import Path
from typing import List, Optional

from fastapi import Depends, FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field, HttpUrl

from .csv_pipeline import (
    build_output_csv,
    extract_public_urls,
    index_results_by_source_url,
    parse_csv_bytes,
)
from .loom_uploader import LoomUploader

# Configure logging - always show logs based on level
# Default to INFO level, can be overridden via LOG_LEVEL environment variable
log_level = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, log_level, logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

CSV_PATH = Path(__file__).parent.parent / "300leads.csv"
_DEFAULT_COOKIES = Path(__file__).parent.parent / "loom_session.json"
_LOCAL_COOKIES = Path(__file__).parent.parent / "local" / "loom_session.json"
LOOM_COOKIES_PATH = _LOCAL_COOKIES if _LOCAL_COOKIES.exists() else _DEFAULT_COOKIES

app = FastAPI(title="Loom Upload API", version="0.1.0")


class UploadRequest(BaseModel):
    video_urls: Optional[List[HttpUrl]] = None
    folder_name: str = Field(..., min_length=1)
    use_public_urls_from_csv: bool = Field(
        default=False, description="When true, pull URLs from the Public URL column."
    )
    csv_limit: int = Field(
        default=5,
        ge=1,
        le=500,
        description="Maximum number of rows to take from the CSV when falling back.",
    )


def read_public_urls_from_csv(limit: Optional[int] = None) -> List[str]:
    # Backward-compatible helper (for legacy endpoint).
    data = CSV_PATH.read_bytes()
    rows = parse_csv_bytes(data)
    urls = extract_public_urls(rows)
    return urls[:limit] if limit else urls


uploader_instance = LoomUploader(cookies_path=LOOM_COOKIES_PATH)


def get_uploader() -> LoomUploader:
    return uploader_instance


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}


@app.post("/upload_videos_to_loom")
async def upload_videos_to_loom(
    payload: UploadRequest, uploader: LoomUploader = Depends(get_uploader)
) -> dict:
    video_urls: List[str] = [str(url) for url in payload.video_urls or []]

    if payload.use_public_urls_from_csv and not video_urls:
        video_urls = read_public_urls_from_csv(limit=payload.csv_limit)

    if not video_urls:
        raise HTTPException(status_code=400, detail="No video URLs provided.")

    items = await uploader.upload_videos(video_urls, payload.folder_name)
    return {
        "items": items,
        "processed_count": len(items),
        "status": "success",
    }


@app.post("/upload_csv_to_loom")
async def upload_csv_to_loom(
    file: UploadFile = File(...),
    folder_url: str = Form(""),
    uploader: LoomUploader = Depends(get_uploader),
) -> StreamingResponse:
    """
    Accept a CSV upload, extract `Public URL` values, upload videos to Loom, and return a new CSV:
    Full Name,Company,Website,First Name,Loom URL,Email,loomThumbnail
    """
    raw = await file.read()
    if not raw:
        raise HTTPException(status_code=400, detail="CSV file is empty.")

    rows = parse_csv_bytes(raw)
    public_urls = extract_public_urls(rows)
    if not public_urls:
        raise HTTPException(status_code=400, detail="No Public URL values found in CSV.")

    items = await uploader.upload_videos(public_urls, folder_url)
    mapping = index_results_by_source_url(items)
    out_csv = build_output_csv(rows, results_by_source_url=mapping)

    buf = io.BytesIO(out_csv.encode("utf-8"))
    filename = f"loom_output_{Path(file.filename or 'input.csv').stem}.csv"
    headers = {"Content-Disposition": f'attachment; filename="{filename}"'}
    return StreamingResponse(buf, media_type="text/csv", headers=headers)

