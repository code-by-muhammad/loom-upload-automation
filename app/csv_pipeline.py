import csv
import io
from typing import Dict, Iterable, List, Optional, Sequence, Tuple


INPUT_PUBLIC_URL_COL = "Public URL"

# Output columns required by the user (exact order).
OUTPUT_COLUMNS = [
    "Full Name",
    "Company",
    "Website",
    "First Name",
    "Loom URL",
    "Email",
    "loomThumbnail",
]


def parse_csv_bytes(data: bytes) -> List[Dict[str, str]]:
    """
    Parse CSV bytes into a list of dict rows (preserving header names).
    Missing fields become empty strings.
    """
    text = data.decode("utf-8-sig", errors="replace")
    handle = io.StringIO(text)
    reader = csv.DictReader(handle)
    rows: List[Dict[str, str]] = []
    for row in reader:
        rows.append({k: (v or "") for k, v in row.items()})
    return rows


def extract_public_urls(rows: Sequence[Dict[str, str]], *, column: str = INPUT_PUBLIC_URL_COL) -> List[str]:
    urls: List[str] = []
    for r in rows:
        u = (r.get(column) or "").strip()
        if u:
            urls.append(u)
    return urls


def build_output_csv(
    input_rows: Sequence[Dict[str, str]],
    *,
    results_by_source_url: Dict[str, Dict[str, Optional[str]]],
) -> str:
    """
    Build the output CSV text with required columns.

    results_by_source_url maps:
      source_url -> {"share_url": str|None, "thumbnail_gif_url": str|None}
    """
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=OUTPUT_COLUMNS, extrasaction="ignore")
    writer.writeheader()

    for r in input_rows:
        public_url = (r.get(INPUT_PUBLIC_URL_COL) or "").strip()
        result = results_by_source_url.get(public_url, {}) if public_url else {}

        writer.writerow(
            {
                "Full Name": r.get("Full Name", ""),
                "Company": r.get("Company", ""),
                "Website": r.get("Website", ""),
                "First Name": r.get("First Name", ""),
                "Email": r.get("Email", ""),
                "Loom URL": result.get("share_url") or "",
                "loomThumbnail": result.get("thumbnail_gif_url") or "",
            }
        )

    return out.getvalue()


def index_results_by_source_url(items: Iterable[Dict[str, object]]) -> Dict[str, Dict[str, Optional[str]]]:
    """
    Convert LoomUploader.upload_videos() items into a lookup keyed by source_url.
    """
    out: Dict[str, Dict[str, Optional[str]]] = {}
    for it in items:
        source = it.get("source_url")
        if not isinstance(source, str) or not source:
            continue
        share = it.get("share_url")
        thumb = it.get("thumbnail_gif_url")
        out[source] = {
            "share_url": share if isinstance(share, str) else None,
            "thumbnail_gif_url": thumb if isinstance(thumb, str) else None,
        }
    return out




