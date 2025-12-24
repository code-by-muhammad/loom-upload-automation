from app.csv_pipeline import (
    build_output_csv,
    extract_public_urls,
    index_results_by_source_url,
    parse_csv_bytes,
)


def test_parse_and_extract_public_urls():
    data = b"Full Name,Public URL\nAlice,https://example.com/a.mp4\nBob,\n"
    rows = parse_csv_bytes(data)
    assert len(rows) == 2
    urls = extract_public_urls(rows)
    assert urls == ["https://example.com/a.mp4"]


def test_build_output_csv_maps_results():
    data = b"Full Name,Company,Website,First Name,Email,Public URL\nAlice,C,https://c.com,Alice,a@c.com,https://example.com/a.mp4\n"
    rows = parse_csv_bytes(data)
    items = [
        {
            "source_url": "https://example.com/a.mp4",
            "share_url": "https://www.loom.com/share/xyz",
            "thumbnail_gif_url": "https://cdn.loom.com/sessions/thumbnails/xyz-full-play.gif#t=0.1",
        }
    ]
    mapping = index_results_by_source_url(items)
    out = build_output_csv(rows, results_by_source_url=mapping)
    assert "Loom URL" in out
    assert "loomThumbnail" in out
    assert "https://www.loom.com/share/xyz" in out
    assert "https://cdn.loom.com/sessions/thumbnails/xyz-full-play.gif#t=0.1" in out


