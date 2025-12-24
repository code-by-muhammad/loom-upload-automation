import io

import pytest
from fastapi.testclient import TestClient


def test_upload_csv_endpoint_one_and_multiple(monkeypatch):
    from app.main import app, get_uploader

    class FakeUploader:
        async def upload_videos(self, video_urls, folder_url, **_kwargs):
            # Return deterministic mapping
            out = []
            for u in video_urls:
                out.append(
                    {
                        "source_url": u,
                        "share_url": f"https://www.loom.com/share/{u.split('/')[-1]}",
                        "thumbnail_gif_url": f"https://cdn.loom.com/sessions/thumbnails/{u.split('/')[-1]}-full-play.gif#t=0.1",
                    }
                )
            return out

    app.dependency_overrides[get_uploader] = lambda: FakeUploader()
    client = TestClient(app)

    csv_one = "Full Name,Company,Website,First Name,Email,Public URL\nA,C,https://c.com,A,a@c.com,https://example.com/v1.mp4\n"
    resp = client.post(
        "/upload_csv_to_loom",
        data={"folder_url": "https://bad-folder-url.example.com"},
        files={"file": ("input.csv", csv_one.encode("utf-8"), "text/csv")},
    )
    assert resp.status_code == 200
    assert "Loom URL" in resp.text
    assert "loomThumbnail" in resp.text
    assert "https://www.loom.com/share/v1.mp4" in resp.text

    csv_many = (
        "Full Name,Company,Website,First Name,Email,Public URL\n"
        "A,C,https://c.com,A,a@c.com,https://example.com/v1.mp4\n"
        "B,C,https://c.com,B,b@c.com,https://example.com/v2.mp4\n"
    )
    resp2 = client.post(
        "/upload_csv_to_loom",
        data={"folder_url": ""},
        files={"file": ("input.csv", csv_many.encode("utf-8"), "text/csv")},
    )
    assert resp2.status_code == 200
    assert "https://www.loom.com/share/v1.mp4" in resp2.text
    assert "https://www.loom.com/share/v2.mp4" in resp2.text

    app.dependency_overrides.clear()




