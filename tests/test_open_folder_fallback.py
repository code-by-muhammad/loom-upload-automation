import types
import pytest


class FakePage:
    def __init__(self):
        self.gotos = []
        self.fail_first = True
        self.url = ""

    async def goto(self, url, wait_until=None):
        self.gotos.append(url)
        if self.fail_first:
            self.fail_first = False
            raise RuntimeError("bad url")
        self.url = url


@pytest.mark.asyncio
async def test_open_folder_falls_back_to_home(monkeypatch):
    from app.loom_uploader import LoomUploader

    uploader = LoomUploader(cookies_path=types.SimpleNamespace(read_text=lambda: "[]"), headless=True)

    async def noop(*_args, **_kwargs):
        return None

    monkeypatch.setattr(uploader, "wait_for_page_ready", noop)
    monkeypatch.setattr(uploader, "wait_for_folder_ready", noop)

    page = FakePage()
    await uploader.open_folder(page, "https://bad-folder-url.example.com")

    assert page.gotos[0] == "https://bad-folder-url.example.com"
    assert page.gotos[1] == uploader.HOME_LIBRARY_URL




