#!/usr/bin/env python3
"""Manual test script to upload 2 videos to Loom."""
import asyncio
import logging
from pathlib import Path

from app.loom_uploader import LoomUploader


async def main():
    # LoomUploader uses Python's logging module; without configuring logging,
    # INFO-level step logs won't show by default.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    # Test with videos from the CSV
    test_urls = [
        "https://example.com/video1.mp4",
        "https://example.com/video2.mp4",
        # Add your test video URLs here
    ]
    
    folder_url = "https://www.loom.com/looms/videos/YOUR_FOLDER_ID_HERE"
    cookies_path = Path(__file__).parent / "local" / "loom_session.json"
    
    print(f"🚀 Starting...")
    
    uploader = LoomUploader(cookies_path=cookies_path, headless=False, download_timeout=300.0)
    try:
        items = await uploader.upload_videos(test_urls, folder_url, upload_batch_size=10)
        print(f"\n✅ Successfully uploaded {len(items)} videos!")
        print("Results:")
        for it in items:
            print(it)
    except Exception as e:
        print(f"\n❌ Error during upload: {e}")
        raise


if __name__ == "__main__":
    asyncio.run(main())

