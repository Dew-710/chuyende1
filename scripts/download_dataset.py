from __future__ import annotations

import argparse
import sys
import urllib.request
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR))

from fraud_detection.config import CDR_PATH, FEATURES_PATH, LABELS_PATH, ensure_directories  # noqa: E402


URLS = {
    FEATURES_PATH: "https://huggingface.co/datasets/praviveek/ringfence-cdr-in/resolve/refs%2Fconvert%2Fparquet/features_sim/train/0000.parquet",
    LABELS_PATH: "https://huggingface.co/datasets/praviveek/ringfence-cdr-in/resolve/refs%2Fconvert%2Fparquet/labels/train/0000.parquet",
}
CDR_URL = "https://huggingface.co/datasets/praviveek/ringfence-cdr-in/resolve/refs%2Fconvert%2Fparquet/cdr/train/0000.parquet"


def download(url: str, destination: Path) -> None:
    if destination.exists() and destination.stat().st_size > 0:
        print(f"Already exists: {destination.relative_to(ROOT_DIR)}")
        return
    print(f"Downloading {destination.name}...")
    urllib.request.urlretrieve(url, destination)
    print(f"Downloaded {destination.name}: {destination.stat().st_size / 1024 / 1024:.1f} MB")


def main() -> None:
    parser = argparse.ArgumentParser(description="Tải RingFence-CDR-IN từ Hugging Face")
    parser.add_argument("--include-cdr", action="store_true", help="Tải thêm CDR thô khoảng 178 MB")
    args = parser.parse_args()
    ensure_directories()
    for path, url in URLS.items():
        download(url, path)
    if args.include_cdr:
        download(CDR_URL, CDR_PATH)


if __name__ == "__main__":
    main()

