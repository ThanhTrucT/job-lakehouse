"""Đẩy data/landing (và data/quarantine) lên object storage tương thích S3, giữ nguyên cấu trúc thư mục."""
import logging
import os
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("upload")

BUCKET = os.environ["S3_BUCKET"]


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],             # AWS S3 thật thì bỏ dòng này
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",                            # kho local không dùng region, nhưng boto3 bắt buộc có
        config=Config(s3={"addressing_style": "path"}),     # path-style: http://localhost:9000/<bucket>/<key>
    )


def ensure_bucket(s3) -> None:
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BUCKET)
        log.info("Đã tạo bucket %s", BUCKET)


def upload_zone(s3, zone: str) -> int:
    """zone = 'landing' hoặc 'quarantine'. Key = đường dẫn tương đối tính từ data/."""
    base = PROJECT_ROOT / "data"
    count = 0
    for path in sorted((base / zone).rglob("*.jsonl")):
        key = path.relative_to(base).as_posix()             # landing/careerviet/ingest_date=.../jobs.jsonl
        s3.upload_file(str(path), BUCKET, key)               # cùng key → ghi đè (idempotent)
        log.info("Uploaded s3://%s/%s (%d bytes)", BUCKET, key, path.stat().st_size)
        count += 1
    return count


def main() -> None:
    s3 = s3_client()
    ensure_bucket(s3)
    n = upload_zone(s3, "landing") + upload_zone(s3, "quarantine")
    log.info("Xong: %d file", n)


if __name__ == "__main__":
    main()