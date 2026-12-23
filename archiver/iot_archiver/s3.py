from __future__ import annotations

import hashlib

import boto3
from boto3.s3.transfer import TransferConfig

from .config import Config
from .files import CHUNK, FileInfo

STORAGE_CLASS = "GLACIER_IR"


class S3:
    def __init__(self, cfg: Config):
        if not cfg.s3_bucket:
            raise RuntimeError("ARCHIVE_S3_BUCKET is not set")
        self.bucket, self.prefix = cfg.s3_bucket, cfg.s3_prefix
        self.client = boto3.client("s3", region_name=cfg.region)

    def key(self, name: str) -> str:
        return f"{self.prefix}/{name}" if self.prefix else name

    def upload(self, info: FileInfo, key: str) -> str:
        self.client.upload_file(info.path, self.bucket, key, ExtraArgs={
            "StorageClass": STORAGE_CLASS,
            "ServerSideEncryption": "AES256",
            "ContentType": "text/csv",
            "ContentEncoding": "gzip",   # aws_s3 only unzips on import when this is set
            "Metadata": {"rows": str(info.rows), "csv-sha256": info.csv_sha256},
        }, Config=TransferConfig(multipart_chunksize=64 * 1024 * 1024, max_concurrency=4))
        return f"s3://{self.bucket}/{key}"

    def download(self, location: str, path: str) -> str:
        """Fetch the stored object itself and return its SHA-256."""
        bucket, key = location.removeprefix("s3://").split("/", 1)
        obj = self.client.get_object(Bucket=bucket, Key=key)
        if obj.get("StorageClass") != STORAGE_CLASS:
            raise RuntimeError(f"{location} is stored as {obj.get('StorageClass')}, not {STORAGE_CLASS}")
        sha = hashlib.sha256()
        with open(path, "wb") as f:
            for block in obj["Body"].iter_chunks(CHUNK):
                sha.update(block); f.write(block)
        return sha.hexdigest()
