from __future__ import annotations

import os
from dataclasses import dataclass, field


def _need(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set")
    return value


@dataclass
class Config:
    dsn: str = field(default_factory=lambda: _need("IOT_PG_DSN"))
    work_dir: str = field(default_factory=lambda: os.environ.get("WORK_DIR", "/tmp/iot-archive"))
    # Full months kept live besides the current one. On 1 Jan with 3: Oct, Nov, Dec stay.
    keep_months: int = field(default_factory=lambda: int(os.environ.get("KEEP_MONTHS", "3")))
    # Nothing is ever removed from RDS unless this is exactly "1".
    allow_drop: bool = field(default_factory=lambda: os.environ.get("ARCHIVE_ALLOW_DROP") == "1")
    s3_bucket: str = field(default_factory=lambda: os.environ.get("ARCHIVE_S3_BUCKET", ""))
    s3_prefix: str = field(default_factory=lambda: os.environ.get("ARCHIVE_S3_PREFIX", "iot-archive").strip("/"))
    region: str = field(default_factory=lambda: os.environ.get("AWS_REGION", "ap-south-1"))
    drive_folder_id: str = field(default_factory=lambda: os.environ.get("DRIVE_FOLDER_ID", ""))
    slack_webhook: str = field(default_factory=lambda: os.environ.get("SLACK_WEBHOOK_URL", ""))

    def __post_init__(self) -> None:
        if self.keep_months < 1:
            raise RuntimeError("KEEP_MONTHS must be at least 1")
