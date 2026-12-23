"""Writing and re-reading archive files. Everything streams; nothing is held in memory."""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import os
import zipfile
from dataclasses import dataclass
from typing import BinaryIO, Iterable

csv.field_size_limit(64 * 1024 * 1024)
CHUNK = 1024 * 1024


@dataclass
class FileInfo:
    path: str
    rows: int
    csv_sha256: str
    file_sha256: str
    file_md5: str
    bytes: int


def file_hashes(path: str) -> tuple[str, str, int]:
    sha, md5, size = hashlib.sha256(), hashlib.md5(), 0
    with open(path, "rb") as f:
        while block := f.read(CHUNK):
            sha.update(block); md5.update(block); size += len(block)
    return sha.hexdigest(), md5.hexdigest(), size


def copy_rows(conn, header: str, selects: Iterable, write) -> tuple[int, str]:
    """Stream SELECTs as one CSV into write(). Returns rows as counted by Postgres, and SHA-256."""
    sha, rows = hashlib.sha256(), 0

    def emit(data) -> None:
        sha.update(data); write(data)

    emit((header.replace(" ", "") + "\n").encode())
    for select in selects:
        with conn.cursor() as cur:
            with cur.copy(f"COPY ({select}) TO STDOUT (FORMAT csv)") as cp:
                for block in cp:
                    emit(bytes(block))
            if cur.rowcount < 0:
                raise RuntimeError("Postgres did not report how many rows it sent")
            rows += cur.rowcount
    return rows, sha.hexdigest()


def read_csv(stream: BinaryIO) -> tuple[int, str]:
    """Independent re-read: parse every CSV record and hash the bytes."""
    sha = hashlib.sha256()

    class Tee(io.RawIOBase):
        def readable(self):
            return True

        def readinto(self, b):
            data = stream.read(len(b))
            sha.update(data)
            b[:len(data)] = data
            return len(data)

    text = io.TextIOWrapper(io.BufferedReader(Tee(), CHUNK), encoding="utf-8", newline="")
    rows = sum(1 for _ in csv.reader(text)) - 1  # minus header
    return rows, sha.hexdigest()


def write_gz(conn, path: str, header: str, selects) -> FileInfo:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f, gzip.GzipFile(filename="", fileobj=f, mode="wb", compresslevel=6, mtime=0) as gz:
        rows, csv_sha = copy_rows(conn, header, selects, gz.write)
    return FileInfo(path, rows, csv_sha, *file_hashes(path))


def write_zip(conn, path: str, header: str, selects, manifest: dict) -> FileInfo:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    inner = os.path.basename(path).removesuffix(".zip") + ".csv"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, allowZip64=True, compresslevel=6) as z:
        with z.open(inner, "w", force_zip64=True) as f:
            rows, csv_sha = copy_rows(conn, header, selects, f.write)
        z.writestr("manifest.json", json.dumps({**manifest, "rows": rows, "csv_sha256": csv_sha}, indent=2))
    # Prove the zip opens and holds what Postgres sent, before it goes anywhere.
    with zipfile.ZipFile(path) as z, z.open(inner) as f:
        if read_csv(f) != (rows, csv_sha):
            raise RuntimeError(f"{path}: zip does not read back correctly")
    return FileInfo(path, rows, csv_sha, *file_hashes(path))


def read_gz(path: str) -> tuple[int, str]:
    with gzip.open(path, "rb") as f:
        return read_csv(f)
