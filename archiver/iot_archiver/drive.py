"""Uploads to the IOT_DB folder as the Google account that owns it.

A service account has no storage in a personal Gmail Drive, so this signs in with a
refresh token for that account (see drive_auth.py), kept in Secrets Manager.
Nothing here deletes or overwrites a Drive file.
"""
from __future__ import annotations

import os

from .config import Config, _need
from .files import FileInfo

FOLDER = "application/vnd.google-apps.folder"
TAG = "itarang_iot"


def _q(s: str) -> str:
    return s.replace("\\", "\\\\").replace("'", "\\'")


class Drive:
    def __init__(self, cfg: Config, service=None):
        if not cfg.drive_folder_id:
            raise RuntimeError("DRIVE_FOLDER_ID is not set")
        self.root = cfg.drive_folder_id
        self.svc = service or self._service()

    @staticmethod
    def _service():
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build
        creds = Credentials(
            None, refresh_token=_need("DRIVE_REFRESH_TOKEN"), client_id=_need("DRIVE_CLIENT_ID"),
            client_secret=_need("DRIVE_CLIENT_SECRET"), token_uri="https://oauth2.googleapis.com/token",
            scopes=["https://www.googleapis.com/auth/drive"])
        return build("drive", "v3", credentials=creds, cache_discovery=False)

    def check(self) -> dict:
        """Confirm the account, the folder and that the folder is not link-shared."""
        about = self.svc.about().get(fields="user(emailAddress),storageQuota(limit,usage)").execute(num_retries=5)
        folder = self.svc.files().get(
            fileId=self.root, fields="name,mimeType,trashed,permissions(type)").execute(num_retries=5)
        if folder["mimeType"] != FOLDER or folder.get("trashed"):
            raise RuntimeError("DRIVE_FOLDER_ID is not a live folder")
        if any(p["type"] == "anyone" for p in folder.get("permissions", [])):
            raise RuntimeError(f"Drive folder {folder['name']} is open to anyone with the link; "
                               "vehicle locations would be exposed. Make it private first.")
        q = about["storageQuota"]
        free = int(q["limit"]) - int(q["usage"]) if q.get("limit") else None
        return {"account": about["user"]["emailAddress"], "folder": folder["name"], "free_bytes": free}

    def _month_folder(self, name: str) -> str:
        found = self.svc.files().list(
            q=f"name = '{_q(name)}' and '{_q(self.root)}' in parents and mimeType = '{FOLDER}' and trashed = false",
            fields="files(id)", pageSize=1).execute(num_retries=5)["files"]
        if found:
            return found[0]["id"]
        return self.svc.files().create(
            body={"name": name, "mimeType": FOLDER, "parents": [self.root]}, fields="id").execute(num_retries=5)["id"]

    def upload(self, info: FileInfo, month: str) -> tuple[str, str]:
        """Upload and return (file id, link). An identical earlier upload is reused."""
        from googleapiclient.http import MediaFileUpload
        free = self.check()["free_bytes"]
        if free is not None and free < info.bytes * 1.05:
            raise RuntimeError(f"Google Drive has {free / 1e9:.1f} GB free, {info.bytes / 1e9:.1f} GB needed")
        folder, name = self._month_folder(month), os.path.basename(info.path)
        fields = "id,webViewLink,md5Checksum,size"
        same = self.svc.files().list(
            q=f"'{_q(folder)}' in parents and appProperties has {{ key='{TAG}' and value='{info.file_md5}' }} "
              "and trashed = false", fields=f"files({fields})", pageSize=1).execute(num_retries=5)["files"]
        if same:
            f = same[0]
        else:
            media = MediaFileUpload(info.path, mimetype="application/zip", chunksize=32 * 1024 * 1024, resumable=True)
            req = self.svc.files().create(
                body={"name": name, "parents": [folder], "appProperties": {TAG: info.file_md5}},
                media_body=media, fields=fields)
            f = None
            while f is None:
                _, f = req.next_chunk(num_retries=8)
        self.verify(f["id"], info.file_md5, info.bytes)
        return f["id"], f.get("webViewLink") or f"https://drive.google.com/file/d/{f['id']}/view"

    def verify(self, file_id: str, md5: str, size: int) -> None:
        """Compare with the size and MD5 Google computed from the bytes it stored."""
        f = self.svc.files().get(fileId=file_id, fields="md5Checksum,size,trashed").execute(num_retries=5)
        if f.get("trashed") or f.get("md5Checksum") != md5 or int(f.get("size", -1)) != size:
            raise RuntimeError(f"Drive copy {file_id} does not match the local file")
