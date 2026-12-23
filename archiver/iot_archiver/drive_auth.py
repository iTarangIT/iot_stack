"""Run once on a laptop: python -m iot_archiver.drive_auth client_secret.json

Opens Google sign-in; choose the account that owns the IOT_DB folder. Writes the three
DRIVE_* values to a file you paste into AWS Secrets Manager and then delete.
The consent screen must be published ("In production"): in "Testing", Google expires
the token after 7 days and the next monthly run would fail.
"""
from __future__ import annotations

import json
import os
import sys


def main() -> None:
    from google_auth_oauthlib.flow import InstalledAppFlow
    flow = InstalledAppFlow.from_client_secrets_file(sys.argv[1], ["https://www.googleapis.com/auth/drive"])
    creds = flow.run_local_server(port=0, access_type="offline", prompt="consent")
    out = os.path.abspath("drive-secret.json")
    fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump({"DRIVE_CLIENT_ID": creds.client_id, "DRIVE_CLIENT_SECRET": creds.client_secret,
                   "DRIVE_REFRESH_TOKEN": creds.refresh_token}, f)
    print(f"Saved to {out}. Store it in Secrets Manager, then delete the file.")


if __name__ == "__main__":
    main()
