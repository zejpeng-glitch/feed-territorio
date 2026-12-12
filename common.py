"""Funzioni condivise dagli script di snapshot (accesso a Supabase)."""
import hashlib
import json
import os
from datetime import datetime, timezone

import requests

SB_URL = os.environ["SUPABASE_URL"].rstrip("/")
SB_KEY = os.environ["SUPABASE_SERVICE_KEY"]
HEADERS = {
    "apikey": SB_KEY,
    "Authorization": f"Bearer {SB_KEY}",
    "Content-Type": "application/json",
}


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def sb_get_all(table, params):
    rows, offset, page = [], 0, 1000
    while True:
        h = dict(HEADERS, Range=f"{offset}-{offset + page - 1}")
        r = requests.get(f"{SB_URL}/rest/v1/{table}", headers=h, params=params, timeout=60)
        r.raise_for_status()
        chunk = r.json()
        rows.extend(chunk)
        if len(chunk) < page:
            return rows
        offset += page


def sb_post(table, rows, upsert_on=None):
    if not rows:
        return
    params = {"on_conflict": upsert_on} if upsert_on else {}
    h = dict(HEADERS)
    h["Prefer"] = "resolution=merge-duplicates,return=minimal" if upsert_on else "return=minimal"
    for i in range(0, len(rows), 500):
        r = requests.post(f"{SB_URL}/rest/v1/{table}", headers=h, params=params,
                          data=json.dumps(rows[i:i + 500]), timeout=120)
        if r.status_code >= 300:
            raise RuntimeError(f"{table}: {r.status_code} {r.text[:300]}")
