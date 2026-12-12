"""Snapshot notturno: gare e bandi MIT (banca dati SCP) filtrati su Salerno.

Fonte: https://dati.mit.gov.it/scp/v_od_bandi.csv  (licenza CC-BY-4.0)
Cosa fa: scarica il CSV in streaming, tiene solo le righe della provincia di Salerno,
confronta con lo stato salvato su Supabase e registra nuovi / modificati / rimossi.
Variabili d'ambiente richieste: SUPABASE_URL, SUPABASE_SERVICE_KEY
"""
import csv
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

SOURCE_ID = "mit_gare"
CSV_URL = "https://dati.mit.gov.it/scp/v_od_bandi.csv"
# Valori accettati nella colonna provincia (il formato esatto va verificato al primo giro)
PROVINCE_OK = {"sa", "salerno"}
# Colonne che identificano in modo stabile un lotto; si usa la prima presente
KEY_COLUMNS = ["id_lotto", "cig"]
# Colonne personali da non salvare mai (GDPR)
DROP_COLUMNS = {"rup"}
# Se in un giro sparisce piu' di questa quota di elementi, non segnare rimozioni (probabile guasto)
MAX_REMOVED_RATIO = 0.5

SB_URL = os.environ["SUPABASE_URL"].rstrip("/")
SB_KEY = os.environ["SUPABASE_SERVICE_KEY"]
HEADERS = {
    "apikey": SB_KEY,
    "Authorization": f"Bearer {SB_KEY}",
    "Content-Type": "application/json",
}


def now_iso():
    return datetime.now(timezone.utc).isoformat()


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
    if upsert_on:
        h["Prefer"] = "resolution=merge-duplicates,return=minimal"
    else:
        h["Prefer"] = "return=minimal"
    for i in range(0, len(rows), 500):
        r = requests.post(f"{SB_URL}/rest/v1/{table}", headers=h, params=params,
                          data=json.dumps(rows[i:i + 500]), timeout=120)
        if r.status_code >= 300:
            raise RuntimeError(f"{table}: {r.status_code} {r.text[:300]}")


def fetch_current():
    """Scarica il CSV in streaming e restituisce {item_key: data} per Salerno."""
    sess = requests.Session()
    retry = Retry(total=5, backoff_factor=30, status_forcelist=[500, 502, 503, 504], allowed_methods=["GET"])
    sess.mount("https://", HTTPAdapter(max_retries=retry))
    with sess.get(CSV_URL, stream=True, timeout=(30, 300),
                  headers={"User-Agent": "feed-territorio/0.1 (open data, CC-BY-4.0)"}) as r:
        r.raise_for_status()
        lines = (ln.decode("utf-8", errors="replace") for ln in r.iter_lines())
        first = next(lines)
        delim = ";" if first.count(";") > first.count(",") else ","
        header = next(csv.reader([first], delimiter=delim))
        print("Colonne:", header, flush=True)
        prov_col = next((c for c in header if c.startswith("provincia")), None)
        key_col = next((c for c in KEY_COLUMNS if c in header), None)
        if not prov_col or not key_col:
            raise RuntimeError(f"Colonne attese non trovate (provincia={prov_col}, chiave={key_col})")
        found, total = {}, 0
        for row in csv.DictReader(lines, fieldnames=header, delimiter=delim):
            total += 1
            if (row.get(prov_col) or "").strip().lower() not in PROVINCE_OK:
                continue
            key = (row.get(key_col) or "").strip()
            if not key:
                continue
            found[key] = {k: v for k, v in row.items() if k not in DROP_COLUMNS and v not in (None, "")}
        print(f"Righe lette: {total}, righe Salerno: {len(found)}", flush=True)
        return total, found


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def main():
    run = {"source_id": SOURCE_ID, "started_at": now_iso(), "ok": False}
    try:
        total, current = fetch_current()
        if total == 0 or not current:
            raise RuntimeError("Nessuna riga utile: il formato o il filtro provincia non corrispondono")

        old = {r["item_key"]: r for r in sb_get_all(
            "items", {"source_id": f"eq.{SOURCE_ID}", "select": "item_key,data,data_hash,active"})}
        first_run = len(old) == 0
        ts = now_iso()
        changes, upserts = [], []
        n_new = n_upd = n_rem = 0

        for key, data in current.items():
            h = digest(data)
            prev = old.get(key)
            if prev is None:
                n_new += 1
                changes.append({"source_id": SOURCE_ID, "item_key": key, "change_type": "new",
                                "detected_at": ts, "before": None, "after": data})
            elif prev["data_hash"] != h or not prev["active"]:
                n_upd += 1
                changes.append({"source_id": SOURCE_ID, "item_key": key, "change_type": "updated",
                                "detected_at": ts, "before": prev["data"], "after": data})
            upserts.append({"source_id": SOURCE_ID, "item_key": key, "data": data,
                            "data_hash": h, "last_seen": ts, "active": True})

        missing = [k for k, v in old.items() if k not in current and v["active"]]
        if missing and len(missing) <= MAX_REMOVED_RATIO * max(len(old), 1):
            for k in missing:
                n_rem += 1
                changes.append({"source_id": SOURCE_ID, "item_key": k, "change_type": "removed",
                                "detected_at": ts, "before": old[k]["data"], "after": None})
                upserts.append({"source_id": SOURCE_ID, "item_key": k, "data": old[k]["data"],
                                "data_hash": old[k]["data_hash"], "last_seen": ts, "active": False})
        elif missing:
            print(f"ATTENZIONE: {len(missing)} elementi spariti, troppi: rimozioni ignorate", flush=True)

        sb_post("items", upserts, upsert_on="source_id,item_key")
        sb_post("changes", changes)
        run.update(ok=True, rows_seen=len(current), n_new=n_new, n_updated=n_upd, n_removed=n_rem)
        print(f"Primo giro: {first_run}. Nuovi {n_new}, modificati {n_upd}, rimossi {n_rem}", flush=True)
    except Exception as e:  # noqa: BLE001
        run["error"] = str(e)[:500]
        print("ERRORE:", e, file=sys.stderr, flush=True)
    finally:
        try:
            sb_post("runs", [run])
        except Exception as e2:  # noqa: BLE001
            print("Impossibile scrivere il log:", e2, file=sys.stderr)
    if not run["ok"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
