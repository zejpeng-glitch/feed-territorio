"""Snapshot: allerta meteo-idro (Dipartimento Protezione Civile) per le zone che contengono Salerno.

Fonte: https://github.com/pcm-dpc/DPC-Bollettini-Criticita-Idrogeologica-Idraulica  (licenza CC BY 4.0)
Citazione: "Dipartimento della Protezione Civile Nazionale, CC BY 4.0"
Cosa fa: trova l'ultimo bollettino, legge le zone di allerta il cui elenco comuni contiene Salerno,
registra un elemento per zona e giorno (oggi/domani) e segna i cambiamenti rispetto al giro precedente.
Variabili d'ambiente richieste: SUPABASE_URL, SUPABASE_SERVICE_KEY
"""
import json
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta

import requests

from common import SB_URL, digest, now_iso, sb_get_all, sb_post  # noqa: F401

SOURCE_ID = "dpc_allerte"
REPO = "https://github.com/pcm-dpc/DPC-Bollettini-Criticita-Idrogeologica-Idraulica"
RAW = "https://raw.githubusercontent.com/pcm-dpc/DPC-Bollettini-Criticita-Idrogeologica-Idraulica/master/files/"
COMUNE = "salerno"
UA = {"User-Agent": "feed-territorio/0.1 (open data, CC BY 4.0)"}
RISKS = ["Rappresentata nella mappa", "Per rischio idraulico", "Per rischio temporali", "Per rischio idrogeologico"]


def latest_bulletin_name():
    """Nome (senza .json) dell'ultimo bollettino, letto dall'elenco dei file del repository."""
    with tempfile.TemporaryDirectory() as d:
        subprocess.run(["git", "clone", "--depth", "1", "--filter=blob:none", "--no-checkout", REPO, d],
                       check=True, capture_output=True, timeout=300)
        out = subprocess.run(["git", "-C", d, "ls-tree", "--name-only", "HEAD", "files/"],
                             check=True, capture_output=True, text=True, timeout=120).stdout
    names = [re.fullmatch(r"files/(\d{8}_\d{4})\.json", ln.strip()) for ln in out.splitlines()]
    names = sorted(m.group(1) for m in names if m)
    if not names:
        raise RuntimeError("Nessun bollettino trovato nel repository DPC")
    return names[-1]


def get_json(url):
    r = requests.get(url, headers=UA, timeout=60)
    r.raise_for_status()
    return r.json()


def zones_for(topo):
    objs = topo.get("objects") or {}
    for obj in objs.values():
        for g in obj.get("geometries", []):
            p = g.get("properties") or {}
            comuni = [c.strip().lower() for c in (p.get("Comuni") or [])]
            if COMUNE in comuni:
                yield p


def fetch_current():
    name = latest_bulletin_name()
    print("Ultimo bollettino:", name, flush=True)
    bulletin = get_json(f"{RAW}{name}.json")
    base = datetime.strptime(name[:8], "%Y%m%d")
    current = {}
    for label, delta in (("today", 0), ("tomorrow", 1)):
        part = bulletin.get(label)
        if not part or not part.get("topo_json"):
            continue
        day = (base + timedelta(days=delta)).strftime("%Y-%m-%d")
        for p in zones_for(get_json(part["topo_json"])):
            zona = p.get("Nome zona", "?")
            data = {"zona": zona, "giorno": day, "bollettino": bulletin.get("name") or name}
            for k in RISKS:
                if p.get(k):
                    data[k] = p[k]
            current[f"{zona}|{day}"] = data
    return current


def main():
    run = {"source_id": SOURCE_ID, "started_at": now_iso(), "ok": False}
    try:
        current = fetch_current()
        if not current:
            raise RuntimeError("Nessuna zona con Salerno trovata nel bollettino")
        old = {r["item_key"]: r for r in sb_get_all(
            "items", {"source_id": f"eq.{SOURCE_ID}", "select": "item_key,data,data_hash,active"})}
        ts = now_iso()
        changes, upserts = [], []
        n_new = n_upd = 0
        for key, data in current.items():
            # Il nome del bollettino cambia a ogni uscita: non conta come modifica del contenuto
            h = digest({k: v for k, v in data.items() if k != "bollettino"})
            prev = old.get(key)
            if prev is None:
                n_new += 1
                changes.append({"source_id": SOURCE_ID, "item_key": key, "change_type": "new",
                                "detected_at": ts, "before": None, "after": data})
            elif prev["data_hash"] != h:
                n_upd += 1
                changes.append({"source_id": SOURCE_ID, "item_key": key, "change_type": "updated",
                                "detected_at": ts, "before": prev["data"], "after": data})
            upserts.append({"source_id": SOURCE_ID, "item_key": key, "data": data,
                            "data_hash": h, "last_seen": ts, "active": True})
        # Elementi di giorni passati: restano nello storico, nessuna "rimozione"
        sb_post("items", upserts, upsert_on="source_id,item_key")
        sb_post("changes", changes)
        run.update(ok=True, rows_seen=len(current), n_new=n_new, n_updated=n_upd, n_removed=0)
        print(f"Zone: {len(current)}. Nuovi {n_new}, modificati {n_upd}", flush=True)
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
