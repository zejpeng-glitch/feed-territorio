"""Snapshot: qualita' dell'aria ARPAC (stazioni di Salerno citta'), riepilogo giornaliero.

Fonte: https://dati.arpacampania.it  (dataset "dati-grezzi-orari-qualita-aria", licenza CC BY 4.0)
Citazione: "ARPA Campania, CC BY 4.0". Dati grezzi in tempo quasi reale, non validati.
Un elemento per stazione, inquinante e giorno: massimo, media e numero di ore. Si aggiorna ad ogni giro.
Variabili d'ambiente richieste: SUPABASE_URL, SUPABASE_SERVICE_KEY
"""
import re
import sys
from datetime import datetime, timedelta
from urllib.parse import urlencode

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from common import digest, now_iso, sb_get_all, sb_post

SOURCE_ID = "arpac_aria"
BASE = "https://dati.arpacampania.it"
DATASET = "dati-grezzi-orari-qualita-aria"
# Codici europei delle stazioni nel comune di Salerno (metadati stazioni RQA)
STATIONS = {"IT2269A": "Salerno Parco Mercatello", "IT1504A": "Salerno Via Vernieri",
            "IT1041A": "Salerno Scuola Conti"}
DAYS_BACK = 3  # giorni recenti da riepilogare (copre ritardi di pubblicazione)
UA = {"User-Agent": "feed-territorio/0.1 (open data, CC BY 4.0)"}

sess = requests.Session()
sess.mount("https://", HTTPAdapter(max_retries=Retry(total=3, backoff_factor=5,
                                                      status_forcelist=[500, 502, 503, 504])))


def api(action, **params):
    print("GET", action, params.get("resource_id", ""), params.get("offset", ""), flush=True)
    r = sess.get(f"{BASE}/api/3/action/{action}?{urlencode(params)}", headers=UA, timeout=(15, 60))
    r.raise_for_status()
    j = r.json()
    if not j.get("success"):
        raise RuntimeError(f"{action}: {j.get('error')}")
    return j["result"]


def month_resources():
    """Risorse (mese) piu' recenti: mese corrente e, nei primi giorni, anche il precedente."""
    pkg = api("package_show", id=DATASET)
    if pkg.get("license_id") != "cc-by":
        raise RuntimeError(f"Licenza cambiata: {pkg.get('license_id')}")
    res = []
    for r in pkg["resources"]:
        m = re.search(r"(\d{2})-(\d{4})\s*$", r.get("name", ""))
        if m and r.get("datastore_active"):
            res.append(((int(m.group(2)), int(m.group(1))), r["id"]))
    res.sort()
    return [rid for _, rid in res[-2:]]


def records(resource_id, station):
    offset, page = 0, 5000
    while True:
        res = api("datastore_search", resource_id=resource_id, limit=page, offset=offset,
                  filters='{"Stazione": "%s"}' % station)
        recs = res["records"]
        yield from recs
        if len(recs) < page:
            return
        offset += page


def fetch_current():
    since = (datetime.now() - timedelta(days=DAYS_BACK)).strftime("%Y-%m-%d")
    agg = {}
    for rid in month_resources():
        for st, name in STATIONS.items():
            for rec in records(rid, st):
                m = re.match(r"(\d{2})-(\d{2})-(\d{4})", rec.get("Data_ora") or "")
                try:
                    val = float(rec["Valore"])
                except (TypeError, ValueError, KeyError):
                    continue
                if not m:
                    continue
                day = f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
                if day < since:
                    continue
                key = f"{st}|{rec['Inquinante']}|{day}"
                a = agg.setdefault(key, {"stazione": name, "codice": st, "inquinante": rec["Inquinante"],
                                         "giorno": day, "um": rec.get("Um"), "vals": []})
                a["vals"].append(val)
    out = {}
    for key, a in agg.items():
        v = a.pop("vals")
        a.update(max=round(max(v), 2), media=round(sum(v) / len(v), 2), ore=len(v))
        out[key] = a
    return out


def main():
    run = {"source_id": SOURCE_ID, "started_at": now_iso(), "ok": False}
    try:
        current = fetch_current()
        if not current:
            raise RuntimeError("Nessun dato recente per le stazioni di Salerno")
        old = {r["item_key"]: r for r in sb_get_all(
            "items", {"source_id": f"eq.{SOURCE_ID}", "select": "item_key,data,data_hash"})}
        ts = now_iso()
        changes, upserts = [], []
        n_new = n_upd = 0
        for key, data in current.items():
            h = digest(data)
            prev = old.get(key)
            if prev is None:
                n_new += 1
                changes.append({"source_id": SOURCE_ID, "item_key": key, "change_type": "new",
                                "detected_at": ts, "before": None, "after": data})
            elif prev["data_hash"] != h:
                n_upd += 1
                changes.append({"source_id": SOURCE_ID, "item_key": key, "change_type": "updated",
                                "detected_at": ts, "before": prev["data"], "after": data})
            else:
                continue  # invariato: non serve riscriverlo
            upserts.append({"source_id": SOURCE_ID, "item_key": key, "data": data,
                            "data_hash": h, "last_seen": ts, "active": True})
        sb_post("items", upserts, upsert_on="source_id,item_key")
        sb_post("changes", changes)
        run.update(ok=True, rows_seen=len(current), n_new=n_new, n_updated=n_upd, n_removed=0)
        print(f"Elementi: {len(current)}. Nuovi {n_new}, modificati {n_upd}", flush=True)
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
