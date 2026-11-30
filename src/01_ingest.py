"""Etape 1 - Ingestion : API USGS -> S3 (zone raw).

L'API FDSN de l'USGS limite une requete a 20 000 evenements, on telecharge donc
mois par mois (12 fichiers CSV). Chaque fichier est depose tel quel dans S3 :
  s3://<bucket>/<prefix>/raw/usgs_earthquakes_2024/month=MM/earthquakes_2024_MM.csv
Un manifest (url, taille, sha256, nb lignes, nb attendu par l'API count) est ecrit
a cote des donnees. Relancer le script est sans risque : un fichier deja present
avec le meme sha256 est saute (option --force pour tout re-ecrire).

Usage :
  python src/01_ingest.py                 # telecharge + upload
  python src/01_ingest.py --offline DIR   # upload des CSV deja telecharges dans DIR
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import time
import urllib.parse
import urllib.request

from common import (MIN_MAG, MONTHS, RAW_PREFIX, USGS_COUNT, USGS_QUERY, YEAR,
                    log, require_bucket, s3_client)


def month_bounds(m):
    start = f"{YEAR}-{m}-01"
    nm = int(m) + 1
    end = f"{YEAR + 1}-01-01" if nm == 13 else f"{YEAR}-{nm:02d}-01"
    return start, end


def http_get(url, retries=4):
    for i in range(retries):
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                return r.read()
        except Exception as e:  # reseau instable -> on retente
            log(f"  echec {e!r}, nouvel essai dans {2 ** i}s")
            time.sleep(2 ** i)
    raise RuntimeError(f"impossible de telecharger {url}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--offline", help="dossier contenant earthquakes_2024_MM.csv")
    ap.add_argument("--cache", default="data/raw", help="copie locale des fichiers")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    bucket = require_bucket()
    s3 = s3_client()
    os.makedirs(args.cache, exist_ok=True)
    manifest = {"source": "USGS ANSS ComCat - FDSN event web service",
                "license": "Public domain (U.S. Government work)",
                "query": {"minmagnitude": MIN_MAG, "year": YEAR, "format": "csv"},
                "files": []}
    total = 0
    t0 = time.time()
    for m in MONTHS:
        start, end = month_bounds(m)
        params = {"format": "csv", "minmagnitude": MIN_MAG, "starttime": start,
                  "endtime": end, "orderby": "time-asc"}
        url = USGS_QUERY + "?" + urllib.parse.urlencode(params)
        name = f"earthquakes_{YEAR}_{m}.csv"
        local = os.path.join(args.offline or args.cache, name)
        if args.offline:
            with open(local, "rb") as f:
                data = f.read()
            downloaded_at = dt.datetime.fromtimestamp(os.path.getmtime(local)).isoformat()
        else:
            log(f"GET {url}")
            data = http_get(url)
            downloaded_at = dt.datetime.now().astimezone().isoformat(timespec="seconds")
            with open(local, "wb") as f:
                f.write(data)
        # nombre d'evenements annonce par l'API (sert a la verification)
        cparams = {k: v for k, v in params.items() if k not in ("format", "orderby")}
        try:
            expected = int(http_get(USGS_COUNT + "?" + urllib.parse.urlencode(cparams)).decode())
        except Exception:
            expected = None
        sha = hashlib.sha256(data).hexdigest()
        nrows = data.count(b"\n") - 1  # moins l'entete
        key = f"{RAW_PREFIX}/month={m}/{name}"

        # zone raw immuable : on ne remplace pas un fichier deja depose (sauf --force)
        stored_sha, stored_bytes = None, None
        try:
            head = s3.head_object(Bucket=bucket, Key=key)
            stored_sha = head.get("Metadata", {}).get("sha256")
            stored_bytes = head["ContentLength"]
        except Exception:
            pass
        entry = {"month": m, "key": key, "url": url, "bytes": len(data), "rows": nrows,
                 "api_count": expected, "sha256": sha, "downloaded_at": downloaded_at}
        if stored_sha == sha and not args.force:
            log(f"  {key} deja present (meme sha256), on saute")
        elif stored_sha and not args.force:
            log(f"  ATTENTION {key} : la source a change depuis le depot (sha256 different, "
                f"{stored_bytes} -> {len(data)} octets). Brut conserve, --force pour remplacer")
            entry.update({"sha256": stored_sha, "bytes": stored_bytes, "source_changed": True,
                          "source_sha256_now": sha})
        else:
            s3.put_object(Bucket=bucket, Key=key, Body=data, ContentType="text/csv",
                          Metadata={"sha256": sha, "source-url": url[:1000]})
            log(f"  PUT s3://{bucket}/{key}  {len(data)} octets  {nrows} lignes  (API count={expected})")
        total += entry["bytes"]
        manifest["files"].append(entry)

    manifest["total_bytes"] = total
    manifest["total_rows"] = sum(f["rows"] for f in manifest["files"])
    body = json.dumps(manifest, indent=2).encode()
    s3.put_object(Bucket=bucket, Key=f"{RAW_PREFIX}/_manifest.json", Body=body,
                  ContentType="application/json")
    with open(os.path.join(args.cache, "_manifest.json"), "wb") as f:
        f.write(body)
    log(f"ingestion terminee : {manifest['total_rows']} lignes, {total} octets "
        f"({total / 1e6:.2f} Mo) en {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
