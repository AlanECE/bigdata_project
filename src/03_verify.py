"""Etape 3 - Verification independante des resultats Spark.

On n'utilise PAS Spark ici : DuckDB relit directement les CSV bruts dans S3 et
on recalcule les resultats autrement (SQL + python pur), puis on compare avec
ce que Spark a ecrit dans processed/. On compare aussi a la source (API USGS).

  V1  nb lignes brutes par mois  == API count USGS (manifest d'ingestion)
  V2  nb seismes par mois (DuckDB) == processed/monthly_counts (Spark)
  V3  energie totale (DuckDB)      == somme de processed/region_stats (Spark)
  V4  valeur b recalculee en python == processed/gr_summary (Spark)
  V5  plus fort seisme 2024        == fiche evenement de l'API USGS
  V6  energie 'Japan' via LIKE '%Japan%' sur le brut == region 'Japan' Spark
"""
import json
import math
import os
import sys
import urllib.request
from decimal import ROUND_HALF_UP, Decimal

import duckdb

from common import (PROC_PREFIX, RAW_PREFIX, endpoint_host, log, namespace,
                    require_bucket, s3_client, use_ssl)

bucket = require_bucket()
RAW = f"s3://{bucket}/{RAW_PREFIX}"
PROC = f"s3://{bucket}/{PROC_PREFIX}"
results = []


def check(name, ok, detail):
    results.append({"check": name, "status": "PASS" if ok else "FAIL", "detail": detail})
    log(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def connect():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""CREATE SECRET s3sec (TYPE s3,
        KEY_ID '{os.environ.get("AWS_ACCESS_KEY_ID", "")}',
        SECRET '{os.environ.get("AWS_SECRET_ACCESS_KEY", "")}',
        SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
        ENDPOINT '{endpoint_host()}', URL_STYLE 'path',
        USE_SSL {str(use_ssl()).lower()}, REGION '{os.environ.get("AWS_DEFAULT_REGION", "us-east-1")}')""")
    return con


def bin01(m):
    return float(Decimal(repr(m)).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP))


def b_value(mags):
    """Mc par max de courbure +0.2 puis b d'Aki, en python pur."""
    bins = [bin01(m) for m in mags]
    hist = {}
    for b in bins:
        hist[b] = hist.get(b, 0) + 1
    top = max(hist.values())
    mc = round(min(k for k, v in hist.items() if v == top) + 0.2, 1)
    sel = [b for b in bins if b >= mc - 1e-6]
    mean = sum(sel) / len(sel)
    return mc, len(sel), math.log10(math.e) / (mean - (mc - 0.05))


def main():
    con = connect()
    log(f"DuckDB {duckdb.__version__} namespace={namespace()} lecture {RAW}")
    con.execute(f"""CREATE TABLE raw AS SELECT * FROM read_csv('{RAW}/month=*/*.csv',
        header=true, hive_partitioning=true, hive_types={{'month': 'VARCHAR'}})""")
    n_raw = con.execute("SELECT count(*) FROM raw").fetchone()[0]
    log(f"{n_raw} lignes brutes relues par DuckDB")

    # V1 -------------------------------------------------------------
    s3 = s3_client()
    man = json.loads(s3.get_object(Bucket=bucket, Key=f"{RAW_PREFIX}/_manifest.json")["Body"].read())
    per_month = dict(con.execute("SELECT month, count(*) FROM raw GROUP BY 1").fetchall())
    bad = [(f["month"], per_month.get(f["month"]), f["api_count"]) for f in man["files"]
           if per_month.get(f["month"]) != f["api_count"]]
    check("V1 lignes brutes = API count USGS", not bad,
          f"{n_raw} lignes, {sum(f['api_count'] or 0 for f in man['files'])} annoncees par l'API, ecarts={bad}")

    # V2 -------------------------------------------------------------
    duck = dict(con.execute("SELECT month, count(*) FROM raw WHERE type='earthquake' GROUP BY 1").fetchall())
    spark_m = dict(con.execute(f"SELECT month, n_earthquakes FROM read_parquet('{PROC}/monthly_counts/*.parquet')").fetchall())
    diff = {m: (duck.get(m), spark_m.get(m)) for m in duck if duck.get(m) != spark_m.get(m)}
    check("V2 seismes/mois DuckDB = Spark", not diff,
          f"total DuckDB={sum(duck.values())} Spark={sum(spark_m.values())} ecarts={diff}")

    # V3 -------------------------------------------------------------
    e_duck = con.execute("SELECT sum(pow(10, 1.5*mag + 4.8)) FROM raw WHERE type='earthquake'").fetchone()[0]
    e_spark = con.execute(f"SELECT sum(energy_j) FROM read_parquet('{PROC}/region_stats/*.parquet')").fetchone()[0]
    check("V3 energie totale DuckDB = Spark", math.isclose(e_duck, e_spark, rel_tol=1e-9),
          f"DuckDB={e_duck:.6e} J  Spark={e_spark:.6e} J")

    # V4 -------------------------------------------------------------
    rows = con.execute("SELECT mag, net, magType FROM raw WHERE type='earthquake'").fetchall()
    fam = {"mww": "Mw", "mwr": "Mw", "mw": "Mw", "mwb": "Mw", "mwc": "Mw", "mb": "mb", "mb_lg": "mb"}
    subs = {"all": [m for m, _, _ in rows],
            "global_neic": [m for m, n, _ in rows if n == "us"],
            "regional_networks": [m for m, n, _ in rows if n != "us"],
            "family_Mw": [m for m, _, t in rows if fam.get(t) == "Mw"],
            "family_mb": [m for m, _, t in rows if fam.get(t) == "mb"]}
    gr = {r[0]: r[1:] for r in con.execute(
        f"SELECT subcat, mc, n_above_mc, b FROM read_parquet('{PROC}/gr_summary/*.parquet')").fetchall()}
    for name, mags in subs.items():
        mc, n, b = b_value(mags)
        smc, sn, sb = gr[name]
        check(f"V4 valeur b ({name})", mc == round(smc, 1) and n == sn and abs(b - sb) < 1e-9,
              f"python Mc={mc} n={n} b={b:.4f} | Spark Mc={smc} n={sn} b={sb:.4f}")

    # V5 -------------------------------------------------------------
    eid, mag, place = con.execute(
        "SELECT id, mag, place FROM raw WHERE type='earthquake' ORDER BY mag DESC, time LIMIT 1").fetchone()
    try:
        url = f"https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&eventid={eid}"
        with urllib.request.urlopen(url, timeout=60) as r:
            p = json.loads(r.read())["properties"]
        check("V5 plus fort seisme = fiche USGS", abs(p["mag"] - mag) < 1e-9,
              f"{eid} M{mag} '{place}' | API: M{p['mag']} '{p.get('title')}'")
    except Exception as e:
        check("V5 plus fort seisme = fiche USGS", False, f"API injoignable : {e!r}")

    # V6 -------------------------------------------------------------
    e_jp_raw = con.execute("SELECT sum(pow(10, 1.5*mag + 4.8)), count(*) FROM raw "
                           "WHERE type='earthquake' AND place ILIKE '%japan%'").fetchone()
    e_jp_spark = con.execute(f"SELECT energy_j, n_events FROM read_parquet('{PROC}/region_stats/*.parquet') "
                             "WHERE region='Japan'").fetchone()
    check("V6 region Japan (LIKE brut) = Spark",
          math.isclose(e_jp_raw[0], e_jp_spark[0], rel_tol=1e-9) and e_jp_raw[1] == e_jp_spark[1],
          f"brut n={e_jp_raw[1]} E={e_jp_raw[0]:.4e} | Spark n={e_jp_spark[1]} E={e_jp_spark[0]:.4e} "
          f"({100 * e_jp_spark[0] / e_spark:.1f}% de l'energie mondiale)")

    body = json.dumps({"namespace": namespace(), "results": results}, indent=2, ensure_ascii=False)
    s3.put_object(Bucket=bucket, Key=f"{PROC_PREFIX}/verification/verification_report.json",
                  Body=body.encode(), ContentType="application/json")
    n_fail = sum(r["status"] == "FAIL" for r in results)
    log(f"verification terminee : {len(results) - n_fail} PASS / {n_fail} FAIL")
    sys.exit(1 if n_fail else 0)


if __name__ == "__main__":
    main()
