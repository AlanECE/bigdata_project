"""Etape 4 - Mesures pour justifier les choix (pandas vs DuckDB vs Spark, CSV vs Parquet).

Les donnees brutes sont recopiees depuis S3 sur le disque local puis multipliees
(x1, x10, x100 : lignes dupliquees avec un id suffixe) pour voir comment chaque
moteur se comporte quand le volume grossit. Meme requete pour les 3 moteurs :
  seismes uniquement, group by (mois, magType) -> count, sum(energie), max(mag)
Chaque mesure = mediane de N executions. Resultat ecrit dans processed/benchmark/.

Usage : python src/04_benchmark.py [--factors 1 10 100] [--repeat 3]
"""
import argparse
import glob
import json
import os
import shutil
import statistics
import time

import duckdb
import pandas as pd

from common import PROC_PREFIX, RAW_PREFIX, log, namespace, require_bucket, s3_client

WORK = os.environ.get("BENCH_DIR", "/tmp/bench")


def fetch_raw():
    s3 = s3_client()
    bucket = require_bucket()
    os.makedirs(f"{WORK}/raw", exist_ok=True)
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix=RAW_PREFIX)["Contents"]
            if o["Key"].endswith(".csv")]
    for k in keys:
        s3.download_file(bucket, k, f"{WORK}/raw/{os.path.basename(k)}")
    return sorted(glob.glob(f"{WORK}/raw/*.csv"))


def build_factor(files, k):
    """Concatene les CSV et duplique k fois (id suffixe pour rester unique)."""
    d = f"{WORK}/x{k}"
    if os.path.exists(f"{d}/data.csv"):
        return d
    os.makedirs(d, exist_ok=True)
    with open(f"{d}/data.csv", "w", encoding="utf-8", newline="") as out:
        header = None
        lines = []
        for f in files:
            with open(f, encoding="utf-8") as fh:
                h = fh.readline()
                header = header or h
                lines.extend(fh.readlines())
        out.write(header)
        idx = header.strip().split(",").index("id")
        for r in range(k):
            for ln in lines:
                if r == 0:
                    out.write(ln)
                else:  # id est avant le champ place (seul champ entre guillemets)
                    parts = ln.split(",", idx + 1)
                    parts[idx] = f"{parts[idx]}r{r}"
                    out.write(",".join(parts))
    # time garde en texte (comme dans Spark) pour eviter les conversions de fuseau
    duckdb.execute(f"COPY (SELECT * FROM read_csv('{d}/data.csv', header=true, types={{'time': 'VARCHAR'}})) "
                   f"TO '{d}/data.parquet' (FORMAT parquet, COMPRESSION zstd)")
    return d


def q_pandas(path):
    if path.endswith(".csv"):
        df = pd.read_csv(path, usecols=["time", "mag", "magType", "type"], dtype={"time": str})
    else:
        df = pd.read_parquet(path, columns=["time", "mag", "magType", "type"])
    df = df[df["type"] == "earthquake"]
    df = df.assign(month=df["time"].str[:7], e=10 ** (1.5 * df["mag"] + 4.8))
    return len(df.groupby(["month", "magType"]).agg(n=("mag", "size"), e=("e", "sum"), m=("mag", "max")))


def q_duckdb(path):
    src = (f"read_csv('{path}', header=true, types={{'time': 'VARCHAR'}})" if path.endswith(".csv")
           else f"read_parquet('{path}')")
    return len(duckdb.execute(f"""SELECT substr(time,1,7) m, magType, count(*),
        sum(pow(10,1.5*mag+4.8)), max(mag) FROM {src} WHERE type='earthquake' GROUP BY 1,2""").fetchall())


def q_spark(spark, path):
    from pyspark.sql import functions as F
    r = spark.read.option("header", True).csv(path) if path.endswith(".csv") \
        else spark.read.parquet(path)
    r = r.filter(F.col("type") == "earthquake").withColumn("mag", F.col("mag").cast("double"))
    return r.groupBy(F.substring(F.col("time").cast("string"), 1, 7), "magType").agg(
        F.count("*"), F.sum(F.pow(F.lit(10.0), 1.5 * F.col("mag") + 4.8)), F.max("mag")).count()


def timeit(fn, repeat):
    ts, out = [], None
    for _ in range(repeat):
        t = time.perf_counter()
        out = fn()
        ts.append(time.perf_counter() - t)
    return round(statistics.median(ts), 3), out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--factors", nargs="+", type=int, default=[1, 10, 100])
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--spark-master", default=os.environ.get("BENCH_SPARK_MASTER", "local[*]"))
    args = ap.parse_args()

    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("usgs-benchmark").master(args.spark_master)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.driver.memory", os.environ.get("BENCH_DRIVER_MEM", "1g")).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    log(f"benchmark namespace={namespace()} cpu={os.cpu_count()} spark master={spark.sparkContext.master}")

    files = fetch_raw()
    res = []
    for k in args.factors:
        d = build_factor(files, k)
        csv_mb = os.path.getsize(f"{d}/data.csv") / 1e6
        pq_mb = os.path.getsize(f"{d}/data.parquet") / 1e6
        log(f"x{k}: CSV {csv_mb:.1f} Mo  Parquet(zstd) {pq_mb:.1f} Mo")
        for fmt in ("csv", "parquet"):
            p = f"{d}/data.{fmt}"
            for eng, fn in (("pandas", lambda: q_pandas(p)), ("duckdb", lambda: q_duckdb(p)),
                            ("spark", lambda: q_spark(spark, p))):
                t, n = timeit(fn, args.repeat)
                res.append({"factor": k, "format": fmt, "engine": eng, "seconds": t,
                            "groups": n, "csv_mb": round(csv_mb, 2), "parquet_mb": round(pq_mb, 2)})
                log(f"  x{k:<4} {fmt:<8} {eng:<7} {t:>8.3f} s  ({n} groupes)")
    spark.stop()

    body = json.dumps({"namespace": namespace(), "cpu": os.cpu_count(),
                       "spark_master": args.spark_master, "results": res}, indent=2)
    s3_client().put_object(Bucket=require_bucket(), Key=f"{PROC_PREFIX}/benchmark/benchmark.json",
                           Body=body.encode(), ContentType="application/json")
    with open(f"{WORK}/benchmark.json", "w") as f:
        f.write(body)
    log("benchmark ecrit dans processed/benchmark/benchmark.json")
    if os.environ.get("BENCH_CLEAN", "0") == "1":
        shutil.rmtree(WORK, ignore_errors=True)


if __name__ == "__main__":
    main()
