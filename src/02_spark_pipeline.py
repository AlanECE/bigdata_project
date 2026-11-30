"""Etape 2 - Traitement Spark : raw (CSV) -> processed (Parquet).

Lit les 12 CSV mensuels deposes par 01_ingest.py, applique les regles de qualite,
enrichit (region, famille de magnitude, energie), puis ecrit :
  processed/events_clean/      evenements nettoyes, partitionnes par mois (Parquet)
  processed/region_stats/      dataset final 1 : activite et energie par region
  processed/gr_bins/           histogramme des magnitudes (pas de 0.1)
  processed/gr_summary/        dataset final 2 : Mc, valeur b, valeur a par sous-catalogue
  processed/monthly_counts/    comptes par mois (sert a la verification)
  processed/quality_report/    nb de lignes touchees par chaque regle qualite
  processed/_runs/             trace d'execution (duree, master, nb executors...)

Usage (Onyxia, executors lances en pods k8s via spark-defaults du service) :
  spark-submit src/02_spark_pipeline.py
Usage local :
  spark-submit --master local[*] src/02_spark_pipeline.py
"""
import argparse
import json
import math
import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import (PROC_PREFIX, RAW_PREFIX, endpoint_host, log, namespace,
                    s3a, use_ssl)

SCHEMA = T.StructType([
    T.StructField("time", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("depth", T.DoubleType()),
    T.StructField("mag", T.DoubleType()),
    T.StructField("magType", T.StringType()),
    T.StructField("nst", T.IntegerType()),
    T.StructField("gap", T.DoubleType()),
    T.StructField("dmin", T.DoubleType()),
    T.StructField("rms", T.DoubleType()),
    T.StructField("net", T.StringType()),
    T.StructField("id", T.StringType()),
    T.StructField("updated", T.StringType()),
    T.StructField("place", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("horizontalError", T.DoubleType()),
    T.StructField("depthError", T.DoubleType()),
    T.StructField("magError", T.DoubleType()),
    T.StructField("magNst", T.IntegerType()),
    T.StructField("status", T.StringType()),
    T.StructField("locationSource", T.StringType()),
    T.StructField("magSource", T.StringType()),
    T.StructField("_corrupt", T.StringType()),
])

TS_FMT = "yyyy-MM-dd'T'HH:mm:ss.SSSX"

# familles de magnitude (les echelles ne sont pas equivalentes)
MAG_FAMILY = {"mww": "Mw", "mwr": "Mw", "mw": "Mw", "mwb": "Mw", "mwc": "Mw",
              "mb": "mb", "mb_lg": "mb", "ml": "ML_Md", "md": "ML_Md", "mlr": "ML_Md",
              "mh": "ML_Md", "mlv": "ML_Md"}

# alias apres nettoyage du champ place (abreviations USGS)
REGION_ALIAS = {"CA": "California", "NV": "Nevada", "MX": "Mexico", "B.C.": "Mexico",
                "Fiji Islands": "Fiji", "South Island of New Zealand": "New Zealand",
                "North Island of New Zealand": "New Zealand", "WA": "Washington",
                "OR": "Oregon", "ID": "Idaho", "UT": "Utah", "MT": "Montana",
                "WY": "Wyoming", "AK": "Alaska", "HI": "Hawaii", "TX": "Texas",
                "OK": "Oklahoma", "NM": "New Mexico", "AZ": "Arizona"}

DIRS = "north|south|east|west|northeast|northwest|southeast|southwest"
ADJ = ("central|northern|southern|eastern|western|northeastern|northwestern|"
       "southeastern|southwestern")


def build_spark():
    b = (SparkSession.builder.appName("usgs-2024-pipeline")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
         # 25k lignes : 200 partitions par defaut = 200 petits fichiers par sortie,
         # mesure : ecriture events_clean 87 s avec 200, quelques s avec 8
         .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
         .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2"))
    # Onyxia configure deja s3a dans spark-defaults ; on le refait depuis l'env
    # pour que le meme script marche en local (MinIO en http).
    if os.environ.get("AWS_ACCESS_KEY_ID"):
        b = (b.config("spark.hadoop.fs.s3a.endpoint", endpoint_host())
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(use_ssl()).lower())
             .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
             .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", "")))
        if os.environ.get("AWS_SESSION_TOKEN"):
            b = (b.config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
                 .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                         "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"))
        else:
            b = b.config("spark.hadoop.fs.s3a.aws.credentials.provider",
                         "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    return b.getOrCreate()


def region_col(place):
    """Extrait une region lisible du champ texte 'place' de l'USGS."""
    r = F.regexp_replace(place, r"(?i)\s+earthquake$", "")       # evenements nommes
    r = F.when(r.contains(","), F.element_at(F.split(r, ","), -1)).otherwise(r)
    r = F.trim(r)
    r = F.regexp_replace(r, r"^\d{4} ", "")                     # "2024 Noto ..."
    r = F.regexp_replace(r, r"^\d+(\.\d+)? km [NSEW]{1,3} of ", "")
    r = F.regexp_replace(r, r"(?i)^(near|off) the (\w+ )?coast of ", "")
    r = F.regexp_replace(r, rf"(?i)^({DIRS}) of (the )?", "")
    r = F.regexp_replace(r, rf"(?i)^(({DIRS}) )?({ADJ}) ", "")
    r = F.regexp_replace(r, r"(?i)^the ", "")
    r = F.regexp_replace(r, r" region$", "")
    r = F.concat(F.upper(F.substring(r, 1, 1)), F.substring(r, 2, 500))
    alias = F.create_map(*[F.lit(x) for kv in REGION_ALIAS.items() for x in kv])
    return F.coalesce(alias[r], r)


def gutenberg_richter(ev):
    """Mc par maximum de courbure (+0.2), b par maximum de vraisemblance (Aki 1965),
    incertitude de Shi & Bolt (1982). Pas de magnitude dM = 0.1."""
    # sous-catalogues : tout, par reseau (NEIC mondial / reseaux regionaux), par echelle
    sub = (ev.withColumn("subcat", F.explode(F.array(
        F.lit("all"), F.when(F.col("net") == "us", "global_neic").otherwise("regional_networks"),
        F.concat(F.lit("family_"), F.col("mag_family"))))))
    bins = sub.groupBy("subcat", "mag_bin").count()
    w_cum = Window.partitionBy("subcat").orderBy(F.col("mag_bin").desc())
    bins = bins.withColumn("n_cum", F.sum("count").over(w_cum)).withColumnRenamed("count", "n")
    w_max = Window.partitionBy("subcat").orderBy(F.col("n").desc(), F.col("mag_bin"))
    mc = (bins.withColumn("rk", F.row_number().over(w_max)).filter("rk = 1")
          .select("subcat", F.round(F.col("mag_bin") + 0.2, 1).alias("mc")))
    stats = (sub.join(mc, "subcat").filter(F.col("mag_bin") >= F.col("mc") - 1e-6)
             .groupBy("subcat", "mc")
             .agg(F.count("*").alias("n_above_mc"), F.avg("mag_bin").alias("mean_mag"),
                  F.var_samp("mag_bin").alias("var_mag")))
    log10e = math.log10(math.e)
    stats = (stats.withColumn("b", F.lit(log10e) / (F.col("mean_mag") - (F.col("mc") - 0.05)))
             .withColumn("b_err", F.lit(2.3) * F.col("b") ** 2 * F.sqrt(F.col("var_mag") / F.col("n_above_mc")))
             .withColumn("a", F.log10("n_above_mc") + F.col("b") * F.col("mc")))
    totals = sub.groupBy("subcat").agg(F.count("*").alias("n_total"))
    return bins.orderBy("subcat", "mag_bin"), stats.join(totals, "subcat").orderBy("subcat")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=None, help="chemin raw (defaut s3a://bucket/raw...)")
    ap.add_argument("--output", default=None, help="chemin processed")
    ap.add_argument("--tag", default="x1")
    args = ap.parse_args()
    inp = args.input or s3a(RAW_PREFIX)
    out = args.output or s3a(PROC_PREFIX)

    t0 = time.time()
    spark = build_spark()
    sc = spark.sparkContext
    log(f"Spark {spark.version} master={sc.master} app={sc.applicationId}")
    log(f"lecture {inp}")
    timings = {}

    raw = (spark.read.schema(SCHEMA).option("header", True).option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt").option("multiLine", False)
           .csv(inp))
    if "month" not in raw.columns:  # entree sans partition month=MM (benchmark)
        raw = raw.withColumn("month", F.substring("time", 6, 2))
    raw = raw.withColumn("ts", F.try_to_timestamp(F.col("time"), F.lit(TS_FMT))).cache()
    n_raw = raw.count()
    timings["read_s"] = round(time.time() - t0, 2)
    log(f"lignes brutes : {n_raw}")

    # ---------------- controles qualite (comptes sur le brut) ----------------
    t1 = time.time()
    valid_lat = F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180)
    q = raw.agg(
        F.sum(F.col("_corrupt").isNotNull().cast("int")).alias("malformed_rows"),
        F.sum(F.col("ts").isNull().cast("int")).alias("unparsable_time"),
        (F.count("*") - F.countDistinct("id")).alias("duplicate_id"),
        F.sum((F.col("type") != "earthquake").cast("int")).alias("non_earthquake_type"),
        F.sum((F.col("status") == "automatic").cast("int")).alias("status_automatic"),
        F.sum((F.col("depth") < 0).cast("int")).alias("negative_depth"),
        F.sum((~valid_lat).cast("int")).alias("coord_out_of_range"),
        F.sum(F.col("mag").isNull().cast("int")).alias("mag_null"),
        F.sum((F.year("ts") != 2024).cast("int")).alias("time_outside_2024"),
        F.sum((F.substring("time", 6, 2) != F.col("month")).cast("int")).alias("month_mismatch"),
        F.sum(F.col("place").rlike(r"(?i)earthquake$").cast("int")).alias("place_named_event"),
        F.sum((~F.col("place").contains(",")).cast("int")).alias("place_without_country"),
        F.sum((F.round("mag", 1) != F.col("mag")).cast("int")).alias("mag_more_than_1_decimal"),
        F.sum((~F.col("magType").isin(list(MAG_FAMILY))).cast("int")).alias("magtype_unknown"),
        F.countDistinct("magType").alias("n_distinct_magtype"),
        *[F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}")
          for c in ["nst", "gap", "dmin", "rms", "horizontalError", "magError", "magNst"]],
    ).first().asDict()
    actions = {
        "malformed_rows": "ligne ecartee", "unparsable_time": "ligne ecartee",
        "duplicate_id": "doublon supprime (on garde la version 'updated' la plus recente)",
        "non_earthquake_type": "ecarte de l'analyse (explosions, carrieres, ice quake...)",
        "status_automatic": "garde, flag is_reviewed=false",
        "negative_depth": "garde (au-dessus du niveau de la mer), depth_km ramene a 0",
        "coord_out_of_range": "ligne ecartee", "mag_null": "ligne ecartee",
        "time_outside_2024": "ligne ecartee", "month_mismatch": "controle seulement",
        "place_named_event": "region extraite apres suppression du suffixe 'Earthquake'",
        "place_without_country": "region extraite par regles (zones oceaniques)",
        "mag_more_than_1_decimal": "arrondi au 0.1 pour l'analyse G-R (mag_bin)",
        "magtype_unknown": "famille 'other'",
        "n_distinct_magtype": "regroupe en familles Mw / mb / ML_Md",
    }
    quality = [(k, int(v or 0), actions.get(k, "garde a null (colonne non utilisee)"))
               for k, v in q.items()]
    for k, v, a in quality:
        log(f"  qualite {k:<26} {v:>6}  -> {a}")

    # ---------------- nettoyage + enrichissement ----------------
    w_dup = Window.partitionBy("id").orderBy(F.col("updated").desc())
    ev = (raw.filter(F.col("_corrupt").isNull() & F.col("ts").isNotNull()
                     & F.col("mag").isNotNull() & valid_lat & (F.year("ts") == 2024))
          .withColumn("rn", F.row_number().over(w_dup)).filter("rn = 1").drop("rn"))
    ev_all = ev
    ev = ev.filter(F.col("type") == "earthquake")
    fam = F.create_map(*[F.lit(x) for kv in MAG_FAMILY.items() for x in kv])
    ev = (ev.withColumn("region", region_col(F.col("place")))
          .withColumn("mag_family", F.coalesce(fam[F.col("magType")], F.lit("other")))
          .withColumn("mag_bin", F.round("mag", 1))
          .withColumn("depth_km", F.greatest(F.col("depth"), F.lit(0.0)))
          .withColumn("depth_class", F.when(F.col("depth_km") < 70, "shallow")
                      .when(F.col("depth_km") < 300, "intermediate").otherwise("deep"))
          .withColumn("energy_j", F.pow(F.lit(10.0), F.lit(1.5) * F.col("mag") + F.lit(4.8)))
          .withColumn("is_reviewed", F.col("status") == "reviewed")
          .withColumn("network_scope", F.when(F.col("net") == "us", "global_neic")
                      .otherwise("regional_networks"))
          .select("id", "ts", "month", "latitude", "longitude", "depth", "depth_km",
                  "depth_class", "mag", "mag_bin", "magType", "mag_family", "energy_j",
                  "net", "network_scope", "place", "region", "status", "is_reviewed")
          .cache())
    n_clean = ev.count()
    timings["clean_s"] = round(time.time() - t1, 2)
    log(f"evenements retenus (seismes) : {n_clean}")

    # ---------------- datasets finaux ----------------
    t2 = time.time()
    ev.repartition("month").write.mode("overwrite").partitionBy("month").parquet(f"{out}/events_clean")

    tot_e = ev.agg(F.sum("energy_j")).first()[0]
    region = (ev.groupBy("region")
              .agg(F.count("*").alias("n_events"),
                   F.sum((F.col("mag") >= 4.5).cast("int")).alias("n_m45_plus"),
                   F.sum((F.col("mag") >= 6).cast("int")).alias("n_m6_plus"),
                   F.max("mag").alias("mag_max"),
                   F.sum("energy_j").alias("energy_j"),
                   F.round(F.avg("depth_km"), 1).alias("depth_mean_km"),
                   F.round(100 * F.avg(F.col("is_reviewed").cast("int")), 1).alias("pct_reviewed"))
              .withColumn("energy_share_pct", F.round(100 * F.col("energy_j") / F.lit(tot_e), 3))
              .withColumn("rank_energy", F.row_number().over(Window.orderBy(F.col("energy_j").desc())))
              .orderBy("rank_energy"))
    region.write.mode("overwrite").parquet(f"{out}/region_stats")
    region.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out}/region_stats_csv")

    bins, gr = gutenberg_richter(ev)
    bins.write.mode("overwrite").parquet(f"{out}/gr_bins")
    gr.write.mode("overwrite").parquet(f"{out}/gr_summary")

    monthly = (raw.groupBy("month").agg(F.count("*").alias("n_raw"))
               .join(ev_all.groupBy("month").agg(
                   F.sum((F.col("type") == "earthquake").cast("int")).alias("n_earthquakes"),
                   F.sum(((F.col("type") == "earthquake") & (F.col("mag") >= 4.5)).cast("int")).alias("n_m45_plus")),
                   "month", "left").orderBy("month"))
    monthly.write.mode("overwrite").parquet(f"{out}/monthly_counts")
    spark.createDataFrame(quality, "rule string, n_rows long, action string") \
        .coalesce(1).write.mode("overwrite").parquet(f"{out}/quality_report")
    timings["write_s"] = round(time.time() - t2, 2)

    log("top 10 regions par energie liberee :")
    for r in region.limit(10).collect():
        log(f"  {r.rank_energy:>2}. {r.region:<22} n={r.n_events:>5} M4.5+={r.n_m45_plus:>4} "
            f"Mmax={r.mag_max} part_energie={r.energy_share_pct}%")
    log("Gutenberg-Richter :")
    for r in gr.collect():
        log(f"  {r.subcat:<18} n={r.n_total:>6} Mc={r.mc} n>=Mc={r.n_above_mc:>5} "
            f"b={r.b:.3f} +/- {r.b_err:.3f} a={r.a:.2f}")

    info = {"tag": args.tag, "app_id": sc.applicationId, "master": sc.master,
            "spark_version": spark.version, "namespace": namespace(),
            "default_parallelism": sc.defaultParallelism,
            "executors": sc._jsc.sc().getExecutorMemoryStatus().size() - 1,
            "n_raw": n_raw, "n_clean": n_clean, "input": inp, "output": out,
            "total_s": round(time.time() - t0, 2), **timings,
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S%z")}
    spark.createDataFrame([(json.dumps(info),)], "value string").coalesce(1) \
        .write.mode("append").text(f"{out}/_runs")
    log("run_info " + json.dumps(info))
    spark.stop()


if __name__ == "__main__":
    main()
