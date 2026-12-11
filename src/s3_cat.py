"""Affiche le contenu des petits fichiers texte/json sous un prefixe S3 (lecture seule).

  python src/s3_cat.py bigdata_project/processed/_runs/
  python src/s3_cat.py bigdata_project/processed/verification/

Le bucket est S3_BUCKET s'il est defini, sinon un nom derive de l'identite
(namespace Onyxia) dans lequel la lecture marche. Rien n'est ecrit.
"""
import os
import sys

from common import log, namespace, s3_client
from detect_bucket import candidates

prefix = sys.argv[1] if len(sys.argv) > 1 else "bigdata_project/processed/_runs/"
s3 = s3_client()
bucket = None
for b in candidates(s3):
    try:
        s3.list_objects_v2(Bucket=b, Prefix=prefix, MaxKeys=1)
        bucket = b
        break
    except Exception:
        continue
if not bucket:
    sys.exit("aucun bucket lisible : export S3_BUCKET=nom_du_bucket")

log(f"s3://{bucket}/{prefix} (namespace {namespace()})")
n = 0
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    for o in page.get("Contents", []):
        if o["Size"] == 0 or o["Size"] > 20000 or o["Key"].endswith((".parquet", ".csv")):
            continue
        body = s3.get_object(Bucket=bucket, Key=o["Key"])["Body"].read().decode("utf-8", "replace")
        print(f"--- {o['Key']}  ({o['Size']} octets, {o['LastModified']:%Y-%m-%d %H:%M:%S} UTC)")
        print(body.strip())
        n += 1
log(f"{n} fichier(s)")
