"""Cree le bucket local (sur Onyxia le bucket perso existe deja)."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from common import require_bucket, s3_client, log

s3 = s3_client()
b = require_bucket()
if b not in [x["Name"] for x in s3.list_buckets()["Buckets"]]:
    s3.create_bucket(Bucket=b)
log(f"bucket {b} pret")
