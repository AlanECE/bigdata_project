"""Liste le contenu du bucket (raw + processed) avec tailles. Sert de preuve."""
import sys

from common import PREFIX, log, namespace, require_bucket, s3_client, endpoint_url

bucket = require_bucket()
prefix = sys.argv[1] if len(sys.argv) > 1 else PREFIX
s3 = s3_client()
log(f"contenu de s3://{bucket}/{prefix}/ (endpoint {endpoint_url()}, namespace {namespace()})")
total, n = 0, 0
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    for o in page.get("Contents", []):
        print(f"{o['LastModified']:%Y-%m-%d %H:%M:%S}  {o['Size']:>12,}  s3://{bucket}/{o['Key']}")
        total += o["Size"]
        n += 1
log(f"{n} objets, {total / 1e6:.2f} Mo")
