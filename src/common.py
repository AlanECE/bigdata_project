"""Parametres communs : chemins S3, connexion MinIO, logs.

Sur Onyxia les variables AWS_* sont injectees automatiquement dans le service
(AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, AWS_S3_ENDPOINT).
Il faut juste exporter S3_BUCKET (= votre identifiant Onyxia / idep).
En local (docker compose) les memes variables pointent vers un MinIO.
"""
import datetime as dt
import os
import socket

YEAR = 2024
MONTHS = [f"{m:02d}" for m in range(1, 13)]
MIN_MAG = 2.5
USGS_QUERY = "https://earthquake.usgs.gov/fdsnws/event/1/query"
USGS_COUNT = "https://earthquake.usgs.gov/fdsnws/event/1/count"

BUCKET = os.environ.get("S3_BUCKET", "")
PREFIX = os.environ.get("S3_PREFIX", "bigdata_project").strip("/")
RAW_PREFIX = f"{PREFIX}/raw/usgs_earthquakes_{YEAR}"
PROC_PREFIX = f"{PREFIX}/processed"


def require_bucket():
    if not BUCKET:
        raise SystemExit("S3_BUCKET non defini : export S3_BUCKET=<votre_idep_onyxia>")
    return BUCKET


def endpoint_raw():
    return os.environ.get("AWS_S3_ENDPOINT", "minio.lab.sspcloud.fr")


def endpoint_url():
    ep = endpoint_raw()
    return ep if ep.startswith("http") else "https://" + ep


def endpoint_host():
    return endpoint_url().split("://", 1)[1]


def use_ssl():
    return endpoint_url().startswith("https")


def s3_client():
    import boto3
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url(),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        aws_session_token=os.environ.get("AWS_SESSION_TOKEN") or None,
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )


def s3a(path):
    return f"s3a://{require_bucket()}/{path}"


def namespace():
    """Namespace kubernetes du pod (Onyxia : user-<idep>), sinon 'local'."""
    try:
        with open("/var/run/secrets/kubernetes.io/serviceaccount/namespace") as f:
            return f.read().strip()
    except OSError:
        return os.environ.get("KUBERNETES_NAMESPACE", "local-docker")


def log(msg):
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    print(f"[{now}] [{namespace()}@{socket.gethostname()}] {msg}", flush=True)
