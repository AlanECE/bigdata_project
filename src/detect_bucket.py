"""Trouve le bucket S3 perso sur Onyxia et verifie qu'on peut y ecrire.

Le namespace k8s (user-xxx) ne donne pas toujours le vrai nom du bucket : les
caracteres comme '_' ou '.' de l'identifiant y deviennent '-'. On essaie donc,
dans l'ordre : S3_BUCKET, le preferred_username du jeton S3 (JWT), les buckets
listables, puis des variantes du namespace. Le premier ou l'ecriture marche gagne.
Affiche le nom du bucket sur stdout (le reste sur stderr).
"""
import base64
import json
import os
import sys

from common import PREFIX, s3_client


def jwt_claims():
    parts = os.environ.get("AWS_SESSION_TOKEN", "").split(".")
    if len(parts) != 3:
        return {}
    p = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        return json.loads(base64.urlsafe_b64decode(p))
    except Exception:
        return {}


def namespace():
    try:
        with open("/var/run/secrets/kubernetes.io/serviceaccount/namespace") as f:
            return f.read().strip()
    except OSError:
        return os.environ.get("KUBERNETES_NAMESPACE", "")


def candidates(s3):
    out = []
    if os.environ.get("S3_BUCKET"):
        out.append(os.environ["S3_BUCKET"])
    claims = jwt_claims()
    for k in ("preferred_username", "username", "name"):
        if isinstance(claims.get(k), str):
            out.append(claims[k])
    try:
        out += [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    except Exception as e:
        print(f"  list_buckets refuse ({type(e).__name__})", file=sys.stderr)
    ns = namespace()
    if ns.startswith("user-"):
        idep = ns[5:]
        out += [idep, idep.replace("-", "_"), idep.replace("-", "."), ns]
    elif ns.startswith("projet-"):
        out.append(ns)
    seen, res = set(), []
    for c in out:
        if c and c not in seen:
            seen.add(c)
            res.append(c)
    return res


def can_write(s3, bucket):
    key = f"{PREFIX}/_write_test"
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=b"ok")
        s3.delete_object(Bucket=bucket, Key=key)
        return True
    except Exception as e:
        print(f"  {bucket} : ecriture refusee ({type(e).__name__})", file=sys.stderr)
        return False


def main():
    s3 = s3_client()
    cands = candidates(s3)
    print(f"  buckets essayes : {cands}", file=sys.stderr)
    for b in cands:
        if can_write(s3, b):
            print(b)
            return
    print("Aucun bucket inscriptible trouve. Regarde le nom de ton bucket dans "
          "'Mes fichiers' sur Onyxia puis : export S3_BUCKET=nom_du_bucket", file=sys.stderr)
    sys.exit(1)


if __name__ == "__main__":
    main()
