#!/usr/bin/env bash
# Lance un Job Kubernetes du dossier k8s/ depuis un terminal Onyxia et suit ses logs.
# Le pipeline tourne alors dans son propre pod, pas dans le pod VS Code (2 Go,
# qui se fait tuer en OOMKilled si Spark tourne dedans en plus de l'editeur).
#   bash src/run_k8s_job.sh            # job pipeline : ingest spark verify ls
#   bash src/run_k8s_job.sh verify     # job de verification seul
set -euo pipefail
cd "$(dirname "$0")/.."
JOB="${1:-pipeline}"
NAME="usgs-$JOB"
CONTAINER="$JOB"
NS=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace 2>/dev/null || echo default)
pip install -q boto3 2>&1 | tail -1 || true
BUCKET="${S3_BUCKET:-$(python src/detect_bucket.py)}"
echo "== $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=$NS | bucket=$BUCKET | job=$NAME"

# secret S3 a partir des variables du service (les jetons Onyxia expirent : on le recree a chaque fois)
kubectl create secret generic s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
  --from-literal=AWS_S3_ENDPOINT="$AWS_S3_ENDPOINT" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  --from-literal=S3_BUCKET="$BUCKET" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl delete job "$NAME" --ignore-not-found --wait=true
kubectl apply -f "k8s/job-$JOB.yaml"

echo "attente du demarrage du pod (clone git + image, 1 a 3 min)..."
for i in $(seq 1 120); do
  phase=$(kubectl get pods -l job-name="$NAME" -o jsonpath='{.items[0].status.phase}' 2>/dev/null || true)
  [[ $phase == Running || $phase == Succeeded || $phase == Failed ]] && break
  sleep 5
done
kubectl get pods -l job-name="$NAME" -o wide

# logs filtres (sans les INFO de Spark) jusqu'a la fin du conteneur
kubectl logs -f "job/$NAME" -c "$CONTAINER" 2>&1 \
  | grep --line-buffered -E '^\[20|^=====|^bucket|^pas de|^memoire|buckets essayes|Aucun|Traceback|Error|Exception:|Killed|[Dd]enied' \
  | grep --line-buffered -v -E ' INFO | WARN ' | cut -c1-200 || true

# attendre la fin du Job (Complete, ou Failed apres les relances du backoffLimit)
until c=$(kubectl get job "$NAME" -o jsonpath='{.status.conditions[*].type}'); [[ $c == *Complete* || $c == *Failed* ]]; do sleep 5; done
# pour chaque pod en echec : la fin de son log, sans filtre, pour voir l'erreur
for p in $(kubectl get pods -l job-name="$NAME" -o jsonpath='{range .items[?(@.status.phase=="Failed")]}{.metadata.name}{" "}{end}'); do
  echo "---- pod en echec $p : fin du log ----"
  kubectl logs "$p" -c git-clone --tail=5 2>/dev/null | cut -c1-200 || true
  kubectl logs "$p" -c "$CONTAINER" --tail=25 2>/dev/null | grep -v '^\s*at ' | cut -c1-200 || true
done
echo
echo "== resume $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=$NS"
kubectl get jobs,pods -l app=usgs-bigdata -o wide
echo "-- noeud / raison / code de sortie de chaque pod du Job (Evicted = noeud Onyxia plein) :"
kubectl get pods -l job-name="$NAME" -o custom-columns=POD:.metadata.name,NODE:.spec.nodeName,PHASE:.status.phase,REASON:.status.reason,EXIT:.status.containerStatuses[0].state.terminated.exitCode,MSG:.status.message | cut -c1-200
