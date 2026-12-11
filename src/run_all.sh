#!/usr/bin/env bash
# Lance tout le pipeline. Usage (depuis la racine du depot) :
#   (optionnel) export S3_BUCKET=monidep   # sinon deduit du namespace Onyxia user-<idep>
#   bash src/run_all.sh [etape ...]   etapes : ingest spark verify bench bench_spark ls all
#   ex : bash src/run_all.sh spark verify
# Chaque etape est relancable seule (idempotente : ecriture en mode overwrite).
set -euo pipefail
cd "$(dirname "$0")/.."
NS=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace 2>/dev/null || echo "${KUBERNETES_NAMESPACE:-local-docker}")
# sur Onyxia le bucket perso porte le nom de l'idep (namespace user-<idep>) :
# si S3_BUCKET n'est pas fourni on le deduit du namespace
if [[ -z "${S3_BUCKET:-}" && $NS == user-* ]]; then export S3_BUCKET="${NS#user-}"; fi
if [[ -z "${S3_BUCKET:-}" && $NS == projet-* ]]; then export S3_BUCKET="$NS"; fi
: "${S3_BUCKET:?export S3_BUCKET=votre_idep_onyxia (sans les < >)}"
export S3_PREFIX="${S3_PREFIX:-bigdata_project}"
echo "bucket S3 : $S3_BUCKET / prefixe : $S3_PREFIX / namespace : $NS"
STEPS=" ${*:-all} "
want() { for s in "$@"; do [[ $STEPS == *" $s "* ]] && return 0; done; return 1; }
mkdir -p logs
banner() { echo "=================== $1 | $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=$NS | user=$(whoami) | host=$(hostname) ==================="; }

pip install -q -r src/requirements.txt 2>&1 | tail -1 || true

run() {  # run <nom> <commande...> -> log horodate dans logs/
  local name=$1; shift
  banner "$name" | tee "logs/${name}.log"
  "$@" 2>&1 | tee -a "logs/${name}.log"
  banner "$name termine" | tee -a "logs/${name}.log"
}

if want ingest all; then
  run 01_ingest python src/01_ingest.py ${INGEST_ARGS:-}
fi
if want spark all; then
  # sur Onyxia spark-defaults fixe deja master=k8s (executors = pods du namespace)
  run 02_spark spark-submit ${SPARK_MASTER:+--master $SPARK_MASTER} \
      --conf spark.ui.showConsoleProgress=false ${SPARK_EXTRA_CONF:-} --py-files src/common.py src/02_spark_pipeline.py
fi
if want verify all; then
  run 03_verify python src/03_verify.py
fi
if want bench all; then
  run 04_benchmark python src/04_benchmark.py ${BENCH_ARGS:-}
fi
if want bench bench_spark all; then
  # pipeline complet sur x100 (fichier genere par le benchmark, spark local)
  BD="${BENCH_DIR:-/tmp/bench}"
  if [[ -f $BD/x100/data.csv ]]; then
    # avec 1g de driver (defaut) ce run plante en SparkOutOfMemoryError, d'ou 2g
    run 04b_spark_x100 spark-submit --master "local[*]" --driver-memory "${X100_DRIVER_MEM:-2g}" \
        --conf spark.ui.showConsoleProgress=false \
        ${SPARK_EXTRA_CONF:-} --py-files src/common.py src/02_spark_pipeline.py \
        --input "file://$BD/x100/data.csv" --output "file://$BD/out_x100" --tag x100
  fi
  # meme pipeline x1 avec les 200 partitions de shuffle par defaut (pour comparer)
  SPARK_SHUFFLE_PARTITIONS=200 run 04c_spark_p200 spark-submit ${SPARK_MASTER:+--master $SPARK_MASTER} \
      --conf spark.ui.showConsoleProgress=false ${SPARK_EXTRA_CONF:-} --py-files src/common.py \
      src/02_spark_pipeline.py --output "s3a://$S3_BUCKET/$S3_PREFIX/bench/out_p200" --tag p200
fi
if want ls all; then
  run 05_s3_ls python src/s3_ls.py
fi
