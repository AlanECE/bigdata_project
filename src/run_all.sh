#!/usr/bin/env bash
# Lance tout le pipeline. Usage (depuis la racine du depot) :
#   (optionnel) export S3_BUCKET=monidep   # sinon deduit du namespace Onyxia user-<idep>
#   bash src/run_all.sh [etape ...]   etapes : ingest spark verify bench bench_spark ls all
#   ex : bash src/run_all.sh spark verify
# Chaque etape est relancable seule (idempotente : ecriture en mode overwrite).
set -euo pipefail
cd "$(dirname "$0")/.."
NS=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace 2>/dev/null || echo "${KUBERNETES_NAMESPACE:-local-docker}")
export S3_PREFIX="${S3_PREFIX:-bigdata_project}"
pip install -q -r src/requirements.txt 2>&1 | tail -1 || true

# bucket perso : S3_BUCKET si fourni, sinon recherche (jeton S3, namespace...) avec
# un test d'ecriture, car le namespace user-xxx ne donne pas toujours le vrai nom
S3_BUCKET=$(python src/detect_bucket.py) || { echo "pas de bucket S3 utilisable, voir le message au-dessus"; exit 1; }
export S3_BUCKET
echo "bucket S3 : $S3_BUCKET / prefixe : $S3_PREFIX / namespace : $NS"
# executors k8s (mode Onyxia). Quota du namespace user (onyxia-quota) : limits.cpu
# obligatoire, requests.memory 1Gi au total dont 400Mi deja pris par le service vscode.
# Spark met request = limit = memory + overhead : 480m + 128m = 608Mi tient dans les 624Mi
# restants. Un seul executor, allocation dynamique coupee (sinon chaque pod refuse
# compte comme un echec et Spark s'arrete a 20). Ignore en local[*].
K8S_CONF="--conf spark.dynamicAllocation.enabled=false
 --conf spark.executor.instances=${SPARK_EXECUTORS:-1} --conf spark.executor.cores=1
 --conf spark.executor.memory=${SPARK_EXEC_MEM:-480m}
 --conf spark.executor.memoryOverhead=${SPARK_EXEC_OVERHEAD:-128m}
 --conf spark.kubernetes.executor.request.cores=${SPARK_EXEC_REQ_CORES:-250m}
 --conf spark.kubernetes.executor.limit.cores=${SPARK_EXEC_LIMIT_CORES:-1}"
# pod limite en memoire (service Onyxia ~2 Go, dont ~0,5 Go pour VS Code) :
# pas de x100 dans le benchmark et driver Spark reduit, sinon le pod vscode
# lui-meme se fait tuer (OOMKilled) et la page VS Code plante
MEM_LIMIT=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || cat /sys/fs/cgroup/memory/memory.limit_in_bytes 2>/dev/null || echo max)
if [[ $MEM_LIMIT =~ ^[0-9]+$ && $MEM_LIMIT -lt 6000000000 ]]; then
  BENCH_ARGS="${BENCH_ARGS:---factors 1 10}"
  SPARK_EXTRA_CONF="${SPARK_EXTRA_CONF:---driver-memory ${SPARK_DRIVER_MEM:-640m}}"
  export BENCH_DRIVER_MEM="${BENCH_DRIVER_MEM:-640m}"
  echo "memoire du pod limitee a $((MEM_LIMIT / 1048576)) Mo : benchmark x1 et x10, driver Spark ${SPARK_DRIVER_MEM:-640m}"
fi
STEPS=" ${*:-all} "
want() { for s in "$@"; do [[ $STEPS == *" $s "* ]] && return 0; done; return 1; }
mkdir -p logs
banner() { echo "=================== $1 | $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=$NS | user=$(whoami) | host=$(hostname) ==================="; }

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
  run 02_spark spark-submit ${SPARK_MASTER:+--master $SPARK_MASTER} $K8S_CONF \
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
  SPARK_SHUFFLE_PARTITIONS=200 run 04c_spark_p200 spark-submit ${SPARK_MASTER:+--master $SPARK_MASTER} $K8S_CONF \
      --conf spark.ui.showConsoleProgress=false ${SPARK_EXTRA_CONF:-} --py-files src/common.py \
      src/02_spark_pipeline.py --output "s3a://$S3_BUCKET/$S3_PREFIX/bench/out_p200" --tag p200
fi
if want ls all; then
  run 05_s3_ls python src/s3_ls.py
fi
