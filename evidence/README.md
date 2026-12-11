# Preuves d'exécution

## Captures faites en local (Docker, namespace `local-docker`)

Le pipeline a d'abord été exécuté sur un poste avec l'image Spark des services Onyxia
(`inseefrlab/onyxia-pyspark:py3.13.15-spark4.3.0`) et un stockage S3 local (RustFS).
Chaque capture montre la date/heure et le namespace `local-docker`.

| Fichier | Contenu |
|---|---|
| 01_local_terminal_ingest.png | étape 1, téléchargement USGS + dépôt dans S3 raw |
| 02_local_terminal_spark.png | étape 2, job Spark : contrôles qualité, top régions, Gutenberg-Richter |
| 03_local_terminal_verify.png | étape 3, vérification DuckDB : 10 PASS / 0 FAIL |
| 04_local_terminal_benchmark.png | étape 4, mesures pandas / DuckDB / Spark x1, x10, x100 |
| 05_local_terminal_s3_ls.png | contenu du bucket (raw + processed) listé par `src/s3_ls.py` |
| 06_local_s3_console_raw.png | console S3 : dossier raw (12 fichiers mensuels + manifest) |
| 06b_local_s3_console_raw_month01.png | console S3 : fichier brut de janvier |
| 07_local_s3_console_processed.png | console S3 : dossier processed |
| 07b_local_s3_console_region_stats.png | console S3 : dataset final region_stats (CSV) |
| 08_local_spark_history.png | Spark History Server : applications exécutées |
| 09_local_spark_jobs.png | Spark History Server : jobs du pipeline |
| 10_local_k8s_jobs.png | cluster Kubernetes local (kind), namespace `bigdata-local` : Jobs `usgs-pipeline` et `usgs-verify` (manifests de `k8s/`) terminés, logs |

## Captures Onyxia (11/12/2026, namespace `user-a-lateb-ece`, bucket `user-a-lateb-ece`)

| Fichier | Contenu |
|---|---|
| 11_onyxia_s3_raw.png | explorateur S3 Onyxia : `bigdata_project/raw/usgs_earthquakes_2024/` (12 mois + manifest) |
| 12_onyxia_s3_processed.png | explorateur S3 Onyxia : `bigdata_project/processed/` (9 dossiers de résultats) |
| 13_onyxia_ingest.png | terminal : ingestion USGS vers S3 (25 153 lignes, 4,81 Mo) |
| 14a_onyxia_spark_essai_executor_k8s.png | log Spark avec executors Kubernetes : top 10 des régions, début de Gutenberg-Richter |
| 14b_onyxia_spark_quota_executor.png | erreur `exceeded quota: onyxia-quota` (requests.memory 1Gi) sur un executor |
| 14c_onyxia_spark_controles_qualite_run_interrompu.png | contrôles qualité Spark ; run interrompu (pod VS Code tué, OOMKilled) |
| 14d_onyxia_spark_run_info_s3_et_lancement_job.png | `run_info` d'un run Spark complet lu dans S3 (`local[2]`) + lancement du Job |
| 15_onyxia_executors.png | `kubectl get pods` : pod executor Spark `Running` dans le namespace |
| 17_onyxia_verify.png | vérification DuckDB : 10 PASS / 0 FAIL |
| 18_onyxia_k8s_job_complete.png | Job `usgs-pipeline` : `Complete 1/1`, pod `Succeeded`, code de sortie 0 |
| 18a_onyxia_jobs_evicted_node_disk.png | 3 pods du Job `Evicted` (nœuds sans disque : ephemeral-storage) |
| 18b_onyxia_job_logs_spark_verify.png | logs du Job : ingestion, Spark, vérification 10 PASS, listing S3 |

Les captures 01 à 10 (local, namespace `local-docker` / `bigdata-local`) restent dans ce dossier : elles ont servi aux mesures
du rapport (benchmark x1/x10/x100, essai x100 en échec mémoire, test des Jobs sur un cluster kind).

Les logs horodatés de chaque étape sont aussi dans `logs/` (non versionné) ; une copie
de ceux du run local (et des 2 Jobs k8s locaux) est dans `evidence/logs_local/`.
