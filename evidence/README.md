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

## Captures à faire sur Onyxia (ID Onyxia + date visibles)

Numéroter à la suite (11_, 12_, ...). Sur chaque capture : l'identifiant Onyxia
(barre du haut de datalab.sspcloud.fr ou `namespace=user-<idep>` dans le terminal) et l'horloge.

1. `11_onyxia_s3_raw.png` : explorateur « Mes fichiers » sur `<idep>/bigdata_project/raw/usgs_earthquakes_2024/`
2. `12_onyxia_s3_processed.png` : même chose sur `processed/`
3. `13_onyxia_ingest.png` : terminal après `bash src/run_all.sh ingest`
4. `14_onyxia_spark.png` : terminal après `bash src/run_all.sh spark` (ligne `master=k8s://...`)
5. `15_onyxia_executors.png` : `kubectl get pods` pendant l'étape spark (pods executors)
6. `16_onyxia_spark_ui.png` : interface Spark (onglet Executors) via le lien du service
7. `17_onyxia_verify.png` : terminal après `bash src/run_all.sh verify` (10 PASS)
8. `18_onyxia_k8s_job.png` : `kubectl get jobs,pods -l app=usgs-bigdata` + `kubectl logs job/usgs-verify`

Les logs horodatés de chaque étape sont aussi dans `logs/` (non versionné) ; une copie
de ceux du run local (et des 2 Jobs k8s) est dans `evidence/logs_local/`.
