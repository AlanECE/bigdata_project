Preuves d'exécution

Captures Onyxia du 11/12/2026, namespace user-a-lateb-ece, bucket user-a-lateb-ece.

11_onyxia_s3_raw.png : explorateur S3 Onyxia, bigdata_project/raw/usgs_earthquakes_2024/ (12 mois et manifest).

12_onyxia_s3_processed.png : explorateur S3 Onyxia, bigdata_project/processed/ (9 dossiers de résultats).

13_onyxia_ingest.png : terminal, ingestion USGS vers S3 (25 153 lignes, 4,81 Mo).

14a_onyxia_spark_essai_executor_k8s.png : log Spark avec executors Kubernetes, top 10 des régions et début de Gutenberg-Richter.

14b_onyxia_spark_quota_executor.png : erreur exceeded quota onyxia-quota (requests.memory 1Gi) sur un executor.

14c_onyxia_spark_controles_qualite_run_interrompu.png : contrôles qualité Spark, run interrompu (pod VS Code tué, OOMKilled).

14d_onyxia_spark_run_info_s3_et_lancement_job.png : run_info d'un run Spark complet lu dans S3 (local[2]) et lancement du Job.

15_onyxia_executors.png : kubectl get pods, pod executor Spark en Running dans le namespace.

17_onyxia_verify.png : vérification DuckDB, 10 PASS / 0 FAIL.

18_onyxia_k8s_job_complete.png : Job usgs-pipeline, Complete 1/1, pod Succeeded, code de sortie 0.

18a_onyxia_jobs_evicted_node_disk.png : 3 pods du Job en Evicted (nœuds sans disque, ephemeral-storage).

18b_onyxia_job_logs_spark_verify.png : logs du Job, ingestion, Spark, vérification 10 PASS, listing S3.

Captures 01 à 10 : exécution locale du 30/11/2026 (namespace local-docker puis cluster kind, namespace bigdata-local). Elles ont servi aux mesures du rapport : benchmark x1, x10 et x100, essai x100 en échec mémoire, test des Jobs Kubernetes.

Les logs horodatés de chaque étape sont dans logs/ (non versionné). Une copie de ceux du run local et des 2 Jobs locaux est dans evidence/logs_local/.
