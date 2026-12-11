# Séismes 2024 : où se libère l'énergie, et la loi de Gutenberg-Richter tient-elle ?

**Auteurs** : LATEB Alan, MCHANGAMA Jean Charles

**Prérequis**
- Compte Onyxia (SSP Cloud) et un service `vscode-pyspark` ou `jupyter-pyspark` (image `inseefrlab/onyxia-*-pyspark`, Python 3.13, Spark 4.3). Pour les Jobs du dossier `k8s/`, activer le rôle Kubernetes `admin` du service.
- Accès internet sortant vers `earthquake.usgs.gov` (ingestion + vérification).
- Python : `boto3`, `duckdb`, `pandas`, `pyarrow` (installés par `run_all.sh` depuis `src/requirements.txt`).
- En local (optionel) : Docker + docker compose.

**Dataset**
- Nom : USGS ANSS Comprehensive Earthquake Catalog (ComCat), séismes de magnitude ≥ 2,5 du 01/01/2024 au 31/12/2024.
- URL : https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&minmagnitude=2.5&starttime=2024-MM-01&endtime=… (12 requêtes mensuelles, l'API limite à 20 000 évènements par requête).
- Licence : domaine public (U.S. Government work), https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits
- Téléchargé le 27/11/2026. Taille : 4 807 824 octets (4,81 Mo), 25 153 lignes, 22 colonnes, 12 fichiers CSV. Les sha256 sont dans `raw/.../_manifest.json`.

**Problématique**
En 2024, quelles régions concentrent l'énergie libérée par les séismes du catalogue USGS ? Le catalogue suit-il la loi de Gutenberg-Richter (valeur b proche de 1) une fois la magnitude de complétude estimée, et le mélange des échelles de magnitude change-t-il ce résultat ? Les résultats sont vérifiés contre l'API USGS et recalculés sans Spark.

**Chemins S3** (`<idep>` = identifiant Onyxia, bucket personnel)
- Brut : `s3://<idep>/bigdata_project/raw/usgs_earthquakes_2024/month=MM/earthquakes_2024_MM.csv` + `_manifest.json`
- Traité : `s3://<idep>/bigdata_project/processed/` → `events_clean/` (Parquet, partition month), `region_stats/` + `region_stats_csv/` (dataset final 1), `gr_summary/` + `gr_bins/` (dataset final 2), `monthly_counts/`, `quality_report/`, `verification/`, `benchmark/`, `_runs/`

**Reproduction**
1. Sur Onyxia, lancer un service `vscode-pyspark`, ouvrir un terminal :
   ```bash
   git clone https://github.com/AlanECE/bigdata_project.git && cd bigdata_project
   bash src/run_all.sh              # ingest -> spark -> verify -> bench -> ls
   ```
   Le bucket est déduit du namespace (`user-<idep>` → bucket `<idep>`), la première ligne affichée le donne. Sinon le fixer avant : `export S3_BUCKET=monidep` (sans les `< >`, sinon bash plante sur `syntax error near unexpected token`).
2. Étapes seules (reprise après erreur) : `bash src/run_all.sh ingest|spark|verify|bench|ls`, ou plusieurs : `bash src/run_all.sh spark verify`. L'ingestion ne remplace jamais un fichier brut déja déposé (zone raw immuable, avertissement si la source USGS a changé, `INGEST_ARGS=--force` pour remplacer) ; Spark et la vérification écrivent en `overwrite`, on peut les relancer autant de fois que besoin. Logs horodatés dans `logs/`.
3. Spark utilise le `spark-defaults` du service : master Kubernetes, executors lancés en pods. Pendant l'étape spark : `kubectl get pods -l spark-role=executor`. Pour forcer le mode local : `export SPARK_MASTER=local[*]`.
4. Jobs Kubernetes : `bash src/run_k8s_job.sh` (pipeline : ingest, spark, verify, ls) puis `bash src/run_k8s_job.sh verify`. Le script recrée le secret S3 depuis les variables du service (les jetons Onyxia expirent), relance le Job et suit ses logs. **Conseillé sur Onyxia** : le service vscode n'a que 2 Go, Spark dedans + l'éditeur finit en `OOMKilled` ; dans un Job, Spark a son propre pod. Lancer les Jobs un par un (quota du namespace : 1 Gi de mémoire réservée en tout).
5. Résultat attendu de la vérification : `10 PASS / 0 FAIL`, rapport dans `processed/verification/verification_report.json`.
6. En local : `cd src/local && docker compose up -d`, `docker compose exec runner python src/local/create_bucket.py`, `docker compose exec runner bash src/run_all.sh`. Console S3 : http://localhost:9001 (localadmin / localadmin123), Spark History : http://localhost:18080.
