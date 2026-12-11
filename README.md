# Séismes 2024 : où se libère l'énergie, et la loi de Gutenberg-Richter tient-elle ?

**Auteurs** : LATEB Alan, MCHANGAMA Jean Charles

**Prérequis**
- Compte Onyxia (instance du cours, stockage S3 SeaweedFS) et un service `vscode-pyspark` (Python 3.14, Spark 4.3). Le pod du service a 2 Go de mémoire et le namespace un quota de 1 Gi de mémoire réservée : Spark + l'éditeur dans ce pod peut finir en `OOMKilled` (voir 3.).
- Accès internet sortant vers `earthquake.usgs.gov` (ingestion + vérification).
- Python : `boto3`, `duckdb`, `pandas`, `pyarrow` (installés par `run_all.sh` depuis `src/requirements.txt`).
- En local (optionel) : Docker + docker compose.

**Dataset**
- Nom : USGS ANSS Comprehensive Earthquake Catalog (ComCat), séismes de magnitude ≥ 2,5 du 01/01/2024 au 31/12/2024.
- URL : https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&minmagnitude=2.5&starttime=2024-MM-01&endtime=… (12 requêtes mensuelles, l'API limite à 20 000 évènements par requête).
- Licence : domaine public (U.S. Government work), https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits
- Téléchargé le 27/11/2026 (essais locaux) et le 11/12/2026 (exécution Onyxia). Taille : 4 807 824 octets (4,81 Mo), 25 153 lignes, 22 colonnes, 12 fichiers CSV. Les sha256 sont dans `raw/.../_manifest.json`.

**Problématique**
En 2024, quelles régions concentrent l'énergie libérée par les séismes du catalogue USGS ? Le catalogue suit-il la loi de Gutenberg-Richter (valeur b proche de 1) une fois la magnitude de complétude estimée, et le mélange des échelles de magnitude change-t-il ce résultat ? Les résultats sont vérifiés contre l'API USGS et recalculés sans Spark.

**Chemins S3** (bucket personnel Onyxia : `user-a-lateb-ece`, endpoint `s3.seaweedfs.adm.adaltas.cloud`)
- Brut : `s3://user-a-lateb-ece/bigdata_project/raw/usgs_earthquakes_2024/month=MM/earthquakes_2024_MM.csv` + `_manifest.json`
- Traité : `s3://user-a-lateb-ece/bigdata_project/processed/` → `events_clean/` (Parquet, partition month), `region_stats/` + `region_stats_csv/` (dataset final 1), `gr_summary/` + `gr_bins/` (dataset final 2), `monthly_counts/`, `quality_report/`, `verification/`, `_runs/` (+ `benchmark/` si l'étape bench est lancée)

**Reproduction** (terminal du service Onyxia ; avec un autre compte le bucket est déduit du namespace `user-<idep>`, sinon `export S3_BUCKET=nom_du_bucket`, sans les `< >`)
1. `git clone https://github.com/AlanECE/bigdata_project.git && cd bigdata_project`
2. Ingestion (Python seul, léger) : `bash src/run_all.sh ingest`. Ne remplace jamais un fichier brut déjà déposé (zone raw immuable, avertissement si la source USGS a changé, `INGEST_ARGS=--force` pour remplacer).
3. Spark + vérification, **dans un Job Kubernetes** (Spark a son propre pod, le pod VS Code n'est pas tué) : `bash src/run_k8s_job.sh` (ingest, spark, verify, ls). Il recrée le secret S3 depuis les variables du service (les jetons expirent), relance le Job jusqu'à 5 fois et affiche les logs. Si les nœuds sont pleins (`Evicted ... ephemeral-storage`), réessayer plus tard. Alternative dans le pod : `export SPARK_MASTER=local[2] && bash src/run_all.sh spark` (driver 640 Mo, peut dépasser les 2 Go du pod).
4. Vérification indépendante (DuckDB, sans Spark) : `bash src/run_all.sh verify ls`. Résultat attendu : `10 PASS / 0 FAIL`, rapport dans `processed/verification/verification_report.json`.
5. Reprise : chaque étape se relance seule (`ingest|spark|verify|bench|ls`, ou plusieurs : `bash src/run_all.sh spark verify`) ; Spark et la vérification écrivent en `overwrite`. Logs horodatés dans `logs/`. Jetons S3 expirés : relancer le service ou le script.
6. Executors Spark en pods Kubernetes (mode par défaut du service) : `kubectl get pods` pendant l'étape spark. Le quota du namespace (`onyxia-quota`) impose `limits.cpu` et 1 Gi de mémoire réservée au total : un seul executor de 480 Mo tient, et Spark s'arrête s'il en faut un 2e (voir rapport).
7. En local : `cd src/local && docker compose up -d`, `docker compose exec runner python src/local/create_bucket.py`, `docker compose exec runner bash src/run_all.sh`. Console S3 : http://localhost:9001 (localadmin / localadmin123), Spark History : http://localhost:18080.
