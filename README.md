Projet Big Data : séismes 2024 du catalogue USGS

Auteurs : LATEB Alan, MCHANGAMA Jean Charles, MOUSSOUNI Elias

Prérequis : un compte Onyxia (instance du cours, stockage S3 SeaweedFS) et un service vscode-pyspark (Python 3.14, Spark 4.3). Le pod du service a 2 Go de mémoire et le namespace un quota de 1 Gi de mémoire réservée : Spark dans ce pod avec l'éditeur peut finir en OOMKilled (voir étape 3). Accès internet vers earthquake.usgs.gov. Python : boto3, duckdb, pandas, pyarrow (installés par run_all.sh depuis src/requirements.txt). En local (optionnel) : Docker et docker compose.

Dataset : USGS ANSS Comprehensive Earthquake Catalog (ComCat), séismes de magnitude 2,5 et plus du 01/01/2024 au 31/12/2024. URL : https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&minmagnitude=2.5&starttime=2024-MM-01&endtime=... (12 requêtes mensuelles, l'API limite à 20 000 évènements par requête). Licence : domaine public (U.S. Government work), https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits. Téléchargé le 27/11/2026 (essais locaux) et le 11/12/2026 (exécution Onyxia). Taille : 4 807 824 octets (4,81 Mo), 25 153 lignes, 22 colonnes, 12 fichiers CSV. Les sha256 sont dans raw/usgs_earthquakes_2024/_manifest.json.

Problématique : en 2024, quelles régions concentrent l'énergie libérée par les séismes du catalogue USGS ? Le catalogue suit-il la loi de Gutenberg-Richter (valeur b proche de 1) une fois la magnitude de complétude estimée, et le mélange des échelles de magnitude change-t-il ce résultat ? Les résultats sont vérifiés contre l'API USGS et recalculés sans Spark.

Chemins S3 (bucket personnel Onyxia user-a-lateb-ece, endpoint s3.seaweedfs.adm.adaltas.cloud) :

Brut : s3://user-a-lateb-ece/bigdata_project/raw/usgs_earthquakes_2024/month=MM/earthquakes_2024_MM.csv et _manifest.json

Traité : s3://user-a-lateb-ece/bigdata_project/processed/ avec events_clean (Parquet, partition month), region_stats et region_stats_csv (dataset final 1), gr_summary et gr_bins (dataset final 2), monthly_counts, quality_report, verification, _runs (et benchmark si l'étape bench est lancée).

Reproduction (terminal du service Onyxia ; avec un autre compte le bucket est déduit du namespace user-idep, sinon export S3_BUCKET=nom_du_bucket) :

Étape 1, récupérer le code :

    git clone https://github.com/AlanECE/bigdata_project.git && cd bigdata_project

Étape 2, ingestion (Python seul, léger). Elle ne remplace jamais un fichier brut déjà déposé (zone raw immuable, avertissement si la source USGS a changé, INGEST_ARGS=--force pour remplacer) :

    bash src/run_all.sh ingest

Étape 3, Spark et vérification dans un Job Kubernetes (Spark a son propre pod, le pod VS Code n'est pas tué). Le script recrée le secret S3 depuis les variables du service (les jetons expirent), relance le Job jusqu'à 5 fois et affiche les logs. Si les nœuds sont pleins (Evicted, ephemeral-storage), réessayer plus tard :

    bash src/run_k8s_job.sh

Alternative dans le pod (driver 640 Mo, peut dépasser les 2 Go du pod) :

    export SPARK_MASTER=local[2] && bash src/run_all.sh spark

Étape 4, vérification indépendante (DuckDB, sans Spark). Résultat attendu : 10 PASS / 0 FAIL, rapport dans processed/verification/verification_report.json :

    bash src/run_all.sh verify ls

Reprise : chaque étape se relance seule (ingest, spark, verify, bench, ls, ou plusieurs comme bash src/run_all.sh spark verify). Spark et la vérification écrivent en overwrite. Logs horodatés dans logs/. Si les jetons S3 ont expiré, relancer le service.

Executors Spark en pods Kubernetes (mode par défaut du service) : kubectl get pods pendant l'étape spark. Le quota du namespace (onyxia-quota) impose limits.cpu et 1 Gi de mémoire réservée au total : un seul executor de 480 Mo tient, et Spark s'arrête s'il en faut un deuxième (voir le rapport).

En local : cd src/local, docker compose up -d, puis docker compose exec runner python src/local/create_bucket.py et docker compose exec runner bash src/run_all.sh. Console S3 : http://localhost:9001 (localadmin / localadmin123), Spark History : http://localhost:18080.
