# Captures d'écran (preuves d'exécution)

Avant chaque capture, `bash src/whoami.sh` affiche le namespace Onyxia (`user-l-khlif-ece`),
le pod et la date/heure. Les heures du terminal sont en UTC (heure de Paris = UTC + 1).

| Fichier | Ce qu'elle prouve |
|---|---|
| `01_onyxia_services.jpg` | Le service VSCode-pyspark tourne dans le namespace `user-l-khlif-ece` |
| `02a_ingest_trace.jpg`, `02b_ingest_trace.jpg` | Trace de `01_ingest.sh` : téléchargement, contrôles (taille, 26 colonnes), envoi sur S3 |
| `03_s3_raw.jpg` | Contenu du bucket : données brutes dans `bigdata_project/raw/` |
| `04a_pipeline_trace.jpg`, `04b_…`, `04c_…` | Trace de `02_pipeline_duckdb.py` : contrôles qualité, top 10, tendance, journal d'exécution |
| `05_s3_processed.png` | Contenu du bucket : données traitées dans `bigdata_project/processed/gold/` |
| `06_verification.png` | Trace de `03_verify_pandas.py` : même régularité que le pipeline, « OK » |
| `07_verification_manuelle.jpg` | Même calcul refait à la main dans un tableur (0,669711) |
| `08_benchmark_trace.png` | Trace de `04_benchmark.py` : DuckDB / pandas / Spark, x1 et x100 |

Non réalisé : le Job Kubernetes (`k8s/job-pipeline.yaml`) n'a pas été lancé, le quota mémoire
du namespace (4 Go) étant déjà utilisé par le service VSCode.
