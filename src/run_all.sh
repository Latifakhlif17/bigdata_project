#!/usr/bin/env bash
# Lance tout le projet de bout en bout. Chaque étape peut aussi être relancée seule.
# Usage : export BUCKET=<ton_identifiant_onyxia> && bash src/run_all.sh
set -euo pipefail
cd "$(dirname "$0")/.."
source src/config.sh
mkdir -p logs data/gold
LOG="logs/run_$(date +%Y%m%d_%H%M%S).log"
exec > >(tee -a "$LOG") 2>&1   # tout est aussi enregistré dans logs/ (trace d'exécution)

bash src/whoami.sh

echo "### Étape 1 : ingestion -> S3"
if aws s3 ls "s3://${BUCKET}/${RAW_PREFIX}/${RAW_FILE}" >/dev/null 2>&1 && [ "${FORCE_DOWNLOAD:-0}" != "1" ]; then
  echo "Brut déjà présent sur S3 (FORCE_DOWNLOAD=1 pour re-télécharger) -> copie locale"
  mkdir -p data/raw && aws s3 cp "s3://${BUCKET}/${RAW_PREFIX}/${RAW_FILE}" "data/raw/${RAW_FILE}"
else
  bash src/01_ingest.sh
fi

echo "### Étape 2 : pipeline DuckDB (lit et écrit sur S3)"
python src/02_pipeline_duckdb.py --bucket "${BUCKET}"

echo "### Étape 3 : vérification indépendante (pandas)"
aws s3 cp --recursive "s3://${BUCKET}/${PROCESSED_PREFIX}/gold/" data/gold/
python src/03_verify_pandas.py "data/raw/${RAW_FILE}" data/gold/gold_liaisons.csv

echo "### Étape 4 : benchmark (DuckDB / pandas / Spark, x1 et x100)"
python src/04_benchmark.py "data/raw/${RAW_FILE}"
aws s3 cp data/benchmark/benchmark.csv "s3://${BUCKET}/${PROCESSED_PREFIX}/benchmark/benchmark.csv"

echo "### Étape 5 : figures"
python src/05_figures.py data/gold

echo "### Contenu final du bucket"
aws s3 ls --recursive --human-readable "s3://${BUCKET}/${PROJECT_PREFIX}/"
bash src/whoami.sh
echo "Trace complète : ${LOG}"
