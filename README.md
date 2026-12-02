# 🚄 Ponctualité des liaisons TGV — pipeline Big Data sur Onyxia

![Onyxia](https://img.shields.io/badge/Onyxia-S3%20%2B%20Kubernetes-orange) ![DuckDB](https://img.shields.io/badge/DuckDB-2.0-yellow) ![Python](https://img.shields.io/badge/Python-3-blue) ![Données](https://img.shields.io/badge/données-SNCF%20%C2%B7%20ODbL-green)

`data.gouv.fr` → **S3 `raw/` (bronze)** → DuckDB → **`silver/`** (nettoyé) → **`gold/`** (classement) → vérification pandas + tableur

## 👥 Auteurs
**KHLIF Latifa** — **HAMLILI Israa** · APP, groupe 02
<br>Comptes GitHub : Latifa = `Latifakhlif17` et `latifa-ECE` (compte de l'école, utilisé automatiquement par Onyxia) ; Israa = `IsraaHam007`.

## 🧰 Prérequis
- Compte Onyxia (instance de l'école) et service **vscode-pyspark** : Python, Spark, identifiants S3 injectés dans les variables `AWS_*`.
- `pip install -r requirements.txt` (duckdb, pandas, matplotlib, awscli) ; accès réseau à data.gouv.fr et GitHub.
- La clé S3 d'un service expire en un jour environ : lancer un service neuf à chaque séance.

## 📊 Jeu de données
| | |
|---|---|
| **Nom** | Régularité mensuelle TGV par liaisons (AQST) — SNCF Voyageurs |
| **URL** | [data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons](https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons) · [lien direct du CSV](https://www.data.gouv.fr/api/1/datasets/r/91fe399d-cafa-4e72-8ba3-56d8717fdad4) |
| **Licence** | ODbL (Open Database License) |
| **Téléchargement** | 26/11/2026 (date, taille et sha256 dans `raw/sncf_regularite_tgv/_metadata.json`) |
| **Taille** | 2 909 439 octets (2,9 Mo) · 12 907 enregistrements · 26 colonnes |

## ❓ Problématique
Quelles liaisons TGV sont les moins ponctuelles à l'arrivée depuis 2018 ?
La ponctualité se dégrade-t-elle d'une année sur l'autre ?
Quelle cause de retard domine sur les liaisons les plus touchées ?

> **Résultat :** Italie → Paris Gare de Lyon est la pire liaison (67,0 % de trains à l'heure) ; la régularité médiane baisse de 89,9 % (2021) à 81,8 % (2026) ; la gestion du trafic domine. Vérifié par 3 méthodes.

## 🪣 Chemins S3 (bucket `user-l-khlif-ece`)
| Données | Chemin |
|---|---|
| Brut (bronze) | `s3://user-l-khlif-ece/bigdata_project/raw/sncf_regularite_tgv/` |
| Traité | `s3://user-l-khlif-ece/bigdata_project/processed/` → `silver/` · `gold/` (dataset final `gold_liaisons`) · `quality/` · `benchmark/` · `figures/` · `_runs/` |

## ▶️ Reproduction
Dans le terminal d'un service vscode-pyspark neuf :
```bash
git clone https://github.com/Latifakhlif17/bigdata_project.git && cd bigdata_project
pip install -r requirements.txt
aws configure set default.s3.addressing_style path
export BUCKET=user-<identifiant_onyxia>    # ici : user-l-khlif-ece
bash src/run_all.sh                        # ingestion → pipeline → vérification → benchmark → figures
```
Étapes séparées (chacune relançable ; les sorties sont écrasées, donc idempotentes) :

| Étape | Commande |
|---|---|
| 1. Ingestion vers S3 | `bash src/01_ingest.sh` |
| 2. Pipeline bronze → silver → gold | `python src/02_pipeline_duckdb.py --bucket $BUCKET` |
| 3. Vérification indépendante | `aws s3 cp --recursive s3://$BUCKET/bigdata_project/processed/gold/ data/gold/` puis `python src/03_verify_pandas.py data/raw/regularite_mensuelle_tgv_liaisons.csv data/gold/gold_liaisons.csv` |
| 4. Benchmark | `python src/04_benchmark.py data/raw/regularite_mensuelle_tgv_liaisons.csv` |
| 5. Figures | `python src/05_figures.py data/gold` |

**🔁 Reprise après erreur :** relancer l'étape qui a échoué. `run_all.sh` réutilise le brut déjà présent sur S3 (`FORCE_DOWNLOAD=1` pour le re-télécharger). Erreur `InvalidAccessKeyId` : clé expirée, lancer un nouveau service et reprendre au `git clone`. Spark ×100 dépasse le quota de 4 Go et n'est lancé qu'avec `BENCH_SPARK_X100=1`. Le Job `k8s/job-pipeline.yaml` est fourni mais n'a pas été exécuté (quota mémoire). 📸 Preuves d'exécution : dossier [`evidence/`](evidence/).
