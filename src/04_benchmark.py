"""Étape 4 — Mesures pour justifier le choix technique (DuckDB vs pandas vs Spark)
et répondre à la question « et si les données étaient 100 fois plus grosses ? ».

On exécute le même calcul (classement des liaisons) avec 3 moteurs, sur :
  - x1   : le fichier réel (~2,6 Mo)
  - x100 : le fichier répliqué 100 fois (100 fois plus de lignes, ~290 Mo)

Usage :
    python src/04_benchmark.py data/raw/regularite_mensuelle_tgv_liaisons.csv
Résultat : data/benchmark/benchmark.csv (à copier sur S3 et à citer dans le rapport)
"""
import csv
import os
import statistics
import sys
import time
from pathlib import Path

import pandas as pd

from schema import COLUMNS, MIN_CIRCULATIONS

RUNS = 3
OUT = Path("data/benchmark")


def make_x100(raw, dest):
    """Écrit un fichier 100 fois plus gros : l'en-tête puis 100 copies des lignes.
    Écriture en flux (pas de gros tableau en mémoire) pour rester sous le quota RAM."""
    with open(raw, encoding="utf-8-sig") as f:
        header = f.readline()
        body = f.read()
    if not body.endswith("\n"):
        body += "\n"
    with open(dest, "w", encoding="utf-8") as out:
        out.write(header)
        for _ in range(100):
            out.write(body)
    return dest


def run_duckdb(path):
    import duckdb
    con = duckdb.connect()
    names = ", ".join(f"'{c}'" for c in COLUMNS)
    return con.execute(f"""
        WITH s AS (
          SELECT gare_depart_raw || ' -> ' || gare_arrivee_raw AS liaison,
                 TRY_CAST(nb_prevus AS DOUBLE) - coalesce(TRY_CAST(nb_annules AS DOUBLE), 0) AS circ,
                 TRY_CAST(nb_retard_arrivee AS DOUBLE) AS ret
          FROM read_csv('{path}', delim=';', header=true, all_varchar=true, names=[{names}]))
        SELECT liaison, 1 - sum(ret)/sum(circ) AS regularite FROM s
        WHERE circ > 0 AND ret IS NOT NULL GROUP BY liaison
        HAVING sum(circ) >= {MIN_CIRCULATIONS} ORDER BY regularite LIMIT 10""").fetchall()


def run_pandas(path):
    # On ne lit que les 5 colonnes utiles (économie de mémoire)
    df = pd.read_csv(path, sep=";", dtype=str, keep_default_na=False, encoding="utf-8-sig",
                     header=0, usecols=[2, 3, 5, 6, 12],
                     names=["dep", "arr", "prev", "ann", "ret"])
    df["liaison"] = df["dep"] + " -> " + df["arr"]
    df["circ"] = pd.to_numeric(df["prev"], errors="coerce") - \
        pd.to_numeric(df["ann"], errors="coerce").fillna(0)
    df["ret"] = pd.to_numeric(df["ret"], errors="coerce")
    df = df[(df["circ"] > 0) & df["ret"].notna()]
    g = df.groupby("liaison")[["circ", "ret"]].sum()
    g = g[g["circ"] >= MIN_CIRCULATIONS]
    return (1 - g["ret"] / g["circ"]).nsmallest(10)


_spark = None


def run_spark(path):
    from pyspark.sql import functions as F
    df = _spark.read.csv(path, sep=";", header=True, multiLine=True, quote='"', escape='"').toDF(*COLUMNS)
    s = (df.withColumn("liaison", F.concat_ws(" -> ", "gare_depart_raw", "gare_arrivee_raw"))
           .withColumn("circ", F.col("nb_prevus").cast("double")
                       - F.coalesce(F.col("nb_annules").cast("double"), F.lit(0.0)))
           .withColumn("ret", F.col("nb_retard_arrivee").cast("double"))
           .where((F.col("circ") > 0) & F.col("ret").isNotNull()))
    g = (s.groupBy("liaison").agg(F.sum("circ").alias("c"), F.sum("ret").alias("r"))
          .where(F.col("c") >= MIN_CIRCULATIONS)
          .withColumn("regularite", 1 - F.col("r") / F.col("c")).orderBy("regularite").limit(10))
    return g.collect()


def timeit(fn, path):
    times = []
    for _ in range(RUNS):
        t0 = time.perf_counter()
        fn(path)
        times.append(time.perf_counter() - t0)
    return statistics.median(times)


def main(raw):
    global _spark
    OUT.mkdir(parents=True, exist_ok=True)
    x100 = make_x100(raw, OUT / "x100.csv")
    sizes = {"x1": raw, "x100": str(x100)}
    engines = {"duckdb": run_duckdb, "pandas": run_pandas}
    try:
        from pyspark.sql import SparkSession
        t0 = time.perf_counter()
        # Spark en mode local (tous les cœurs du pod) : pas d'exécuteurs Kubernetes,
        # car le quota de ressources du namespace est déjà presque plein.
        _spark = (SparkSession.builder.master(os.environ.get("BENCH_SPARK_MASTER", "local[*]"))
                  .appName("bench_tgv").config("spark.ui.showConsoleProgress", "false")
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
        print(f"Démarrage de la session Spark : {time.perf_counter() - t0:.1f} s (non compté)")
        print(f"Interface Spark (capture 09) : {_spark.sparkContext.uiWebUrl}")
        engines["spark"] = run_spark
    except Exception as e:  # pyspark absent ou Java indisponible
        print(f"Spark ignoré : {type(e).__name__}: {str(e)[:150]}")

    rows = []
    for label, path in sizes.items():
        mb = os.path.getsize(path) / 1e6
        for name, fn in engines.items():
            if name == "spark" and label == "x100" and os.environ.get("BENCH_SPARK_X100") != "1":
                print(f"spark   x100  : non mesuré (dépasse le quota de 4 Go ; BENCH_SPARK_X100=1 pour forcer)")
                rows.append({"moteur": name, "volume": label, "taille_mo": round(mb, 1),
                             "temps_median_s": "", "runs": 0})
                continue
            sec = timeit(fn, str(path))
            rows.append({"moteur": name, "volume": label, "taille_mo": round(mb, 1),
                         "temps_median_s": round(sec, 3), "runs": RUNS})
            print(f"{name:7s} {label:5s} ({mb:7.1f} Mo) : {sec:7.3f} s")

    with open(OUT / "benchmark.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0].keys())
        w.writeheader()
        w.writerows(rows)
    print(f"\nRésultats écrits dans {OUT / 'benchmark.csv'}")


if __name__ == "__main__":
    main(sys.argv[1])
