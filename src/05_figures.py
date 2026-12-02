"""Étape 5 — Figures pour le rapport, à partir des tables gold.

Usage :
    aws s3 cp --recursive s3://$BUCKET/bigdata_project/processed/gold/ data/gold/
    python src/05_figures.py data/gold
Sortie : data/figures/*.png
"""
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

INK, MUTED, BLUE = "#1f2328", "#6e7781", "#2f6fb3"
plt.rcParams.update({"font.size": 9, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
                     "xtick.color": MUTED, "ytick.color": MUTED,
                     "axes.spines.top": False, "axes.spines.right": False})


def main(gold_dir):
    gold = Path(gold_dir)
    out = Path("data/figures")
    out.mkdir(parents=True, exist_ok=True)

    # Figure 1 : les 15 liaisons les moins ponctuelles
    li = pd.read_csv(gold / "gold_liaisons.csv").sort_values("rang").head(15)
    fig, ax = plt.subplots(figsize=(7, 4.2))
    y = range(len(li))[::-1]
    ax.barh(list(y), li["regularite"] * 100, color=BLUE, height=0.6)
    ax.set_yticks(list(y), li["liaison"], fontsize=7)
    for yi, v, c in zip(y, li["regularite"] * 100, li["cause_dominante"].fillna("-")):
        ax.text(v + 0.3, yi, f"{v:.1f} %  ({c})", va="center", fontsize=7, color=INK)
    ax.set_xlim(li["regularite"].min() * 100 - 5, 100)
    ax.set_xlabel("Régularité à l'arrivée (%) — (cause de retard dominante)")
    ax.set_title("Les 15 liaisons TGV les moins ponctuelles", loc="left", color=INK)
    ax.grid(axis="x", color="#d0d7de", linewidth=0.5)
    ax.set_axisbelow(True)
    fig.tight_layout()
    fig.savefig(out / "fig1_pires_liaisons.png", dpi=200)

    # Figure 2 : tendance annuelle (médiane des liaisons)
    an = pd.read_csv(gold / "gold_annuel.csv")
    fig, ax = plt.subplots(figsize=(7, 3))
    ax.plot(an["annee"], an["regularite_mediane_liaisons"] * 100, color=BLUE, linewidth=2,
            marker="o", markersize=5)
    for x, v in zip(an["annee"], an["regularite_mediane_liaisons"] * 100):
        ax.annotate(f"{v:.1f}", (x, v), textcoords="offset points", xytext=(0, 6),
                    ha="center", fontsize=7, color=INK)
    ax.set_ylabel("Régularité médiane (%)")
    ax.set_title("Régularité médiane des liaisons TGV par année", loc="left", color=INK)
    ax.grid(axis="y", color="#d0d7de", linewidth=0.5)
    ax.set_axisbelow(True)
    ax.set_xticks(an["annee"])
    fig.tight_layout()
    fig.savefig(out / "fig2_tendance_annuelle.png", dpi=200)
    print(f"Figures écrites dans {out}/")


if __name__ == "__main__":
    main(sys.argv[1])
