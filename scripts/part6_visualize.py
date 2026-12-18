"""PARTIE 6 - Visualisation des anomalies SahlPay."""

from pathlib import Path
import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import networkx as nx
from pyspark.sql import functions as F
from common import *

spark = get_spark("SahlPay-Part6-Viz")
spark.sparkContext.setLogLevel("WARN")

out = Path("report/figures")
out.mkdir(parents=True, exist_ok=True)

try:
    an = spark.read.parquet(f"{LAKE}/gold/graph_analysis").cache()
    e = spark.read.parquet(f"{LAKE}/graph/edges").cache()
    v = spark.read.parquet(f"{LAKE}/graph/vertices")

    def first(typ):
        rows = (
            an.filter(F.col("anomaly_type") == typ)
            .orderBy(F.desc("value"), F.asc("entity_id"))
            .limit(1).collect()
        )
        assert rows, f"Anomalie absente : {typ}"
        return rows[0].entity_id

    collector = first("collector_account")
    device = first("shared_device")
    cycle_id = first("circular_transfer")
    ids = cycle_id.split(">")

    col_rows = e.filter(
        (F.col("relationship") == "TRANSFERS_TO")
        & (F.col("dst") == collector)
    ).collect()

    dev_rows = e.filter(
        (F.col("relationship") == "USES_DEVICE")
        & (F.col("dst") == device)
    ).collect()

    pairs = [
        (ids[i], ids[(i + 1) % len(ids)])
        for i in range(len(ids))
    ]

    cyc_rows = e.filter(
        F.col("relationship") == "TRANSFERS_TO"
    ).join(
        spark.createDataFrame(pairs, ["src", "dst"]),
        ["src", "dst"],
        "inner"
    ).collect()

    assert len(col_rows) == 25
    assert len(dev_rows) == 12
    assert len(cyc_rows) == 3

    def stats(rows):
        n = sum(r.n_tx for r in rows)
        total = sum(r.total_mad for r in rows)
        return n, total, total / n

    col_n, col_total, col_avg = stats(col_rows)
    dev_n, dev_total, dev_avg = stats(dev_rows)
    cyc_n, cyc_total, cyc_avg = stats(cyc_rows)

    panels = [
        (
            "Compte collecteur",
            col_rows,
            collector,
            f"25 emetteurs | {col_n} transactions\n"
            f"Total : {col_total:.2f} MAD\n"
            f"Moyenne : {col_avg:.2f} MAD",
            "collector_account.png"
        ),
        (
            "Transfert circulaire",
            cyc_rows,
            None,
            f"3 comptes | {cyc_n} transactions\n"
            f"Volume cumule : {cyc_total:.2f} MAD",
            "circular_transfer.png"
        ),
        (
            "Appareil partage",
            dev_rows,
            device,
            f"12 comptes | {dev_n} transactions\n"
            "Seuil de detection : 5 comptes",
            "shared_device.png"
        )
    ]

    def draw_panel(ax, panel):
        title, rows, hub, subtitle, filename = panel

        G = nx.DiGraph()

        for r in rows:
            G.add_edge(
                r.src, r.dst,
                n_tx=r.n_tx,
                total_mad=r.total_mad
            )

        if hub:
            outer = sorted(n for n in G.nodes if n != hub)
            pos = dict(nx.circular_layout(outer))
            pos[hub] = (0.0, 0.0)
        else:
            pos = nx.circular_layout(G)

        colors = [
            "#dc2626" if n == hub else "#2563eb"
            for n in G.nodes
        ]

        sizes = [
            3000 if n == hub else 1300
            for n in G.nodes
        ]

        nx.draw_networkx(
            G, pos, ax=ax,
            node_color=colors,
            node_size=sizes,
            font_size=5 if hub else 7,
            font_color="white",
            font_weight="bold",
            edge_color="#64748b",
            arrows=True,
            arrowsize=16,
            width=1.2
        )

        if hub is None:
            labels = {
                (a, b): f"{d['total_mad']:.0f} MAD"
                for a, b, d in G.edges(data=True)
            }

            nx.draw_networkx_edge_labels(
                G, pos,
                edge_labels=labels,
                font_size=9,
                ax=ax
            )

        ax.set_title(title, fontsize=16, fontweight="bold")
        ax.text(
            0.5, -0.08, subtitle,
            transform=ax.transAxes,
            ha="center", va="top",
            fontsize=11
        )

        ax.margins(0.18)
        ax.set_aspect("equal")
        ax.axis("off")

    # Individual visualizations
    for panel in panels:
        fig, ax = plt.subplots(figsize=(11, 10))
        draw_panel(ax, panel)
        fig.savefig(
            out / panel[4],
            dpi=220,
            bbox_inches="tight",
            facecolor="white"
        )
        plt.close(fig)
        print("OK :", out / panel[4])

    # Global visualization
    fig, axes = plt.subplots(1, 3, figsize=(27, 10))

    for ax, panel in zip(axes, panels):
        draw_panel(ax, panel)

    fig.suptitle(
        "SahlPay - Detection des anomalies par analyse de graphes",
        fontsize=22,
        fontweight="bold"
    )

    fig.savefig(
        out / "graph_suspects.png",
        dpi=220,
        bbox_inches="tight",
        facecolor="white"
    )

    plt.close(fig)
    print("OK :", out / "graph_suspects.png")

    # Dashboard
    counts = {
        r.anomaly_type: r["count"]
        for r in an.groupBy("anomaly_type").count().collect()
    }

    labels = [
        "Appareil partage",
        "Cycle circulaire",
        "Compte collecteur",
        "Composantes"
    ]

    values = [
        counts.get("shared_device", 0),
        counts.get("circular_transfer", 0),
        counts.get("collector_account", 0),
        counts.get("large_component", 0)
    ]

    nv = v.count()
    ne = e.count()
    total_an = an.count()

    fig, ax = plt.subplots(figsize=(11, 7))

    bars = ax.barh(
        labels, values,
        color=["#2563eb", "#2563eb", "#2563eb", "#f59e0b"]
    )

    ax.bar_label(bars, padding=5, fontsize=13)
    ax.set_xlim(0, max(values) + 2)
    ax.set_xlabel("Nombre de signalements")
    ax.invert_yaxis()

    ax.set_title(
        "SahlPay - Tableau de bord des anomalies",
        fontsize=18,
        fontweight="bold",
        pad=20
    )

    fig.text(
        0.5, 0.02,
        f"{nv} sommets | {ne} aretes | {total_an} signalements",
        ha="center", fontsize=13
    )

    fig.tight_layout(rect=[0, 0.07, 1, 1])

    fig.savefig(
        out / "dashboard_anomalies.png",
        dpi=220,
        bbox_inches="tight",
        facecolor="white"
    )

    plt.close(fig)
    print("OK :", out / "dashboard_anomalies.png")

    print("\n========== BILAN VISUALISATION ==========")
    print("Sommets :", nv)
    print("Aretes :", ne)
    print("Signalements :", total_an)
    print("Images generees : 5")
    print("Dossier :", out)
    print("RESULTAT GLOBAL : SUCCESS")

finally:
    plt.close("all")
    spark.stop()
