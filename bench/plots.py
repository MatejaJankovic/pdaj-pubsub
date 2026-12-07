#!/usr/bin/env python3
"""Pravi grafike (docs/figures/*.png) i tabele (results/summary.md) iz results.csv.

Za svaku konfiguraciju se uzima MEDIJANA ponavljanja.

Upotreba:  python bench/plots.py [results/results.csv]
"""

from __future__ import annotations

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
FIGURES = ROOT / "docs" / "figures"

# Paleta: kategorijski slotovi 1-3 (provereno validatorom: najgori CVD ΔE 12.6, normalno 28.1).
# Narandžasta i zelena imaju kontrast ispod 3:1 prema beloj, zato svaka serija ima i oblik
# markera i direktnu oznaku, a uz svaki grafik ide tabela u summary.md.
SERVERS = {
    "rust": dict(label="Rust (tokio)", short="Rust", color="#257de0", marker="o"),
    "kotlin": dict(label="Kotlin (korutine)", short="Kotlin", color="#f47230", marker="s"),
    "kotlin-fixed": dict(label="Kotlin (Java bazen niti)", short="Kotlin/fixed", color="#00b894", marker="^"),
}
INK = "#191919"
INK_2 = "#666666"
GRID = "#e8e8e8"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 9,
    "axes.edgecolor": GRID,
    "axes.labelcolor": INK_2,
    "axes.titlecolor": INK,
    "axes.titlesize": 10,
    "axes.titleweight": "bold",
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.color": GRID,
    "grid.linewidth": 0.8,
    "xtick.color": INK_2,
    "ytick.color": INK_2,
    "legend.frameon": False,
    "figure.dpi": 100,
    "savefig.dpi": 200,
    "savefig.bbox": "tight",
})

# Metrike koje se crtaju: kolona -> (naslov, jedinica, log skala?)
METRICS = {
    # Isporuka (poruka/s) je svuda jednaka očekivanoj osim pri zasićenju, pa je u tabelama,
    # a na graficima je treći percentil latencije (p99.9), koji pokazuje retke zastoje.
    "lat_p50_ms": ("Latencija p50", "ms", True),
    "lat_p99_ms": ("Latencija p99", "ms", True),
    "lat_p999_ms": ("Latencija p99.9", "ms", True),
    "loss_pct": ("Odbačene poruke", "%", False),
    "server_cpu_avg": ("CPU servera (100% = 1 nit)", "%", False),
    "server_rss_max_mb": ("Memorija servera (RSS, max)", "MB", False),
}

EXPERIMENTS = {
    "E1": ("subscribers", "Broj pretplatnika", True,
           "E1: broj klijenata (10 tema, 200 objava/s, 128 B)"),
    "E2": ("topics", "Broj tema", True,
           "E2: broj tema (1000 pretplatnika, 200 objava/s, 128 B)"),
    "E3": ("msg_size", "Veličina poruke", True,
           "E3: veličina poruke (100 pretplatnika, 10 tema, 1000 objava/s)"),
    "E4": ("rate", "Objava/s (ukupno)", True,
           "E4: učestalost slanja (100 pretplatnika, 10 tema, 128 B)"),
}


def human(x: float, _pos=None) -> str:
    for div, suffix in ((1e6, "M"), (1e3, "k")):
        if abs(x) >= div:
            v = x / div
            return f"{v:.0f}{suffix}" if v == int(v) else f"{v:.1f}{suffix}"
    return f"{x:g}"


def human_bytes(x: float, _pos=None) -> str:
    """Veličina u bajtovima: 16 B, 1 KB, 64 KB (binarni prefiksi, kao u konfiguraciji)."""
    if x >= 1024:
        v = x / 1024
        return f"{v:.0f} KB" if v == int(v) else f"{v:.1f} KB"
    return f"{x:g} B"


def load(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    numeric = [c for c in df.columns if c not in ("label", "server", "experiment", "gc")]
    df[numeric] = df[numeric].apply(pd.to_numeric, errors="coerce")
    df["gc"] = df["gc"].fillna("")
    # Latencije u milisekundama (lakše za čitanje od µs).
    for q in ("mean", "p50", "p90", "p99", "p999", "max"):
        df[f"lat_{q}_ms"] = df[f"lat_{q}_us"] / 1000
    return df


def medians(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    cols = list(dict.fromkeys(list(METRICS) + ["delivery_rate", "lat_p999_ms", "lat_max_ms",
                                               "loadgen_cpu_avg", "server_rss_avg_mb"]))
    return df.groupby(keys, as_index=False)[cols].median()


def direct_labels(ax, labels):
    """Oznake serija na kraju linija (identitet nije samo boja).

    `labels` je lista (x, y, tekst). Oznake koje bi se preklopile (bliže od 11 tačaka po
    visini) razmiču se vertikalno.
    """
    if not labels:
        return
    fig = ax.figure
    fig.canvas.draw()  # potrebno da bi transformacije (log skala, granice) bile konačne
    to_px = ax.transData.transform
    points = sorted(((to_px((x, y))[1], x, y, text) for x, y, text in labels), key=lambda t: t[0])
    min_gap = 11 * fig.dpi / 72
    placed = []
    for py, x, y, text in points:
        target = py if not placed else max(py, placed[-1] + min_gap)
        placed.append(target)
        ax.annotate(text, (x, y), xytext=(6, (target - py) * 72 / fig.dpi), textcoords="offset points",
                    va="center", fontsize=8, color=INK, clip_on=False)


def plot_experiment(df: pd.DataFrame, name: str, servers=("rust", "kotlin"), suffix="") -> Path | None:
    param, xlabel, logx, title = EXPERIMENTS[name]
    data = medians(df[df["experiment"] == name], ["server", param]).sort_values(param)
    data = data[data["server"].isin(servers)]
    if data.empty or not set(servers) <= set(data["server"]):
        return None

    fig, axes = plt.subplots(2, 3, figsize=(11, 6.2))
    for ax, (metric, (mtitle, unit, logy)) in zip(axes.flat, METRICS.items()):
        labels = []
        for server in servers:
            style = SERVERS[server]
            s = data[data["server"] == server]
            if s.empty:
                continue
            ax.plot(s[param], s[metric], color=style["color"], marker=style["marker"],
                    markersize=6, linewidth=2, label=style["label"],
                    markeredgecolor="white", markeredgewidth=1)
            labels.append((s[param].iloc[-1], s[metric].iloc[-1], style["short"]))
        ax.set_title(mtitle, loc="left")
        ax.set_ylabel(unit)
        ax.set_xlabel(xlabel)
        if logx:
            ax.set_xscale("log")
            ticks = sorted(data[param].unique())
            ax.set_xticks(ticks)
            ax.xaxis.set_major_formatter(FuncFormatter(human_bytes if param == "msg_size" else human))
            ax.xaxis.set_minor_formatter(FuncFormatter(lambda *_: ""))
            if len(ticks) > 5 or param == "msg_size":
                ax.tick_params(axis="x", labelrotation=45)
        is_log = logy and (data[metric] > 0).all()
        if is_log:
            ax.set_yscale("log")
            # Oznake 1-2-5 umesto naučne notacije (4×10⁻¹) na sporednim podeocima.
            ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))
            ax.yaxis.set_minor_formatter(FuncFormatter(lambda *_: ""))
        ax.yaxis.set_major_formatter(FuncFormatter(human))
        if metric == "loss_pct" or not logy:
            ax.set_ylim(bottom=0)
        # Prostor iznad najviše tačke, da oznake serija ne udare u naslov panela.
        lo, hi = ax.get_ylim()
        ax.set_ylim(lo, hi * 1.8 if is_log else hi + (hi - lo) * 0.12)
        ax.margins(x=0.08)
        direct_labels(ax, labels)

    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", ncol=len(handles), fontsize=9)
    fig.suptitle(title, x=0.01, ha="left", fontsize=12, fontweight="bold", color=INK)
    fig.tight_layout(rect=(0, 0, 0.97, 0.95))
    out = FIGURES / f"{name}{suffix}.png"
    fig.savefig(out)
    plt.close(fig)
    return out


def plot_gc(df: pd.DataFrame) -> Path | None:
    data = medians(df[df["experiment"] == "E5gc"], ["gc", "rate"])
    if data.empty:
        return None
    rates = sorted(data["rate"].unique())
    gcs = ["G1", "ZGC", "Parallel"]
    color = SERVERS["kotlin"]["color"]
    panels = [("lat_p99_ms", "Latencija p99"), ("lat_p999_ms", "Latencija p99.9"),
              ("server_rss_max_mb", "Memorija (RSS, max)"), ("server_cpu_avg", "CPU servera")]
    units = {"lat_p99_ms": "ms", "lat_p999_ms": "ms", "server_rss_max_mb": "MB", "server_cpu_avg": "%"}

    fig, axes = plt.subplots(len(rates), len(panels), figsize=(11, 2.9 * len(rates)), squeeze=False)
    for r, rate in enumerate(rates):
        sub = data[data["rate"] == rate].set_index("gc").reindex(gcs)
        for c, (metric, mtitle) in enumerate(panels):
            ax = axes[r][c]
            values = sub[metric].tolist()
            bars = ax.bar(gcs, values, color=color, width=0.55, edgecolor="white", linewidth=2)
            for bar, v in zip(bars, values):
                if pd.notna(v):
                    ax.annotate(f"{v:.1f}" if v < 100 else f"{v:.0f}", (bar.get_x() + bar.get_width() / 2, v), xytext=(0, 3),
                                textcoords="offset points", ha="center", fontsize=8, color=INK)
            ax.set_title(f"{mtitle} @ {human(rate)}/s", loc="left")
            ax.set_ylabel(units[metric])
            ax.yaxis.set_major_formatter(FuncFormatter(human))
            ax.grid(axis="x", visible=False)
            ax.margins(y=0.15)
    fig.suptitle("E5: uticaj garbage collector-a (Kotlin, 100 pretplatnika, 10 tema, 128 B)",
                 x=0.01, ha="left", fontsize=12, fontweight="bold", color=INK)
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    out = FIGURES / "E5_gc.png"
    fig.savefig(out)
    plt.close(fig)
    return out


def plot_memory(df: pd.DataFrame) -> tuple[Path | None, dict]:
    data = medians(df[df["experiment"] == "E5mem"], ["server", "subscribers"]).sort_values("subscribers")
    if data.empty:
        return None, {}
    fig, ax = plt.subplots(figsize=(6.5, 3.8))
    per_conn = {}
    labels = []
    for server in ("rust", "kotlin"):
        style = SERVERS[server]
        s = data[data["server"] == server]
        if s.empty:
            continue
        ax.plot(s["subscribers"], s["server_rss_max_mb"], color=style["color"], marker=style["marker"],
                markersize=6, linewidth=2, label=style["label"], markeredgecolor="white", markeredgewidth=1)
        if len(s) >= 2:
            # Nagib (MB po konekciji) između najmanjeg i najvećeg broja konekcija.
            dx = s["subscribers"].iloc[-1] - s["subscribers"].iloc[0]
            dy = s["server_rss_max_mb"].iloc[-1] - s["server_rss_max_mb"].iloc[0]
            per_conn[server] = dy * 1024 / dx  # KB po konekciji
            labels.append((s["subscribers"].iloc[-1], s["server_rss_max_mb"].iloc[-1],
                           f"{style['short']}: ~{per_conn[server]:.1f} KB/konekciji"))
    ax.set_title("E5: memorija servera sa neaktivnim konekcijama", loc="left")
    ax.set_xlabel("Broj otvorenih konekcija")
    ax.set_ylabel("RSS (MB)")
    ax.xaxis.set_major_formatter(FuncFormatter(human))
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper left")
    direct_labels(ax, labels)
    fig.tight_layout()
    out = FIGURES / "E5_memory.png"
    fig.savefig(out)
    plt.close(fig)
    return out, per_conn


def summary_tables(df: pd.DataFrame, per_conn: dict) -> str:
    lines = ["# Rezultati merenja (medijana ponavljanja)", ""]
    cols = ["delivery_rate", "lat_p50_ms", "lat_p99_ms", "lat_p999_ms", "loss_pct",
            "server_cpu_avg", "server_rss_max_mb", "loadgen_cpu_avg"]
    for name, (param, xlabel, _, title) in EXPERIMENTS.items():
        data = medians(df[df["experiment"] == name], ["server", param]).sort_values([param, "server"])
        if data.empty:
            continue
        lines += [f"## {title}", "", data[[param, "server", *cols]].to_markdown(index=False, floatfmt=".2f"), ""]
    gc = medians(df[df["experiment"] == "E5gc"], ["rate", "gc"])
    if not gc.empty:
        lines += ["## E5: garbage collector (Kotlin)", "",
                  gc[["rate", "gc", *cols]].to_markdown(index=False, floatfmt=".2f"), ""]
    mem = medians(df[df["experiment"] == "E5mem"], ["subscribers", "server"])
    if not mem.empty:
        lines += ["## E5: memorija sa neaktivnim konekcijama", "",
                  mem[["subscribers", "server", "server_rss_max_mb", "server_rss_avg_mb"]]
                  .to_markdown(index=False, floatfmt=".2f"), ""]
        for server, kb in per_conn.items():
            lines.append(f"- {SERVERS[server]['label']}: oko {kb:.1f} KB po konekciji")
        lines.append("")
    return "\n".join(lines)


def main() -> None:
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "results" / "results.csv"
    FIGURES.mkdir(parents=True, exist_ok=True)
    df = load(path)
    outputs = [plot_experiment(df, name) for name in EXPERIMENTS]
    # Dodatno: uticaj dispečera (Kotlin sa običnim Java bazenom niti) u E1 i E4.
    outputs += [plot_experiment(df, name, ("rust", "kotlin", "kotlin-fixed"), "_dispatcher")
                for name in ("E1", "E4")]
    outputs.append(plot_gc(df))
    mem_out, per_conn = plot_memory(df)
    outputs.append(mem_out)
    summary = ROOT / "results" / f"summary{'' if path.stem == 'results' else '-' + path.stem}.md"
    summary.write_text(summary_tables(df, per_conn), encoding="utf-8")
    for out in outputs:
        if out:
            print(out)
    print(summary)


if __name__ == "__main__":
    main()
