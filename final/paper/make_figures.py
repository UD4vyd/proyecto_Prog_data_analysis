"""Figures and numbers of the paper, computed from the committed Silver and Gold files.

Run from the repository root:  python final/paper/make_figures.py
Uses the newest storytelling Gold file and the GHCN-Daily Silver files. Writes final/paper/figures/ and prints the
numbers quoted in the paper (baseline coverage, class shares, storm match) for all stations and for the stations
whose 1991-2020 baseline has at least 24 complete years (WMO 80 % rule, WMO-No. 1203).
"""
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).parent / "figures"
COMPLETE_YEAR_DAYS = 300     # a baseline year counts as complete with at least 300 station-days
MIN_BASELINE_YEARS = 24      # 80 % of the 30 years of 1991-2020


def baseline_years():
    """Complete 1991-2020 years per station, from the latest version of every Silver station-day."""
    files = sorted((ROOT / "datalake_silver").glob("daily_summaries_*.parquet"))
    daily = pd.concat([pd.read_parquet(f, columns=["icao", "date", "tmax_c", "processed_at"]) for f in files])
    daily = daily.sort_values("processed_at").drop_duplicates(["icao", "date"], keep="last")
    daily["icao"] = daily["icao"].astype(str)
    base = daily[daily["date"].dt.year.between(1991, 2020) & daily["tmax_c"].notna()]
    per_year = base.groupby(["icao", base["date"].dt.year]).size()
    complete = (per_year >= COMPLETE_YEAR_DAYS).groupby("icao").sum()
    stations = pd.read_csv(ROOT / "config" / "stations.csv")
    return complete.reindex(stations["icao"], fill_value=0)


def load_story():
    path = sorted((ROOT / "datalake_gold").glob("storytelling_*.parquet"))[-1]
    print("Gold file:", path.name)
    return pd.read_parquet(path)


def class_shares(sdc):
    shares = pd.crosstab(sdc["dim_2"], sdc["label"], normalize="index").mul(100).round(1)
    shares["station_days"] = sdc.groupby("dim_2").size()
    return shares


def storm_match(story, keep):
    ev = story[story["section"] == "extreme_vs_storms"].pivot_table(
        index=["dim_1", "dim_2"], columns="metric", values="value").reset_index()
    ev = ev[ev["dim_1"].isin(keep)]
    ev = ev.assign(hits=ev["station_days"] * ev["days_with_storm_report_pct"] / 100)
    agg = ev.groupby("dim_2")[["hits", "station_days"]].sum()
    agg["pct"] = (100 * agg["hits"] / agg["station_days"]).round(1)
    ext = ev[ev["dim_2"] == "EXTREME"].set_index("dim_1")["days_with_storm_report_pct"]
    nor = ev[ev["dim_2"] == "NORMAL"].set_index("dim_1")["days_with_storm_report_pct"]
    return agg, int((ext > nor.reindex(ext.index)).sum()), len(ext)


def annual_high_figure(sdc_by_set):
    plt.rcParams.update({"font.family": "serif", "font.size": 8})
    fig, ax = plt.subplots(figsize=(3.5, 2.2))
    styles = {"TMAX": ("#a50f15", "o", "Daily maximum temperature"),
              "TMIN": ("#257de0", "s", "Daily minimum temperature")}
    sdc = sdc_by_set
    for element, (colour, marker, label) in styles.items():
        e = sdc[sdc["dim_2"] == element]
        share = e.groupby(e["date"].dt.year)["high"].mean().mul(100)
        ax.plot(share.index, share.values, marker=marker, color=colour, label=label, linewidth=1.2, markersize=3.5)
    ax.axhline(10, color="grey", linestyle="--", linewidth=0.8)
    ax.text(2021.0, 7.6, "10 % expected (1991-2020)", fontsize=7, color="grey")
    ax.set_ylabel("Station-days above p90 (%)")
    ax.set_ylim(0, 32)
    ax.set_xticks(range(2021, 2027))
    ax.set_xticklabels([str(y) if y < 2026 else "2026*" for y in range(2021, 2027)])
    ax.grid(axis="y", linewidth=0.3)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False, loc="upper left", fontsize=7, ncol=1)
    fig.tight_layout()
    fig.savefig(OUT / "fig_annual_high.pdf")


def main():
    OUT.mkdir(exist_ok=True)
    years = baseline_years()
    print("Complete baseline years per station:\n", years.sort_values().to_string())
    keep = set(years[years >= MIN_BASELINE_YEARS].index)
    print(f"Stations with >= {MIN_BASELINE_YEARS} complete years: {len(keep)} of {len(years)}")

    story = load_story()
    sdc = story[(story["section"] == "station_day_class") & (story["metric"] == "observed")].copy()
    sdc["date"] = pd.to_datetime(sdc["period"])
    sdc["high"] = sdc["label"].isin(["UNUSUAL_HIGH", "EXTREME_HIGH"])
    print("Classified period:", sdc["date"].min().date(), "to", sdc["date"].max().date())

    for name, subset, stations in [("All stations", sdc, set(years.index)),
                                   ("WMO subset", sdc[sdc["dim_1"].isin(keep)], keep)]:
        print(f"\n===== {name} ({subset['dim_1'].nunique()} stations)")
        print(class_shares(subset).to_string())
        for element in ["TMAX", "TMIN", "PRCP"]:
            e = subset[subset["dim_2"] == element]
            print(element, "above p90 by year:", e.groupby(e["date"].dt.year)["high"].mean().mul(100).round(1).to_dict(),
                  "overall", round(100 * e["high"].mean(), 1))
        agg, better, total = storm_match(story, stations)
        print("Storm match:\n", agg.to_string(), f"\nEXTREME above NORMAL at {better} of {total} stations")

    short = sdc[sdc["dim_1"].isin(years[years < 3].index) & (sdc["dim_2"] == "TMAX")]
    print("\nTMAX EXTREME_HIGH share at stations with fewer than 3 baseline years:",
          round(100 * (short["label"] == "EXTREME_HIGH").mean(), 1))
    annual_high_figure(sdc[sdc["dim_1"].isin(keep)])
    print("Figures written to", OUT)


if __name__ == "__main__":
    main()
