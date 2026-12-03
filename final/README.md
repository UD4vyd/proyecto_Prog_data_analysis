# Final delivery

Team 5, Extreme Weather Monitoring (Texas). Tag `v1.0-final`.

| Item | Where |
|---|---|
| Final report (22 pages) | [Final_Report.pdf](Final_Report.pdf) |
| Final paper (IEEE format) | [paper/paper.pdf](paper/paper.pdf) |
| Presentation (13 slides) | [Final_Presentation.pdf](Final_Presentation.pdf) |
| Poster (A1) | [Final_Poster.pdf](Final_Poster.pdf) |
| LaTeX source and references | [paper/paper.tex](paper/paper.tex), [paper/bibliography.bib](paper/bibliography.bib) |
| Figures of the paper | [paper/figures/](paper/figures/) (Fig. 1 also as `pipeline_architecture.png`) |
| Script that recomputes the paper's numbers | [paper/make_figures.py](paper/make_figures.py) |
| Data of the reported run | `datalake_silver/` and `datalake_gold/*_20261202_2339*.parquet`, `current_20261202_234001.parquet` |
| Setup and commands to reproduce | [README.md](../README.md) of the repository |

## What changed since Workshop 4

- The pipeline covers the 46 first-order stations of `config/stations.csv` instead of three, with the time zone
  of each station in Gold and dashboards that handle many stations.
- New DAG `gold_current`: the current situation and the alert sections are recomputed after every Silver run that
  writes alerts or observations (Airflow Assets), while `gold_processing` keeps the daily history. Both share the
  Spark pool `spark` with one slot.
- Active alerts leave out cancelled, superseded and expired CAP messages.
- Silver writes list columns as `list<string>`, so a batch of empty lists no longer breaks Gold.
- Full historical load for the 46 stations (GHCN-Daily 1991-2026, Storm Events 2021-2025) and a new Gold run,
  which is the one reported in the paper.
- The paper reports the classification for the 34 stations whose 1991-2020 baseline has at least 24 complete
  years (WMO 80 % rule) and compares it with all 46.
