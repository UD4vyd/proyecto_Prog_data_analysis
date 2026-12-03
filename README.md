# Extreme Weather Monitoring (Texas)

Team 5, Data Analysis Programming 2026-I, Universidad Distrital Francisco José de Caldas.

| Member | Email |
|---|---|
| Andrés Mendoza | anmendozas@udistrital.edu.co |
| David Martínez | dmartinezr@udistrital.edu.co |
| Juan Escallón | jdescallong@udistrital.edu.co |

**Final delivery (tag `v1.0-final`):** see [final/](final/README.md): the [final report](final/Final_Report.pdf), the paper
[final/paper/paper.pdf](final/paper/paper.pdf) (IEEE format, LaTeX source in the same folder), the
[presentation](final/Final_Presentation.pdf) and the [poster](final/Final_Poster.pdf).

## Hazard

Texas is exposed to heat waves, hard freezes and flash floods (Winter Storm Uri in February 2021, Hurricane
Harvey in 2017). A forecast office warns when a threat is coming, but an emergency-management analyst also needs
to know how unusual today is for that place and that time of the year.

We monitor extreme heat, cold and heavy precipitation at the 46 first-order weather stations of
`config/stations.csv`. Each station-day of daily maximum temperature (TMAX), minimum temperature (TMIN) and
precipitation (PRCP) is compared with the 1991-2020 history of the same station within ±7 days of the calendar
day:

- **NORMAL**: between the 10th and 90th percentiles;
- **UNUSUAL**: outside [p10, p90];
- **EXTREME**: outside [p1, p99] (precipitation only has the upper side).

NOAA Storm Events reports are used to check that EXTREME days match real impacts. The current situation is the
last 24 hours of station observations plus the NWS alerts active now.

## Sources

| Label | Source | Access | Role |
|---|---|---|---|
| F1 | NOAA Storm Events Database, yearly CSV.gz | web scraping of the HTTPS file listing | historical impact reports (2021-2025) |
| F2 | GHCN-Daily via NCEI Access Data Service (`daily-summaries`) | REST API | daily station data (1991 to today) |
| F3 | NWS API alerts (`/alerts`, `/alerts/active?area=TX`) | REST API | warnings by zone, incremental |
| F4 | NWS API station observations (`/stations/{icao}/observations`) | REST API | current station data, incremental |

Licenses and attribution:

- F1: US Government work, public domain. Cite "NOAA National Centers for Environmental Information (NCEI), Storm Events Database".
- F2: public domain. Cite Menne et al. (2012), Global Historical Climatology Network - Daily (GHCN-Daily), Version 3, NOAA NCEI, doi:10.7289/V5D21VHZ.
- F3 and F4: US Government work, public domain. Credit "NOAA National Weather Service (api.weather.gov)". A descriptive User-Agent header is required.

## Architecture

![Pipeline architecture](final/paper/figures/pipeline_architecture.png)

A Medallion pipeline (Bronze, Silver, Gold) orchestrated by Apache Airflow 3. Every service runs in Docker
Compose.

| Layer | DAG | Schedule | Output |
|---|---|---|---|
| Bronze | `bronze_ingestion` | `@hourly` | raw JSON of the four sources in `datalake_bronze/`, with the HTTP headers |
| Silver | `silver_processing` | on each Bronze file (`@continuous` + FileSensor) | clean Parquet per topic in `datalake_silver/`; updates the Assets `silver_weather_alerts` and `silver_station_observations` |
| Gold current | `gold_current` | on the Silver Assets (alerts or observations updated) | `current_*.parquet`: current situation, alerts per day, severity and event type |
| Gold history | `gold_processing` | daily, `15 6 * * *` (00:15 in Texas) | `governance_*.parquet` (12 KPIs) and `storytelling_*.parquet` (station-day classes, storms, keywords) |

- **Bronze** keeps each response as it arrived. Incremental extraction uses watermarks with overlap windows
  (3 hours for F4, 30 days for F2) to catch late and re-published values.
- **Silver** maps each topic to one canonical schema, de-duplicates by key and content hash, cleans the text of
  alerts and storm narratives, and flags outliers (IQR, z-score, physical range, NCEI quality flags) without
  removing them.
- **Gold** runs PySpark in local mode inside the Airflow containers. It reads every Silver file of a topic,
  keeps the latest version of each record and writes summaries in a long layout
  (`section, topic, period, dim_1, dim_2, metric, value, label, computed_at`). The Spark tasks of both Gold DAGs
  share the pool `spark` with one slot, so two Spark drivers never run at the same time.
- **Dashboards**: two Plotly Dash apps that read only Gold. Governance (port 8050) shows data quality per
  source; storytelling (port 8051) guides the analyst from the current situation to the history of each station.

## Repository structure

```
final/            final delivery: report, paper (PDF and LaTeX source), presentation, poster, script for the paper's numbers
airflow/dags/     bronze_ingestion, silver_processing, gold_current, gold_processing
src/              pipeline code: sources, Bronze storage, Silver normalizers, Gold PySpark summaries
dashboard/        the two Plotly Dash apps, see dashboard/README.md
config/           stations.csv, sources.yaml, pipeline.yaml, governance_thresholds.yaml
datalake_bronze/  raw JSON per run (samples committed) and the extraction watermarks (_state/)
datalake_silver/  clean Parquet per topic (the 46-station run is committed)
datalake_gold/    governance_*, storytelling_* and current_*.parquet (the run of the paper is committed)
data/raw/         Workshop 1 landing zone, raw responses saved byte for byte with .headers.json
docs/             ingestion contract, source status log, Workshop 1 report
notebooks/        profiling (01), Silver exploration (02), data quality findings (03), Gold preview (04)
tests/            pytest: pipeline, DAGs, Gold (needs Java) and dashboards
workshop_1..4/    reports, evidence and samples of each workshop
ingest.py         command line: --mode historical|incremental|status
```

## Setup from a fresh clone

Requirements: Git and Docker Desktop with at least 8 GB of memory for its VM. Python 3.11-3.13 and Poetry are
only needed for the tests, the notebooks and the paper figures.

```bash
git clone https://github.com/UD4vyd/proyecto_Prog_data_analysis.git
cd proyecto_Prog_data_analysis
git checkout v1.0-final
cp .env.example .env
```

Edit `.env`:

- `NWS_USER_AGENT`: a contact for api.weather.gov, for example `"(extreme-weather-monitoring, you@example.com)"`.
- `FERNET_KEY`: generate one with
  `python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"`.
- On Linux only, `AIRFLOW_UID` = the output of `id -u`.

Build and start the stack:

```bash
docker compose build              # Airflow image (with Java for Spark) and the dashboard image
docker compose up -d              # Airflow on :8080, governance dashboard on :8050, storytelling on :8051
docker compose ps                 # wait until every service is healthy (about 2 minutes)
docker compose exec airflow-scheduler airflow pools list          # must list: spark | 1
```

The Airflow UI is http://localhost:8080 (user and password `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` of
`.env`). The repository includes the Silver and Gold files of the run reported in the paper, so both dashboards
show data before anything is ingested.

## Historical load (one time)

The indicator needs the 1991-2020 baseline of GHCN-Daily for the 46 stations, and the storm match needs five
years of Storm Events. Run the two loads while the stack is up (`--skip-silver` leaves the Silver step to the
`silver_processing` DAG):

```bash
docker compose exec airflow-scheduler airflow dags unpause silver_processing
docker compose exec airflow-scheduler python /opt/airflow/project/ingest.py --mode historical --source ghcn_daily --start-year 1991 --end-year 2026 --skip-silver
docker compose exec airflow-scheduler python /opt/airflow/project/ingest.py --mode historical --source storm_events --start-year 2021 --end-year 2025 --skip-silver
```

The GHCN-Daily load makes about 1,650 requests and takes about 17 minutes; Storm Events downloads five yearly
files. `silver_processing` picks up each Bronze file by itself. Then build the history in Gold:

```bash
docker compose exec airflow-scheduler airflow dags unpause gold_processing
docker compose exec airflow-scheduler airflow dags trigger gold_processing
```

## Incremental runs

Turn on the four DAGs once; from then on the pipeline runs by itself:

```bash
docker compose exec airflow-scheduler airflow dags unpause bronze_ingestion
docker compose exec airflow-scheduler airflow dags unpause silver_processing
docker compose exec airflow-scheduler airflow dags unpause gold_current
docker compose exec airflow-scheduler airflow dags unpause gold_processing
```

Bronze runs every hour, Silver right after each Bronze file, Gold current after each Silver run that writes
alerts or observations, and Gold history every day at 06:15 UTC. To run one cycle now instead of waiting:

```bash
docker compose exec airflow-scheduler airflow dags trigger bronze_ingestion
# silver_processing starts by itself (FileSensor), and gold_current starts after it (Silver Assets)
docker compose exec airflow-scheduler airflow dags trigger gold_processing
```

The same incremental extraction runs from the command line, without the scheduler:

```bash
docker compose exec airflow-scheduler python /opt/airflow/project/ingest.py --mode incremental --skip-silver
docker compose exec airflow-scheduler python /opt/airflow/project/ingest.py --mode status
```

Follow the runs in the Airflow UI or with
`docker compose exec airflow-scheduler airflow dags list-runs bronze_ingestion`.

## Dashboards

Both dashboards start with `docker compose up -d`. To start only one of them:

```bash
docker compose up -d dashboard-governance          # http://localhost:8050
docker compose up -d dashboard-storytelling        # http://localhost:8051
```

They reload the newest Gold files every 5 minutes and with the **Refresh data** button. The storytelling header
shows when the history and the current situation were last updated, for example
"History updated 2026-12-02 06:15 UTC · Now updated 2026-12-02 20:05 UTC".

Without Docker (Poetry group `dashboard`):

```bash
poetry install --with dashboard
poetry run python dashboard/governance_app.py       # http://localhost:8050
poetry run python dashboard/storytelling_app.py     # http://localhost:8051
```

Stop everything with `docker compose down` (the data lake folders stay on disk).

## Paper figures and numbers

`final/paper/make_figures.py` recomputes, from the committed Silver and Gold files, every number of the paper
(baseline coverage per station, class shares, storm match for the 34 stations that meet the WMO 80 % rule and for
all 46) and writes `final/paper/figures/fig_annual_high.pdf`:

```bash
poetry install
poetry run python final/paper/make_figures.py
```

The paper is compiled with `latexmk -pdf paper.tex` inside `final/paper/` (IEEEtran, TikZ).

## Tests

```bash
poetry install --with dashboard
poetry run pytest                  # pipeline and dashboards; Gold tests need Java and Spark
```

`tests/test_gold.py` (PySpark) and `tests/test_dags.py` (Airflow `DagBag`) run inside the Airflow image:

```bash
docker run --rm -v "$PWD":/opt/airflow/project:ro -w /opt/airflow/project -e PYTHONPATH=/opt/airflow/project \
  --entrypoint bash extreme-weather-airflow:3.4.0 \
  -c "pip install -q pytest && python -m pytest -p no:cacheprovider tests/test_dags.py tests/test_gold.py"
```

## Notes for Windows

Checked on a fresh Windows 11 laptop:

- Docker Desktop needs WSL 2: run `wsl --install` in an administrator PowerShell and restart.
- In PowerShell use `Copy-Item .env.example .env` and `${PWD}` instead of `"$PWD"` in `docker run`.
- Use Python 3.11-3.13 (3.14 is not supported). With several versions installed:
  `poetry env use (py -3.13 -c "import sys; print(sys.executable)")`.
- If Smart App Control blocks `pipx.exe` or `poetry.exe`, install and run Poetry as a module:
  `py -3.13 -m pip install --user poetry`, then `py -3.13 -m poetry install --with dashboard`.
- In PowerShell, quote comma lists: `--only "main,dashboard"`.

## Dependencies

Managed with Poetry (`pyproject.toml`, `poetry.lock`). The Airflow image installs the dependency list of
`pyproject.toml`; the dashboard image uses `dashboard/requirements.txt`. `requirements.txt` is exported with
`poetry export --only "main,dashboard" --without-hashes -o requirements.txt`. To add a library:
`poetry add <name>`, export `requirements.txt` again and run `docker compose build`.

## Workshop deliverables

| Workshop | Content | Report | Tag |
|---|---|---|---|
| 1 | hazard definition, source validation, data contract | [docs/Workshop1_Report.pdf](docs/Workshop1_Report.pdf) | `workshop-1-final` |
| 2 | Bronze and Silver pipeline on Airflow | [workshop_2/Workshop2_Report.pdf](workshop_2/Workshop2_Report.pdf) | |
| 3 | Gold layer with PySpark | [workshop_3/Workshop3_Report.pdf](workshop_3/Workshop3_Report.pdf) | |
| 4 | dashboards and end-to-end run | [workshop_4/Workshop4_Report.pdf](workshop_4/Workshop4_Report.pdf) | `v1.0-workshop4` |
| Final | report, paper, presentation, poster, 46 stations, `gold_current` on Assets | [final/Final_Report.pdf](final/Final_Report.pdf) | `v1.0-final` |

Workshop 1 material: [profiling notebook](notebooks/01_source_profiling.ipynb),
[data-quality table](workshop_1/data_quality_issues.csv), [canonical mapping](workshop_1/mapping.md),
[ingestion contract](docs/ingestion_contract.md), [source catalogue](config/sources.yaml),
[source status log](docs/source_status_log.md). The profiling notebook needs three reference files in `data/raw/`
that are not committed (52 MB): `S2_stations.txt` from
https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-stations.txt, `S2_inventory.txt` from
https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-inventory.txt and `isd-history.csv` from
https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv.

Workshop 4 also has a [walkthrough video of both dashboards](workshop_4/evidence/09_dashboards_walkthrough.webm)
and screenshots in `workshop_4/evidence/`.
