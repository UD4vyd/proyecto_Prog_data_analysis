"""Tests of the dashboard data preparation (pandas only) and a smoke test of every figure on the sample Gold files.

The preparation tests build small Gold frames in memory. The figure tests need dash, plotly and pyarrow
(Poetry group "dashboard") and are skipped without them.
"""
import pandas as pd
import pytest

from dashboard.common import data
from dashboard.common import governance_prep as gp
from dashboard.common import storytelling_prep as sp


def gold(rows, computed_at="2026-11-20 16:44:14"):
    """Long Gold frame from (section, topic, period, dim_1, dim_2, metric, value, label) tuples."""
    frame = pd.DataFrame(rows, columns=data.COLUMNS[:-1])
    frame["period"] = pd.to_datetime(frame["period"])
    frame["computed_at"] = pd.Timestamp(computed_at, tz="UTC")
    return frame


def test_latest_file_takes_the_newest_stamp(tmp_path):
    for name in ["governance_20261119_061500.parquet", "governance_20261120_164414.parquet",
                 "storytelling_20261121_061500.parquet"]:
        (tmp_path / name).touch()
    (tmp_path / ".governance_20261121_061500").mkdir()  # Spark temporary folder, not a Gold file
    assert data.latest_file("governance", tmp_path).name == "governance_20261120_164414.parquet"
    with pytest.raises(data.GoldFileMissing):
        data.latest_file("governance", tmp_path / "empty")



def test_empty_gold_file_is_reported_not_crashed(tmp_path):
    pytest.importorskip("pyarrow")
    gold([]).to_parquet(tmp_path / "governance_20261127_000000.parquet")
    with pytest.raises(ValueError, match="no rows"):
        data.load("governance", tmp_path)


def test_story_combines_history_and_current_files(tmp_path):
    """The current file supplies the hourly sections; the stale copy in an older history file is dropped."""
    pytest.importorskip("pyarrow")
    gold([("class_distribution", "daily_summaries", "2026-11-01", "KDFW", "TMAX", "days", 20.0, "NORMAL"),
          ("current_situation", "weather_alerts", "2026-12-01", "KDFW", "Dallas", "active_alerts", 1.0,
           "Wind Advisory")],
         computed_at="2026-12-02 06:15:00").to_parquet(tmp_path / "storytelling_20261202_061500.parquet")
    gold([("current_situation", "weather_alerts", "2026-12-02", "KDFW", "Dallas", "active_alerts", 0.0, ""),
          ("alert_severity_daily", "weather_alerts", "2026-12-02", "ALL", None, "alerts", 12.0, None)],
         computed_at="2026-12-02 20:05:00").to_parquet(tmp_path / "current_20261202_200500.parquet")
    story, files = data.load_story(tmp_path)
    assert sorted(story["section"].unique()) == ["alert_severity_daily", "class_distribution", "current_situation"]
    now = data.section(story, "current_situation")
    assert len(now) == 1 and now["value"].iloc[0] == 0.0  # the hourly file, not the 06:15 copy
    assert files == {
        "storytelling": ("storytelling_20261202_061500.parquet", pd.Timestamp("2026-12-02 06:15", tz="UTC")),
        "current": ("current_20261202_200500.parquet", pd.Timestamp("2026-12-02 20:05", tz="UTC"))}


def test_story_without_one_of_the_files(tmp_path):
    pytest.importorskip("pyarrow")
    with pytest.raises(data.GoldFileMissing, match="gold_current"):
        data.load_story(tmp_path)
    gold([("class_distribution", "daily_summaries", "2026-11-01", "KDFW", "TMAX", "days", 20.0, "NORMAL")]) \
        .to_parquet(tmp_path / "storytelling_20261202_061500.parquet")
    story, files = data.load_story(tmp_path)
    assert files["current"] is None and files["storytelling"][0] == "storytelling_20261202_061500.parquet"
    assert list(story["section"].unique()) == ["class_distribution"]


def test_null_cell_rate_weights_topics_by_cells():
    frame = gold([
        ("null_rate", "a", None, "x", None, "null_pct", 100.0, None),
        ("null_rate", "a", None, "y", None, "null_pct", 0.0, None),
        ("null_rate", "b", None, "z", None, "null_pct", 0.0, None),
        ("volume_total", "a", None, None, None, "rows_after_dedup", 10.0, None),
        ("volume_total", "b", None, None, None, "rows_after_dedup", 80.0, None),
    ])
    per_topic, overall = gp.null_cell_pct(frame)
    assert per_topic["a"] == 50.0 and per_topic["b"] == 0.0
    # topic a: 20 cells, 10 null; topic b: 80 cells, none null
    assert overall == pytest.approx(10.0)


def test_status_against_thresholds():
    rules = gp.load_thresholds()
    assert gp.status_of(0.0, rules["duplicate_rate_after_pct"]) == "good"
    assert gp.status_of(0.1, rules["duplicate_rate_after_pct"]) == "critical"
    assert gp.status_of(1.5, rules["freshness_hours"], "weather_alerts") == "good"
    assert gp.status_of(100, rules["freshness_hours"], "storm_events") == "good"
    assert gp.status_of(3, rules["freshness_hours"], "station_observations") == "critical"
    assert gp.status_of(float("nan"), rules["null_cell_pct"]) == "info"


def test_freshness_is_measured_until_now():
    frame = gold([("freshness", "weather_alerts", None, None, None, "hours_since_last_ingestion", 0.5,
                   "2026-11-20T16:00:00Z")])
    fresh = gp.freshness(frame, now=pd.Timestamp("2026-11-20 19:00", tz="UTC"))
    assert fresh.at["weather_alerts", "hours_now"] == pytest.approx(3.0)


def test_high_share_counts_unusual_and_extreme_high_days():
    frame = gold([
        ("class_distribution", "daily_summaries", "2025-07-01", "KDFW", "TMAX", "days", 20.0, "NORMAL"),
        ("class_distribution", "daily_summaries", "2025-07-01", "KDFW", "TMAX", "days", 8.0, "UNUSUAL_HIGH"),
        ("class_distribution", "daily_summaries", "2025-07-01", "KDFW", "TMAX", "days", 2.0, "EXTREME_HIGH"),
        ("class_distribution", "daily_summaries", "2025-07-01", "KDFW", "TMAX", "days", 1.0, "UNUSUAL_LOW"),
        ("class_distribution", "daily_summaries", "2025-07-01", "KDFW", "TMAX", "days", 9.0, "NO_BASELINE"),
    ])
    month = sp.high_share(frame, "TMAX").iloc[0]
    assert month["days"] == 31 and month["high_days"] == 10
    assert month["high_pct"] == pytest.approx(100 * 10 / 31)
    shares = sp.class_shares(frame).set_index("class")["days"]
    assert shares.to_dict() == {"NORMAL": 20.0, "UNUSUAL": 9.0, "EXTREME": 2.0}


def test_alert_words_get_their_mean_severity():
    frame = gold([
        ("top_keywords", "weather_alerts", None, "flood", "word", "count", 50.0, None),
        ("top_keywords", "weather_alerts", None, "rip", "word", "count", 40.0, None),
        ("keyword_severity", "weather_alerts", None, "flood", None, "mean_severity_score", 2.5, None),
        ("keyword_severity", "weather_alerts", None, "flood", None, "alerts", 20.0, None),
    ])
    words = sp.keywords(frame).set_index("term")
    assert words.at["flood", "mean_severity_score"] == 2.5
    assert pd.isna(words.at["rip", "mean_severity_score"])  # older Gold files: shown in grey


def test_narrative_uses_the_numbers_of_the_file():
    frame = gold([
        ("class_distribution", "daily_summaries", "2023-07-01", "KDFW", "TMAX", "days", 70.0, "NORMAL"),
        ("class_distribution", "daily_summaries", "2023-07-01", "KDFW", "TMAX", "days", 30.0, "UNUSUAL_HIGH"),
        ("extreme_vs_storms", "storm_events", None, "ALL", "EXTREME", "days_with_storm_report_pct", 20.0, None),
        ("extreme_vs_storms", "storm_events", None, "ALL", "EXTREME", "station_days", 10.0, None),
        ("extreme_vs_storms", "storm_events", None, "ALL", "NORMAL", "days_with_storm_report_pct", 4.0, None),
        ("extreme_vs_storms", "storm_events", None, "ALL", "NORMAL", "station_days", 90.0, None),
    ])
    text = sp.narrative(frame)
    assert "3.0 times" in text["headline"]
    assert any("30.0 %" in f for f in text["findings"])
    assert any("5.0 times more" in f for f in text["findings"])



def test_narrative_says_one_station_is(monkeypatch):
    now = pd.DataFrame({"icao": ["KAUS", "KDFW", "KIAH"], "active_alerts": [1.0, 0.0, 0.0],
                        "alert_events": ["Wind Advisory", "", ""],
                        "observed_at": pd.Timestamp("2026-11-27 18:00", tz="UTC")})
    monkeypatch.setattr(sp, "current", lambda story: now)
    findings = sp.narrative(gold([]))["findings"]
    assert findings[0] == "Right now 1 of 3 stations is inside an active NWS alert: KAUS (Wind Advisory)."

def test_latest_classes_carries_the_percentiles_of_the_last_day():
    frame = gold([("station_day_class", "daily_summaries", day, "KDFW", "TMAX", metric, value, label)
                  for day, observed, label in [("2025-07-01", 20.0, "NORMAL"), ("2025-07-02", 36.0, "EXTREME_HIGH")]
                  for metric, value in [("observed", observed), ("p01", 0.0), ("p10", 10.0), ("p90", 30.0),
                                        ("p99", 35.0)]
                  for label in [label if metric == "observed" else None]])
    last = sp.latest_classes(frame).iloc[0]
    assert last["date"] == pd.Timestamp("2025-07-02") and last["label"] == "EXTREME_HIGH"
    assert (last["p01"], last["p10"], last["p90"], last["p99"]) == (0.0, 10.0, 30.0, 35.0)
    assert list(sp.latest_classes(gold([])).columns) == ["icao", "element", "date", "value", "label",
                                                         "p01", "p10", "p90", "p99"]


def test_cards_show_the_most_urgent_stations_first():
    """Alert severity first (unknown counts as Moderate), then EXTREME before UNUSUAL, then the distance outside
    the usual range, then the station code."""
    nan = float("nan")
    alerts = {"KAAA": nan, "KBBB": 3.0}  # KAAA has an alert of unknown severity
    codes = ["KIII", "KHHH", "KGGG", "KFFF", "KEEE", "KDDD", "KCCC", "KBBB", "KAAA"]  # not in the expected order
    now = pd.DataFrame({"icao": codes, "active_alerts": [1.0 if c in alerts else 0.0 for c in codes],
                        "max_severity": [alerts.get(c, nan) for c in codes]})
    usual = {"p01": 0.0, "p10": 10.0, "p90": 30.0, "p99": 35.0}  # p1-p99 range of 35 degrees
    dry = {"p01": 0.0, "p10": 0.0, "p90": 0.0, "p99": 0.0}  # PRCP in a dry season: zero width, distance 0
    last = pd.DataFrame([
        {"icao": "KAAA", "element": "TMAX", "value": 20.0, "label": "NORMAL", **usual},
        {"icao": "KBBB", "element": "TMAX", "value": 20.0, "label": "NORMAL", **usual},
        {"icao": "KCCC", "element": "TMAX", "value": 36.0, "label": "EXTREME_HIGH", **usual},  # 6 / 35
        {"icao": "KDDD", "element": "TMIN", "value": 1.0, "label": "UNUSUAL_LOW", **usual},    # 9 / 35, farther
        {"icao": "KEEE", "element": "TMAX", "value": 33.0, "label": "UNUSUAL_HIGH", **usual},  # 3 / 35
        {"icao": "KFFF", "element": "TMAX", "value": 33.0, "label": "UNUSUAL_HIGH", **usual},  # tie with KEEE
        {"icao": "KGGG", "element": "TMAX", "value": 20.0, "label": "NORMAL", **usual},
        {"icao": "KHHH", "element": "TMAX", "value": 20.0, "label": "NO_BASELINE",
         "p01": nan, "p10": nan, "p90": nan, "p99": nan},
        {"icao": "KIII", "element": "PRCP", "value": 3.0, "label": "UNUSUAL_HIGH", **dry},
    ])
    picked, summary = sp.card_stations(now, last, limit=4)
    assert picked["icao"].tolist() == ["KBBB", "KAAA", "KCCC", "KDDD"]
    assert summary == ("Showing the 4 most urgent of 7 stations with an active NWS alert or an unusual or extreme "
                       "last complete day. 2 stations have neither; the map shows all 9.")
    picked, summary = sp.card_stations(now, last, limit=10)
    assert picked["icao"].tolist() == ["KBBB", "KAAA", "KCCC", "KDDD", "KEEE", "KFFF", "KIII"]
    assert summary.startswith("7 stations have an active NWS alert")
    quiet = pd.DataFrame({"icao": ["KAUS", "KDFW"], "active_alerts": [0.0, 0.0]})  # no max_severity column
    picked, summary = sp.card_stations(quiet, sp.latest_classes(gold([])))
    assert picked.empty
    assert summary == ("No station has an active NWS alert or an unusual or extreme last complete day; "
                       "the map shows all 2.")


def test_narrative_names_five_stations_in_card_order(monkeypatch):
    codes = ["KAAA", "KBBB", "KCCC", "KDDD", "KEEE", "KFFF", "KGGG", "KHHH"]
    now = pd.DataFrame({"icao": codes, "active_alerts": 1.0, "max_severity": [1.0, 2.0, 3.0, 4.0, 1.0, 2.0, 3.0, 4.0],
                        "alert_events": "Heat Advisory", "observed_at": pd.Timestamp("2026-11-27 18:00", tz="UTC")})
    monkeypatch.setattr(sp, "current", lambda story: now)
    cards = sp.card_stations(now, sp.latest_classes(gold([])), limit=5)[0]["icao"].tolist()
    assert cards == ["KDDD", "KHHH", "KCCC", "KGGG", "KBBB"]
    findings = sp.narrative(gold([]))["findings"]
    assert findings[0] == ("Right now 8 of 8 stations are inside an active NWS alert: "
                           + ", ".join(f"{code} (Heat Advisory)" for code in cards) + " and 3 more.")


def test_source_severity_puts_api_sources_first():
    frame = gold([
        ("source_severity", "storm_events", None, "F1 Storm Events", "web scraping", "records", 9.0, "LOW"),
        ("source_severity", "storm_events", None, "F1 Storm Events", "web scraping", "records_pct", 90.0, "LOW"),
        ("source_severity", "storm_events", None, "F1 Storm Events", "web scraping", "records", 1.0, "HIGH"),
        ("source_severity", "storm_events", None, "F1 Storm Events", "web scraping", "records_pct", 10.0, "HIGH"),
        ("source_severity", "weather_alerts", None, "F3 NWS alerts", "API", "records", 3.0, "MEDIUM"),
        ("source_severity", "weather_alerts", None, "F3 NWS alerts", "API", "records_pct", 100.0, "MEDIUM"),
    ])
    table = sp.source_severity(frame).set_index("source")
    assert table.index.tolist() == ["F3 NWS alerts", "F1 Storm Events"]
    assert table.at["F1 Storm Events", "records"] == 10
    assert table.at["F1 Storm Events", "MEDIUM"] == 0  # a level without rows is 0 %, not missing
    assert sp.source_severity(gold([])).empty  # Gold files written before Workshop 4


# ---------------------------------------------------------------- figures on the committed sample Gold files

@pytest.fixture(scope="module")
def apps():
    pytest.importorskip("dash")
    pytest.importorskip("dash_bootstrap_components")
    pytest.importorskip("pyarrow")
    from dashboard import governance_app, storytelling_app
    try:
        governance, gname = data.load("governance")
        story, files = data.load_story()
    except data.GoldFileMissing:
        pytest.skip("no Gold files in datalake_gold/")
    sname = files["storytelling"][0] if files["storytelling"] else files["current"][0]
    return governance_app, storytelling_app, governance, gname, story, sname


def test_every_figure_builds_from_gold(apps):
    gov_app, story_app, governance, gname, story, sname = apps
    if not {"current_situation", "alert_severity_daily", "station_day_class"} <= set(story["section"]):
        pytest.skip("datalake_gold/ lacks a storytelling_* or current_* file (trigger gold_processing, gold_current)")
    figures = [
        gov_app.null_rate_figure(governance, gname), gov_app.null_rate_figure(governance, gname, "storm_events", True),
        gov_app.outlier_figure(governance, gname), gov_app.volume_figure(governance, gname, "linear"),
        gov_app.ingestion_figure(governance, gname), gov_app.completeness_figure(governance, gname),
        story_app.map_figure(story, sname), story_app.donut_figure(story, sname),
        story_app.high_share_figure(story, sname, "KDFW", "TMIN"),
        story_app.alert_volume_figure(story, sname), story_app.severity_trend_figure(story, sname),
        story_app.keyword_figure(story, sname), story_app.keyword_figure(story, sname, "storm_words"),
        story_app.storms_match_figure(story, sname), story_app.storm_volume_figure(story, sname),
        story_app.sources_figure(story, sname),
    ]
    station = data.section(story, "station_day_class")["dim_1"].min()  # a station with classified history
    figures.append(story_app.band_figure(story, sname, station, "PRCP"))
    for fig in figures:
        fig.to_dict()  # Plotly validates every property here
        assert fig.layout.title.text
    assert gov_app.kpi_table(governance, gp.load_thresholds()) is not None
    assert story_app.narrative_card(story) is not None


def test_header_shows_history_and_now_times(apps):
    story_app = apps[1]
    files = {"storytelling": ("storytelling_20261202_061500.parquet", pd.Timestamp("2026-12-02 06:15:00", tz="UTC")),
             "current": ("current_20261202_200512.parquet", pd.Timestamp("2026-12-02 20:05:12", tz="UTC"))}
    times, names = story_app.updated_stamp(files)
    assert times.children == "History updated 2026-12-02 06:15 UTC · Now updated 2026-12-02 20:05 UTC"
    assert names.children == "Files storytelling_20261202_061500.parquet · current_20261202_200512.parquet"
    times, _ = story_app.updated_stamp({**files, "current": None})
    assert times.children == "History updated 2026-12-02 06:15 UTC · Now: no current_* file yet"


def test_source_severity_figure(apps):
    story_app = apps[1]
    frame = gold([("source_severity", "storm_events", None, "F1 Storm Events", "web scraping", metric, value, level)
                  for level, n in [("LOW", 8.0), ("MEDIUM", 1.0), ("HIGH", 1.0)]
                  for metric, value in [("records", n), ("records_pct", 10 * n)]])
    fig = story_app.source_severity_figure(frame, "storytelling_test.parquet")
    fig.to_dict()
    assert [trace.name.split(":")[0] for trace in fig.data] == ["Low", "Medium", "High"]
    assert not story_app.source_severity_figure(gold([]), "old.parquet").layout.title.text  # placeholder


def test_station_charts_stay_readable_with_46_stations(apps):
    """With every station of config/stations.csv, the charts show all stations plus at most one picked station,
    and the map writes the code only for the stations of the cards."""
    gov_app, story_app = apps[0], apps[1]
    stations = pd.read_csv(data.PROJECT_DIR / "config" / "stations.csv")
    codes = stations["icao"].tolist()
    governance = gold(
        [("outlier_rate", "daily_summaries", None, "tmax_outlier", code, "flagged_pct", 0.5, None)
         for code in ["ALL"] + codes]
        + [("station_completeness", "daily_summaries", "2025-01-01", code, None, "days_present_pct", 99.0, None)
           for code in codes])
    assert [trace.name for trace in gov_app.outlier_figure(governance, "g.parquet").data] == ["All stations"]
    picked = gov_app.outlier_figure(governance, "g.parquet", "KELP")
    assert [trace.name for trace in picked.data] == ["All stations", "KELP"]
    assert gov_app.completeness_figure(governance, "g.parquet").layout.height > 300
    story = gold(
        [("extreme_vs_storms", "storm_events", None, code, cls, metric, 10.0, None)
         for code in ["ALL"] + codes for cls in ["NORMAL", "UNUSUAL", "EXTREME"]
         for metric in ["station_days", "days_with_storm_report_pct"]]
        + [("current_situation", "station_observations", "2026-12-01", r.icao, r.name, metric, value,
            "2026-12-02T04:40Z")
           for r in stations.itertuples()
           for metric, value in [("temperature_c", 14.0), ("relative_humidity_pct", 80.0), ("wind_speed_ms", 2.0),
                                 ("latitude", r.lat), ("longitude", r.lon)]]
        + [("current_situation", "weather_alerts", "2026-12-01", r.icao, r.name, "active_alerts",
            1.0 if r.icao == "KELP" else 0.0, "Wind Advisory" if r.icao == "KELP" else "")
           for r in stations.itertuples()])
    assert {x for trace in story_app.storms_match_figure(story, "s.parquet").data for x in trace.x} == {"All stations"}
    assert {x for trace in story_app.storms_match_figure(story, "s.parquet", "KELP").data
            for x in trace.x} == {"All stations", "KELP"}
    labels = {text for trace in story_app.map_figure(story, "s.parquet").data for text in trace.text if text}
    assert labels == {"KELP"}
    assert len(story_app.station_cards(story)) == 2  # the summary line and the KELP card
