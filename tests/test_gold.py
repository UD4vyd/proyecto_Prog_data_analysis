"""Tests of the Gold transformations on small in-memory DataFrames (no files are read or written, except the
Silver read test, which writes to a temporary folder)."""
import copy
import json
import shutil
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pyspark = pytest.importorskip("pyspark")
if not shutil.which("java"):
    pytest.skip("Spark needs a Java runtime", allow_module_level=True)

from src import settings  # noqa: E402
from src.gold import current  # noqa: E402
from src.gold import spark as gold_spark  # noqa: E402
from src.gold import storytelling  # noqa: E402
from src.normalization import alerts  # noqa: E402
from src.storage import silver  # noqa: E402

FIXTURES = Path(__file__).parent / "fixtures"
ALERT_SCHEMA = ("alert_id string, message_type string, status string, ends_utc timestamp, expires_utc timestamp, "
                "event string, severity string, ugc_codes array<string>, referenced_ids array<string>")


@pytest.fixture(scope="module")
def spark():
    session = gold_spark.get_spark("tests")
    yield session
    session.stop()


def test_latest_version_keeps_last_ingested(spark):
    df = spark.createDataFrame([
        (1, "old", datetime(2026, 11, 17), datetime(2026, 11, 17), "a.parquet"),
        (1, "new", datetime(2026, 11, 19), datetime(2026, 11, 19), "b.parquet"),
        (2, "only", datetime(2026, 11, 17), datetime(2026, 11, 17), "a.parquet"),
    ], "event_id long, value string, ingested_at timestamp, processed_at timestamp, silver_file string")
    result = {r.event_id: r.value for r in gold_spark.latest_version(df, ["event_id"]).collect()}
    assert result == {1: "new", 2: "only"}


def test_classes_against_percentiles(spark):
    """p10 = 10, p90 = 30, p1 = 5, p99 = 35 for every day; PRCP has no low side."""
    percentiles = spark.createDataFrame(
        [("KDFW", element, doy, [5.0, 10.0, 30.0, 35.0], 450, 30)
         for element in ["TMAX", "PRCP"] for doy in range(1, 366)],
        "icao string, element string, doy int, p array<double>, baseline_n long, baseline_years long")
    long = spark.createDataFrame([
        ("KDFW", date(2025, 7, 1), "TMAX", 20.0),
        ("KDFW", date(2025, 7, 2), "TMAX", 32.0),
        ("KDFW", date(2025, 7, 3), "TMAX", 40.0),
        ("KDFW", date(2025, 7, 4), "TMAX", 8.0),
        ("KDFW", date(2025, 7, 5), "TMAX", 1.0),
        ("KDFW", date(2025, 7, 6), "PRCP", 0.0),
        ("KDFW", date(2025, 7, 7), "PRCP", 50.0),
    ], "icao string, date date, element string, value double")
    classes = {(r.element, r.date.day): r["class"] for r in storytelling.classify(long, percentiles).collect()}
    assert classes == {("TMAX", 1): "NORMAL", ("TMAX", 2): "UNUSUAL_HIGH", ("TMAX", 3): "EXTREME_HIGH",
                       ("TMAX", 4): "UNUSUAL_LOW", ("TMAX", 5): "EXTREME_LOW",
                       ("PRCP", 6): "NORMAL", ("PRCP", 7): "EXTREME_HIGH"}


def test_leap_day_shares_index_with_28_february(spark):
    df = spark.createDataFrame([(date(2024, 2, 28),), (date(2024, 2, 29),), (date(2024, 3, 1),),
                                (date(2025, 3, 1),)], "d date")
    index = [r.i for r in df.select(storytelling._day_index(df.d).alias("i")).collect()]
    assert index == [59, 59, 60, 60]


def test_test_messages_are_not_alerts(spark):
    alerts = spark.createDataFrame([("Actual", "Alert"), ("Actual", "Cancel"), ("Test", "Alert")],
                                   "status string, message_type string")
    assert current.issued(alerts).count() == 1


def test_keyword_severity_covers_the_top_alert_words(spark):
    """Workshop 4: every alert word of the keyword chart has a mean severity to colour it."""
    alerts = spark.createDataFrame([
        ("Actual", "Alert", "Severe", "flood warning river"),
        ("Actual", "Alert", "Minor", "rip current risk rip current"),
        ("Actual", "Alert", "Moderate", "dense fog visibility river"),
    ], "status string, message_type string, severity string, description_clean string")
    storms = spark.createDataFrame([("hail reported near the city",)], "narrative_clean string")
    result = storytelling.union_all(storytelling.keyword_rows(alerts, storms))
    words = {r.dim_1 for r in result.filter("section = 'top_keywords' AND topic = 'weather_alerts' "
                                            "AND dim_2 = 'word'").collect()}
    severity = {r.dim_1: r.value for r in result.filter("section = 'keyword_severity' "
                                                         "AND metric = 'mean_severity_score'").collect()}
    assert words and words == set(severity)
    assert severity["river"] == 2.5  # one Severe (3) and one Moderate (2) alert


def test_source_severity_puts_every_source_on_one_scale(spark):
    """Workshop 4: API and scraping sources share LOW / MEDIUM / HIGH (the role of sentiment)."""
    classified = spark.createDataFrame(
        [("NORMAL",), ("NORMAL",), ("UNUSUAL_LOW",), ("EXTREME_HIGH",), ("NO_BASELINE",)], "class string")
    alerts = spark.createDataFrame([
        ("Actual", "Alert", "Minor"), ("Actual", "Alert", "Moderate"), ("Actual", "Alert", "Extreme"),
        ("Actual", "Alert", "Unknown"), ("Test", "Alert", "Severe"),
    ], "status string, message_type string, severity string")
    storms = spark.createDataFrame([
        (None, None, 0, 0),        # unknown damage, no victims: LOW
        (5000.0, 0.0, 0, 0),       # damage only: MEDIUM
        (0.0, 0.0, 0, 2),          # injuries: HIGH
    ], "damage_property_usd double, damage_crops_usd double, deaths_direct int, injuries_direct int")
    result = storytelling.union_all(storytelling.source_severity(classified, alerts, storms))
    counts = {(r.topic, r.label): r.value for r in result.filter("metric = 'records'").collect()}
    assert counts == {
        ("daily_summaries", "LOW"): 2, ("daily_summaries", "MEDIUM"): 1, ("daily_summaries", "HIGH"): 1,
        ("weather_alerts", "LOW"): 1, ("weather_alerts", "MEDIUM"): 1, ("weather_alerts", "HIGH"): 1,
        ("storm_events", "LOW"): 1, ("storm_events", "MEDIUM"): 1, ("storm_events", "HIGH"): 1,
    }
    pct = {(r.topic, r.label): r.value for r in result.filter("metric = 'records_pct'").collect()}
    assert pct[("daily_summaries", "LOW")] == 50.0


def test_local_day_uses_the_station_time_zone(spark, monkeypatch):
    """KELP (El Paso) is in Mountain time: 06:30 UTC is still the day before there, but already the next day in
    Central time."""
    monkeypatch.setattr(settings, "load_settings", lambda: {"stations": ["KELP", "KDFW"]})
    moment = datetime(2026, 12, 2, 6, 30, tzinfo=timezone.utc)  # 23:30 MST on Dec 1, 00:30 CST on Dec 2
    observations = spark.createDataFrame(
        [(icao, moment, 10.0, 0.0, 50.0, 2.0, 1015.0, 31.8, -100.0) for icao in ["KELP", "KDFW"]],
        "icao string, timestamp_utc timestamp, temperature_c double, dewpoint_c double, "
        "relative_humidity_pct double, wind_speed_ms double, pressure_hpa double, latitude double, longitude double")
    alerts = spark.createDataFrame([], ALERT_SCHEMA)
    result = gold_spark.union_all(current.current_situation(
        spark, observations, alerts, datetime(2026, 12, 2, 7, 0, tzinfo=timezone.utc)))
    days = {r.dim_1: r.period for r in result.filter("metric = 'temperature_c'").collect()}
    assert days == {"KELP": date(2026, 12, 1), "KDFW": date(2026, 12, 2)}


def test_active_alerts_leave_out_cancelled_expired_test_and_replaced(spark, monkeypatch):
    """Only real, unexpired messages that no Update or Cancel references are active: in CAP an Update replaces
    the message it references and a Cancel ends it, so only the newest message of each chain counts."""
    monkeypatch.setattr(settings, "load_settings", lambda: {"stations": ["KDFW"]})
    zone = settings.load_stations()[0]["forecast_zone"]
    now = datetime(2026, 12, 2, 20, 0, tzinfo=timezone.utc)
    past, future = now - timedelta(hours=1), now + timedelta(hours=3)
    alerts = spark.createDataFrame([
        # alert_id, message_type, status, ends_utc, expires_utc, event, severity, ugc_codes, referenced_ids
        ("cancelled", "Alert", "Actual", None, future, "Tornado Warning", "Extreme", [zone], []),
        ("cancel", "Cancel", "Actual", None, future, "Tornado Warning", "Extreme", [zone], ["cancelled"]),
        ("expired", "Alert", "Actual", past, future, "Wind Advisory", "Minor", [zone], []),  # ends before expires
        ("test", "Alert", "Test", None, future, "Tsunami Warning", "Extreme", [zone], []),
        ("real", "Alert", "Actual", None, future, "Dense Fog Advisory", "Minor", [zone], []),
        ("first", "Alert", "Actual", future, future, "Flood Warning", "Severe", [zone], []),
        ("update", "Update", "Actual", future, future, "Flood Warning", "Moderate", [zone], ["first"]),
    ], ALERT_SCHEMA)
    assert {r.alert_id for r in current.active(alerts, now).collect()} == {"real", "update"}

    observations = spark.createDataFrame(
        [("KDFW", now - timedelta(minutes=10), 10.0, 0.0, 50.0, 2.0, 1015.0, 32.9, -97.0)],
        "icao string, timestamp_utc timestamp, temperature_c double, dewpoint_c double, "
        "relative_humidity_pct double, wind_speed_ms double, pressure_hpa double, latitude double, longitude double")
    result = gold_spark.union_all(current.current_situation(spark, observations, alerts, now))
    station = {r.metric: r for r in result.filter("dim_1 = 'KDFW'").collect()}
    assert station["active_alerts"].value == 2.0
    assert station["active_alerts"].label == "Dense Fog Advisory; Flood Warning"
    assert station["max_severity"].value == 2.0  # the Update's Moderate, not the replaced Severe or Extreme


def test_storm_report_day_uses_the_station_time_zone(spark, monkeypatch):
    """A report in El Paso county at 23:30 MST belongs to that KELP day, not to the next one."""
    monkeypatch.setattr(settings, "load_settings", lambda: {"stations": ["KELP"]})
    classified = spark.createDataFrame([("KELP", date(2025, 1, 14), "EXTREME_HIGH"),
                                        ("KELP", date(2025, 1, 15), "NORMAL")],
                                       "icao string, date date, class string")
    storms = spark.createDataFrame([(datetime(2025, 1, 15, 6, 30, tzinfo=timezone.utc), "C", 141)],
                                   "begin_utc timestamp, cz_type string, cz_fips long")
    result = storytelling.union_all(storytelling.extreme_vs_storms(spark, classified, storms))
    hits = {r.dim_2: r.value for r in result.filter("dim_1 = 'KELP' AND metric = 'days_with_storm_report_pct'")
            .collect()}
    assert hits == {"EXTREME": 100.0, "NORMAL": 0.0}


def test_silver_writes_empty_lists_as_strings(spark, tmp_path, monkeypatch):
    """A batch where every list is empty is still written as list<string>, so Spark reads it together with the
    files where the lists have values (an all-empty batch was inferred as list<null>, stored as INT32)."""
    monkeypatch.setattr(settings, "SILVER_DIR", tmp_path / "silver")
    monkeypatch.setattr(settings, "QUARANTINE_DIR", tmp_path / "silver" / "quarantine")
    features = json.loads((FIXTURES / "nws_alerts_active_20261116_231234.geojson").read_text(encoding="utf-8"))
    features = features["features"]  # every alert has UGC codes, a reference and a description
    empty = copy.deepcopy(features[0])
    empty["properties"].update(id="urn:oid:test.empty.lists", geocode={}, references=[], description="")
    written = []
    for stamp, records in [("20261202_140000", features), ("20261202_150000", [empty])]:
        path = tmp_path / f"nws_alerts_{stamp}.json"
        path.write_text(json.dumps({"extracted_utc": "2026-12-02T14:00:00+00:00", "records": records}),
                        encoding="utf-8")
        written.append(silver.process_source("nws_alerts", [str(path)], stamp)["silver_file"])

    lists = [column for column, dtype in alerts.SCHEMA.items() if dtype == "list"]
    rows = {r.alert_id: r for r in gold_spark.read_topic_raw(spark, "weather_alerts").select("alert_id", *lists)
            .collect()}
    assert len(rows) == 7
    assert all(rows["urn:oid:test.empty.lists"][c] == [] for c in lists)
    assert all(rows[features[0]["properties"]["id"]][c] for c in lists)
    schema = pq.read_schema(written[1])
    assert {c: schema.field(c).type for c in lists} == {c: pa.list_(pa.string()) for c in lists}
