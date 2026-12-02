"""Current situation: the Gold sections that change every hour, computed with PySpark.

The storytelling summary (src/gold/storytelling.py) holds the history and runs once a day. These sections
follow the NWS alerts and observations, which change every hour, so they are computed by the gold_current DAG
each time Silver writes new alerts or observations (Airflow Assets) and written to
datalake_gold/current_YYYYMMDD_HHMMSS.parquet, in the same long layout. The dashboard combines both files.

Sections and the user story (Workshop 1, section 11) each one serves:
    current_situation        US2, US4  latest observation per station and the active alerts on its zone
    alert_severity_daily     US1  alerts per local day and severity, and the mean severity score
    alert_event_breakdown    US1  alerts and mean severity per event type

The alert helpers (severity score, issued alerts) live here and storytelling.py imports them for its keyword
and source sections.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from src import settings
from src.gold.spark import REPORT_TZ, read_topic, rows, union_all

SEVERITY_SCORE = {"Minor": 1, "Moderate": 2, "Severe": 3, "Extreme": 4}


def severity_score():
    """CAP severity as a number: Minor 1, Moderate 2, Severe 3, Extreme 4 (Unknown is null)."""
    mapping = F.create_map(*[x for k, v in SEVERITY_SCORE.items() for x in (F.lit(k), F.lit(v))])
    return mapping[F.col("severity")].cast("double")


def issued(alerts):
    """Real alert messages (Alert and Update). Cancel messages are not new alerts, and NWS also sends Test
    messages (a TEST Tsunami Warning reached our Texas feed on 2026-11-17), which must not count as weather."""
    return alerts.filter((F.col("message_type") != "Cancel") & (F.col("status") == "Actual"))


def active(alerts, now):
    """Alert messages in force at the moment `now`.

    A message is active only if it is real (status Actual, not a Cancel message), it has not expired (ends_utc,
    or expires_utc when ends is null, is after now) and no Update or Cancel message references its id. In CAP an
    Update replaces the messages it references and a Cancel ends them, so only the newest message of each chain
    counts: an Alert and its Update are one warning, not two, and the Update carries its current severity.
    """
    replaced = alerts.filter(F.col("message_type").isin("Update", "Cancel")) \
        .select(F.explode("referenced_ids").alias("alert_id")).distinct()
    in_force = issued(alerts).filter(F.coalesce("ends_utc", "expires_utc") > F.lit(now).cast("timestamp"))
    return in_force.join(replaced, "alert_id", "left_anti")


def current_situation(spark, observations, alerts, now):
    """Latest observation of each station and the alerts active now on its forecast zone or county (US2, US4)."""
    latest = observations.withColumn("_rank", F.row_number().over(
        Window.partitionBy("icao").orderBy(F.col("timestamp_utc").desc()))).filter("_rank = 1")
    stations = spark.createDataFrame([(s["icao"], s["forecast_zone"], s["county_zone"], s["name"], s["timezone"])
                                      for s in settings.load_stations()],
                                     "icao string, forecast_zone string, county_zone string, name string, "
                                     "timezone string")
    in_force = active(alerts, now).select("event", "severity", F.explode("ugc_codes").alias("ugc"))
    on_station = stations.join(in_force, (in_force.ugc == stations.forecast_zone) |
                               (in_force.ugc == stations.county_zone), "left") \
        .groupBy("icao").agg(F.concat_ws("; ", F.array_sort(F.collect_set("event"))).alias("events"),
                             F.max(severity_score()).alias("max_severity"))
    joined = latest.join(stations, "icao").join(on_station, "icao", "left") \
        .withColumn("local_day", F.to_date(F.from_utc_timestamp("timestamp_utc", F.col("timezone"))))
    parts = []
    for metric in ["temperature_c", "dewpoint_c", "relative_humidity_pct", "wind_speed_ms", "pressure_hpa",
                   "latitude", "longitude", "max_severity"]:
        parts.append(rows(joined, "current_situation", "station_observations", period="local_day", dim_1="icao",
                          dim_2="name", metric=F.lit(metric), value=metric,
                          label=F.date_format("timestamp_utc", "yyyy-MM-dd'T'HH:mm'Z'")))
    parts.append(rows(joined, "current_situation", "weather_alerts", period="local_day", dim_1="icao", dim_2="name",
                      metric=F.lit("active_alerts"), value=F.size(F.split(F.col("events"), "; ")).cast("double")
                      * (F.col("events") != "").cast("double"), label="events"))
    return parts


def alert_rows(alerts):
    """Alert volume and severity per local day and per event type."""
    messages = issued(alerts) \
        .withColumn("day", F.to_date(F.from_utc_timestamp("sent_utc", REPORT_TZ))) \
        .withColumn("score", severity_score())
    per_severity = messages.groupBy("day", "severity").count()
    per_day = messages.groupBy("day").agg(F.count("*").alias("alerts"), F.mean("score").alias("mean_score"))
    per_event = messages.groupBy("event", "severity").count()
    event_score = messages.groupBy("event").agg(F.count("*").alias("alerts"), F.mean("score").alias("mean_score"))
    return [
        rows(per_severity, "alert_severity_daily", "weather_alerts", period="day", dim_1="severity",
             metric=F.lit("alerts"), value="count"),
        rows(per_day, "alert_severity_daily", "weather_alerts", period="day", dim_1=F.lit("ALL"),
             metric=F.lit("alerts"), value="alerts"),
        rows(per_day, "alert_severity_daily", "weather_alerts", period="day", dim_1=F.lit("ALL"),
             metric=F.lit("mean_severity_score"), value="mean_score"),
        rows(per_event, "alert_event_breakdown", "weather_alerts", dim_1="event", dim_2="severity",
             metric=F.lit("alerts"), value="count"),
        rows(event_score, "alert_event_breakdown", "weather_alerts", dim_1="event", dim_2=F.lit("ALL"),
             metric=F.lit("mean_severity_score"), value="mean_score"),
    ]


def build(spark, now):
    """Compute the current sections from the two hourly topics and return one DataFrame in the Gold layout."""
    observations = read_topic(spark, "station_observations")
    alerts = read_topic(spark, "weather_alerts").cache()
    return union_all(current_situation(spark, observations, alerts, now) + alert_rows(alerts))
