"""Gold current DAG.

The current situation (latest observation and active alerts per station) and the alert sections change every
hour, while the history in storytelling_*.parquet changes once a day. This DAG recomputes only the hourly
sections with PySpark (src/gold/current.py) and writes

    current_YYYYMMDD_HHMMSS.parquet   current_situation, alert_severity_daily, alert_event_breakdown

    check_silver -> build_current -> check_gold

Schedule: Airflow 3 Assets, not cron. The Silver tasks that write weather_alerts or station_observations declare
an outlet Asset (src/orchestration.py), and this DAG runs when either one is updated, so the dashboard is at most
one Bronze cycle behind. Alerts and observations finish in two separate Silver tasks, so one Silver run can queue
two runs here; max_active_runs=1 and the 1-slot "spark" pool run them one after the other, and each run only
reads the two small hourly topics.
PySpark is imported inside the tasks, so the DAG processor can parse this file without starting a JVM.
"""
import logging
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task

from src.orchestration import SILVER_STATION_OBSERVATIONS, SILVER_WEATHER_ALERTS, SPARK_POOL

log = logging.getLogger(__name__)

TOPICS = ["weather_alerts", "station_observations"]


@dag(
    dag_id="gold_current",
    description="Current situation and alert sections from the latest Silver alerts and observations (PySpark)",
    schedule=SILVER_WEATHER_ALERTS | SILVER_STATION_OBSERVATIONS,   # either Asset updated -> one run
    start_date=datetime(2026, 12, 2, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,                       # with the pool: never two Spark drivers at once
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["gold", "pyspark", "assets"],
)
def gold_current():

    @task
    def check_silver():
        """Count the Silver files of the two hourly topics and fix the timestamp of the Gold file."""
        from src import pipeline
        from src.gold.spark import silver_files

        counts = {topic: len(silver_files(topic)) for topic in TOPICS}
        log.info("Silver files per topic: %s", counts)
        missing = [topic for topic, n in counts.items() if n == 0]
        if missing:
            raise ValueError(f"No Silver files for {missing}: run the Bronze and Silver DAGs first")
        return {"stamp": pipeline.run_stamp(datetime.now(timezone.utc)), "silver_files": counts}

    @task(pool=SPARK_POOL)
    def build_current(run: dict):
        """Latest observation and active alerts per station, alerts per day, severity and event type."""
        from src.gold import current
        from src.gold.spark import get_spark, write_gold

        spark = get_spark("gold_current")
        try:
            now = datetime.strptime(run["stamp"], "%Y%m%d_%H%M%S").replace(tzinfo=timezone.utc)
            return write_gold(current.build(spark, now), "current", run["stamp"])
        finally:
            spark.stop()

    @task
    def check_gold(current_path: str):
        """Read the file back and confirm the layout and that every expected section has rows."""
        from src.gold.check import check_gold_file

        return check_gold_file(current_path, "current")

    check_gold(build_current(check_silver()))


gold_current()
