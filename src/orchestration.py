"""Airflow objects shared by several DAGs: the Silver Assets and the Spark pool.

Only the DAG files import this module. It needs Airflow, which is installed in the Docker image and not in the
Poetry environment, so the pipeline code and the tests never import it.

Assets (Airflow 3, airflow.sdk.Asset): the Silver tasks that write a topic declare its Asset as an outlet, so
every successful run of that task records an Asset event. gold_current is scheduled on these Assets instead of
a cron expression: it runs when Silver has new alerts or observations.
"""
from airflow.sdk import Asset

SILVER_WEATHER_ALERTS = Asset("silver_weather_alerts")
SILVER_STATION_OBSERVATIONS = Asset("silver_station_observations")
# Outlets of the Silver task of each source (silver_processing_dag.py, task process_<source>).
SILVER_OUTLETS = {"nws_alerts": [SILVER_WEATHER_ALERTS], "nws_observations": [SILVER_STATION_OBSERVATIONS]}

# Pool with one slot, created by airflow-init in docker-compose.yml. Every task that starts a Spark driver (about
# 3 GB each) uses it, so two drivers never run at the same time on this machine.
SPARK_POOL = "spark"
