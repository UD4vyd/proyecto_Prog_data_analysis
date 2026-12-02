"""Import test of the Airflow DAGs: every file parses, gold_current is scheduled on the Silver Assets and the Spark
tasks share the 1-slot pool.

Airflow is installed in the Docker image only (it pins python-dateutil<3, the Poetry lock has 4), so these tests
are skipped by `poetry run pytest`. Run them in the image (see README, "DAG tests"):

    docker run --rm -v "$PWD":/opt/airflow/project:ro -w /opt/airflow/project -e PYTHONPATH=/opt/airflow/project \\
        --entrypoint bash extreme-weather-airflow:3.4.0 \\
        -c "pip install -q pytest && python -m pytest -p no:cacheprovider tests/test_dags.py"
"""
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk", reason="Airflow is only installed in the Docker image")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402
from airflow.sdk import AssetTriggeredTimetable  # noqa: E402

DAG_FOLDER = Path(__file__).resolve().parents[1] / "airflow" / "dags"
SPARK_TASKS = {("gold_processing", "build_governance"), ("gold_processing", "build_storytelling"),
               ("gold_current", "build_current")}


@pytest.fixture(scope="module")
def dagbag():
    # known_pools: a task that names another pool gives a Dag warning ("references non-existent pools"). The DAGs
    # are read from dagbag.dags: get_dag() would ask the metadata database, which this test does not have.
    return DagBag(dag_folder=str(DAG_FOLDER), known_pools={"default_pool", "spark"})


def test_dags_import_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert [warning.message for warning in dagbag.dag_warnings] == []
    assert set(dagbag.dag_ids) == {"bronze_ingestion", "silver_processing", "gold_processing", "gold_current"}


def test_gold_current_runs_on_the_silver_assets(dagbag):
    silver = dagbag.dags["silver_processing"]
    outlets = {task.task_id: {asset.name for asset in task.outlets} for task in silver.tasks if task.outlets}
    assert outlets == {"process_nws_alerts": {"silver_weather_alerts"},
                       "process_nws_observations": {"silver_station_observations"}}
    gold_current = dagbag.dags["gold_current"]
    assert isinstance(gold_current.timetable, AssetTriggeredTimetable)
    condition = gold_current.timetable.asset_condition
    assert type(condition).__name__ == "AssetAny"  # either Asset updated is enough
    assert {asset.name for asset in condition.objects} == set().union(*outlets.values())


def test_spark_tasks_share_one_pool(dagbag):
    in_pool = {(dag_id, task.task_id) for dag_id, dag in dagbag.dags.items() for task in dag.tasks
               if task.pool == "spark"}
    assert in_pool == SPARK_TASKS
    for dag_id in ["gold_processing", "gold_current"]:
        assert dagbag.dags[dag_id].max_active_runs == 1
